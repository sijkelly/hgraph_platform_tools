"""
Order lifecycle state machine.

Pure functions that decide whether a message may be applied to an order and
what the order looks like afterwards.  No I/O and no clock (the caller passes
the processing time), so the same inputs
always give the same result — which is what makes replay and audit possible.

Allowed transitions::

    (none)            --NewOrder-->    Pending   (or Rejected if a pre-trade check fails)
    Pending           --AcceptOrder--> Working
    Pending           --RejectOrder--> Rejected
    Pending           --ApproveCredit--> Pending, with the approval recorded (only while on credit hold)
    Pending           --DeclineCredit--> Rejected (only while on credit hold)
    Pending           --RequestCreditExtension--> Pending, on credit hold with the request recorded
    Pending           --DecideCreditExtension--> Pending if approved, Rejected if declined
    Working / Partial --FillOrder-->   Partially Filled / Filled
    any open status   --AmendOrder-->  same status
    any open status   --CancelOrder--> Cancelled

A fill can be corrected or cancelled whatever the order's status.  The order is then ``Working``,
``Partially Filled`` or ``Filled``, whichever its remaining fills make it, except that a ``Cancelled``
order stays cancelled.
"""

import math
from dataclasses import replace
from datetime import datetime
from typing import Any

from hgraph_oms.model import (
    AcceptOrder,
    AmendOrder,
    ApproveCredit,
    CancelFill,
    CancelOrder,
    CorrectFill,
    CreditApproval,
    CreditExtension,
    DecideCreditExtension,
    DeclineCredit,
    ExtensionStatus,
    FillOrder,
    FillTerms,
    NewOrder,
    OrderDetails,
    OrderFill,
    OrderMessage,
    OrderSnapshot,
    OrderStatus,
    RejectOrder,
    RequestCreditExtension,
)

__all__ = ("validate_details", "amended_details", "apply_message")

_VALID_SIDES = ("Buy", "Sell")
_OPTION_TYPES = ("Call", "Put")
_NOT_A_PREMIUM = "An option's price is its premium, which must be above zero"
_FILLABLE = frozenset({OrderStatus.WORKING, OrderStatus.PARTIALLY_FILLED})

# Tolerance when comparing a fill against the remaining quantity
_QTY_EPSILON = 1e-9


def validate_details(details: OrderDetails) -> str:
    """Return why the order terms are invalid, or an empty string if they are fine."""
    if not details.instrument.strip():
        return "Instrument must not be empty"
    if details.side not in _VALID_SIDES:
        return "Side must be 'Buy' or 'Sell'"
    if not details.quantity > 0:
        return "Quantity must be greater than zero"
    if details.price is not None and not math.isfinite(details.price):  # power and gas can trade below zero
        return "Price must be a number"
    if details.option_type or details.strike is not None:
        return _validate_option(details)
    return ""


def _validate_option(details: OrderDetails) -> str:
    if details.option_type not in _OPTION_TYPES:
        return "An option must be a 'Call' or a 'Put'"
    if details.strike is None or not (math.isfinite(details.strike) and details.strike > 0):
        return "An option needs a strike above zero"
    if details.price is not None and not details.price > 0:
        return _NOT_A_PREMIUM
    return ""


def amended_details(details: OrderDetails, message: AmendOrder) -> OrderDetails:
    """Return ``details`` with the amendment's quantity and price applied."""
    return replace(
        details,
        quantity=details.quantity if message.quantity is None else message.quantity,
        price=details.price if message.price is None else message.price,
    )


def apply_message(
    current: OrderSnapshot | None, message: OrderMessage, *, check_failure: str = "", at: datetime | None = None
) -> tuple[OrderSnapshot | None, str]:
    """Apply one message to an order.

    :param current: The order as it stands, or ``None`` if it does not exist yet.
    :param message: The message to apply.
    :param check_failure: A pre-trade check failure for this message, if any.  A failed
        :class:`NewOrder` is recorded as a ``Rejected`` order; any other message is refused.
    :param at: When the message is being processed; stamped on the order as ``updated_at``
        (and ``created_at`` for a new order).
    :returns: ``(order, reason)``.  An empty ``reason`` means the message was applied.
        Otherwise the message was refused and ``order`` is unchanged — except for a refused
        :class:`NewOrder` with valid identity, which yields a new ``Rejected`` order.
    """
    if isinstance(message, NewOrder):
        return _new_order(current, message, check_failure, at)

    if check_failure and not isinstance(message, AmendOrder):
        return current, check_failure

    if current is None:
        return None, f"Order {message.order_id} not found"

    if isinstance(message, AcceptOrder):
        if current.status is not OrderStatus.PENDING:
            return current, _wrong_state("accept", current)
        return (
            _next(
                current,
                message,
                at,
                status=OrderStatus.WORKING,
                credit_hold="",
                credit_override=message.credit_override,
            ),
            "",
        )

    if isinstance(message, (ApproveCredit, DeclineCredit)):
        return _decide_credit(current, message, at)

    if isinstance(message, RequestCreditExtension):
        return _request_extension(current, message, at)

    if isinstance(message, DecideCreditExtension):
        return _decide_extension(current, message, at)

    if isinstance(message, RejectOrder):
        if current.status is not OrderStatus.PENDING:
            return current, _wrong_state("reject", current)
        return _next(current, message, at, status=OrderStatus.REJECTED, reason=message.reason), ""

    if isinstance(message, CancelOrder):
        if not current.is_open:
            return current, _wrong_state("cancel", current)
        return _next(current, message, at, status=OrderStatus.CANCELLED, reason=message.reason), ""

    if isinstance(message, AmendOrder):
        return _amend(current, message, check_failure, at)

    if isinstance(message, FillOrder):
        return _fill(current, message, at)

    if isinstance(message, (CorrectFill, CancelFill)):
        return _change_fill(current, message, at)

    return current, f"Unsupported message type: {type(message).__name__}"


def _wrong_state(action: str, current: OrderSnapshot) -> str:
    return f"Cannot {action} order in '{current.status.value}' state"


def _next(current: OrderSnapshot, message: OrderMessage, at: datetime | None, **changes) -> OrderSnapshot:
    return replace(
        current,
        version=current.version + 1,
        updated_by=message.user_id,
        updated_at=at or current.updated_at,
        **changes,
    )


def _new_order(
    current: OrderSnapshot | None, message: NewOrder, check_failure: str, at: datetime | None
) -> tuple[OrderSnapshot | None, str]:
    if current is not None:
        return current, f"Order {message.order_id} already exists"
    if not message.order_id:
        return None, "Order ID must not be empty"

    reason = validate_details(message.details) or check_failure
    snapshot = OrderSnapshot(
        order_id=message.order_id,
        details=message.details,
        status=OrderStatus.REJECTED if reason else OrderStatus.PENDING,
        reason=reason,
        created_by=message.user_id,
        credit_hold="" if reason else message.credit_hold or "",
        credit_hold_by=message.user_id if message.credit_hold and not reason else "",
        entered_by=(message.user_id,),
        updated_by=message.user_id,
        created_at=at,
        updated_at=at,
    )
    return snapshot, reason


def _amend(
    current: OrderSnapshot, message: AmendOrder, check_failure: str, at: datetime | None
) -> tuple[OrderSnapshot, str]:
    if not current.is_open:
        return current, _wrong_state("amend", current)
    if message.quantity is None and message.price is None:
        return current, "Amendment changes nothing"
    if current.details.months and message.quantity is not None:
        return current, "The quantity varies by month, so it cannot be amended: cancel the order and enter it again"
    if current.details.has_month_prices:
        return current, "The price varies by month, so it cannot be amended: cancel the order and enter it again"

    details = amended_details(current.details, message)
    reason = validate_details(details)
    if not reason and details.quantity <= current.filled_quantity + _QTY_EPSILON:
        reason = f"Amended quantity must exceed the {current.filled_quantity:g} already filled"
    reason = reason or check_failure
    if reason:
        return current, reason
    if message.user_id not in current.entered_by:
        current = replace(current, entered_by=current.entered_by + (message.user_id,))
    if message.credit_hold is None or current.status is not OrderStatus.PENDING:
        return _next(current, message, at, details=details), ""
    # Approvals and extensions were for the smaller order, so they do not carry over
    held_by = message.user_id if message.credit_hold else ""
    return (
        _next(
            current,
            message,
            at,
            details=details,
            credit_hold=message.credit_hold,
            credit_hold_by=held_by,
            credit_approvals=(),
            credit_extension=None,
        ),
        "",
    )


def _decide_credit(
    current: OrderSnapshot, message: ApproveCredit | DeclineCredit, at: datetime | None
) -> tuple[OrderSnapshot, str]:
    """Record an approval of the order's credit override, or reject the order."""
    if current.status is not OrderStatus.PENDING:
        return current, _wrong_state("decide a credit override for", current)
    if not message.reason.strip():
        return current, "A reason is required"
    if isinstance(message, DeclineCredit):
        if not current.credit_hold:
            return current, "Cannot decline a credit override: the order is not waiting for one"
        reason = f"Credit override declined: {message.reason.strip()}"
        return _next(current, message, at, status=OrderStatus.REJECTED, reason=reason, credit_hold=""), ""

    hold = message.credit_hold or current.credit_hold
    if not hold:
        return current, "Cannot approve a credit override: the order is not waiting for one"
    if message.user_id in (current.created_by, current.credit_hold_by):
        return current, "A credit override must be approved by someone other than the person who entered the order"
    if any(a.approval == message.approval for a in current.credit_approvals):
        return current, f"Cannot approve twice: the {message.approval} approval has been given"
    if any(a.user_id == message.user_id for a in current.credit_approvals):
        return current, "Each credit override approval must come from a different person"
    approval = CreditApproval(approval=message.approval, user_id=message.user_id, reason=message.reason.strip(), at=at)
    return _next(current, message, at, credit_hold=hold, credit_approvals=current.credit_approvals + (approval,)), ""


def _request_extension(
    current: OrderSnapshot, message: RequestCreditExtension, at: datetime | None
) -> tuple[OrderSnapshot, str]:
    """Record a request for a limit extension. One already approved can be followed by another."""
    if current.status is not OrderStatus.PENDING:
        return current, _wrong_state("ask for a limit extension for", current)
    if not message.reason.strip():
        return current, "A reason is required"
    if message.terms is None:
        return current, "Cannot ask for a limit extension: what it needs is not known"
    if current.credit_extension is not None and current.credit_extension.status is ExtensionStatus.REQUESTED:
        return current, "Cannot ask twice: credit has not decided the first request yet"
    extension = CreditExtension(
        terms=message.terms,
        status=ExtensionStatus.REQUESTED,
        requested_by=message.user_id,
        reason=message.reason.strip(),
        requested_at=at,
    )
    hold = message.credit_hold or current.credit_hold
    return _next(current, message, at, credit_hold=hold, credit_extension=extension), ""


def _decide_extension(
    current: OrderSnapshot, message: DecideCreditExtension, at: datetime | None
) -> tuple[OrderSnapshot, str]:
    """Record credit's decision. The order stays on hold until the limit itself is raised."""
    extension = current.credit_extension
    if current.status is not OrderStatus.PENDING:
        return current, _wrong_state("decide a limit extension for", current)
    if extension is None or extension.status is not ExtensionStatus.REQUESTED:
        return current, "Cannot decide a limit extension: none is waiting for a decision"
    if not message.reason.strip():
        return current, "A reason is required"
    if message.user_id in (current.created_by, current.credit_hold_by, extension.requested_by):
        return current, "A limit extension must be decided by someone other than the people who entered or requested it"
    decided = replace(
        extension,
        status=ExtensionStatus.APPROVED if message.approved else ExtensionStatus.DECLINED,
        decided_by=message.user_id,
        decision_reason=message.reason.strip(),
        decided_at=at,
    )
    if message.approved:
        return _next(current, message, at, credit_extension=decided), ""
    reason = f"Limit extension declined: {decided.decision_reason}"
    return (
        _next(
            current,
            message,
            at,
            status=OrderStatus.REJECTED,
            reason=reason,
            credit_hold="",
            credit_extension=decided,
        ),
        "",
    )


def _fill(current: OrderSnapshot, message: FillOrder, at: datetime | None) -> tuple[OrderSnapshot, str]:
    if current.status not in _FILLABLE:
        return current, _wrong_state("fill", current)
    if not message.fill_id:
        return current, "Fill ID must not be empty"
    if message.fill_id in current.fill_ids:
        return current, f"Fill {message.fill_id} already applied"
    if not message.quantity > 0:
        return current, "Fill quantity must be greater than zero"
    if not math.isfinite(message.price):
        return current, "Fill price must be a number"
    if reason := _not_a_premium(current, message.price) or _not_month_prices(current, message.price):
        return current, reason
    if message.quantity > current.remaining_quantity + _QTY_EPSILON:
        return current, f"Fill of {message.quantity:g} exceeds remaining quantity {current.remaining_quantity:g}"

    fill = OrderFill(
        fill_id=message.fill_id,
        quantity=message.quantity,
        price=message.price,
        portfolio=current.details.portfolio,
        book=current.details.book,
        at=at,
    )
    fill_ids = current.fill_ids + (message.fill_id,)
    return _next(current, message, at, fill_ids=fill_ids, **_with_fills(current, current.fills + (fill,))), ""


def _not_a_premium(order: OrderSnapshot, price: float) -> str:
    """Return why an option cannot trade at ``price``, or an empty string if it can."""
    return _NOT_A_PREMIUM if order.details.option_type and price <= 0 else ""


def _not_month_prices(order: OrderSnapshot, price: float) -> str:
    """Return why an order with a price for each month cannot trade at ``price``, or an empty string if it can."""
    if not order.details.has_month_prices or price == order.details.price:
        return ""
    return f"The price varies by month, so the order can only trade at those: an average of {order.details.price:.15g}"


def _with_fills(current: OrderSnapshot, fills: tuple[OrderFill, ...]) -> dict[str, Any]:
    """The fields of an order that follow from its fills."""
    live = [fill for fill in fills if not fill.cancelled]
    filled = sum(fill.quantity for fill in live)
    done = filled >= current.details.quantity - _QTY_EPSILON
    if current.status is OrderStatus.CANCELLED:
        status = OrderStatus.CANCELLED
    elif done:
        status = OrderStatus.FILLED
    else:
        status = OrderStatus.PARTIALLY_FILLED if live else OrderStatus.WORKING
    return {
        "status": status,
        "filled_quantity": current.details.quantity if done else filled,
        "filled_notional": sum(fill.quantity * fill.price for fill in live),
        "fills": fills,
    }


def _corrected(fill: OrderFill, message: CorrectFill) -> OrderFill:
    given = {name: getattr(message, name) for name in ("quantity", "price", "portfolio", "book")}
    return replace(fill, **{name: value for name, value in given.items() if value is not None})


def _change_fill(
    current: OrderSnapshot, message: CorrectFill | CancelFill, at: datetime | None
) -> tuple[OrderSnapshot, str]:
    """Correct or cancel one fill, and work the order out again from what is left."""
    fill = next((f for f in current.fills if f.fill_id == message.fill_id), None)
    if fill is None:
        return current, f"Fill {message.fill_id} of order {current.order_id} not found"
    trade = f"trade {current.order_id}-{fill.fill_id}"
    if fill.cancelled:
        action = "cancel" if isinstance(message, CancelFill) else "correct"
        return current, f"Cannot {action} {trade}: it has been cancelled"
    if not message.reason.strip():
        return current, "A reason is required"

    if isinstance(message, CancelFill):
        changed = replace(fill, cancelled=True)
    else:
        changed = _corrected(fill, message)
        if changed == fill:
            return current, f"Cannot correct {trade}: nothing would change"
        if not changed.quantity > 0:
            return current, "Quantity must be greater than zero; cancel the trade if it did not happen"
        if not math.isfinite(changed.price):
            return current, "Price must be a number"
        if reason := _not_a_premium(current, changed.price) or _not_month_prices(current, changed.price):
            return current, reason
        room = current.details.quantity - sum(f.quantity for f in current.fills if f is not fill and not f.cancelled)
        if changed.quantity > room + _QTY_EPSILON:
            return current, f"Quantity {changed.quantity:g} is more than the {room:g} the order has room for"

    before = FillTerms(quantity=fill.quantity, price=fill.price, at=fill.changed_at or fill.at)
    changed = replace(changed, version=fill.version + 1, changed_at=at, earlier=fill.earlier + (before,))
    fills = tuple(changed if f is fill else f for f in current.fills)
    return _next(current, message, at, **_with_fills(current, fills)), ""
