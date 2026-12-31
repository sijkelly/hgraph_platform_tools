"""
The order book: pre-trade checks plus the lifecycle state machine, as an hgraph node.

:func:`process_messages` is the pure core.  :func:`order_book` wraps it as a
stateful ``compute_node`` so it can be wired into a graph and run either live
or in simulation against recorded inputs with identical results.

Checking and applying happen in one step on purpose: an order that passes the
credit check reserves its notional immediately, so the next order in the same
engine cycle sees the reduced headroom.  A filled order keeps its credit until
the credit system reports a utilisation that includes the fill.
"""

import logging
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Iterable, Mapping

from hgraph import STATE, TS, TSB, TSD, TimeSeriesSchema, compute_node

from hgraph_oms.exposure import CreditRules, order_value, uses_credit, with_market_rates
from hgraph_oms.model import (
    AcceptOrder,
    AmendOrder,
    ApproveCredit,
    CancelFill,
    CorrectFill,
    CreditPosition,
    DecideCreditExtension,
    DeclineCredit,
    FillOrder,
    ExtensionStatus,
    FirmLimits,
    FirmPosition,
    MarketRates,
    NewOrder,
    OrderDetails,
    OrderMessage,
    OrderResponse,
    OrderSnapshot,
    OrderStatus,
    RequestCreditExtension,
)
from hgraph_oms.position_limits import ListedPositions, check_position_limits, with_firm_limits
from hgraph_oms.pre_trade import (
    check_credit,
    check_draft_only,
    check_extension_decision,
    check_fill,
    check_fill_change,
    check_order_permission,
    check_override_decision,
    extension_terms,
)
from hgraph_oms.products import ProductSpec, find_product
from hgraph_oms.state_machine import amended_details, apply_message

__all__ = ("OrderBookOutput", "OrdersByCounterparty", "listed_positions", "process_messages", "order_book")

logger = logging.getLogger(__name__)

UNEXPECTED_ERROR = (
    "Refused because of an unexpected error while checking it. Nothing was changed; details are in the log"
)


class OrdersByCounterparty:
    """The orders that can take credit, by counterparty.

    A credit check then looks only at the orders of one counterparty, not at every order ever entered.
    An order that closed without a fill takes no credit and can never reopen, so it is left out.  One
    with a fill stays: its fills count until the credit system reports them, and cancelling a fill can
    open the order again.
    """

    def __init__(self, orders: Iterable[OrderSnapshot] = ()):
        self._orders: dict[str, dict[str, OrderSnapshot]] = {}
        for order in orders:
            self.update(order)

    def update(self, order: OrderSnapshot) -> None:
        """Record an order as it now stands. An order's counterparty never changes."""
        counterparty = order.details.counterparty
        if order.is_open or order.fills:
            self._orders.setdefault(counterparty, {})[order.order_id] = order
        elif counterparty in self._orders:
            self._orders[counterparty].pop(order.order_id, None)

    def of(self, counterparty: str) -> Iterable[OrderSnapshot]:
        """Return the counterparty's orders, in the order they were entered."""
        return self._orders.get(counterparty, {}).values()


def _index_priced(instrument: str, products: Iterable[ProductSpec]) -> bool:
    try:
        return find_product(instrument, products).is_index_priced
    except ValueError:
        return False  # no longer in the product list


def _reduces(current: OrderSnapshot, details: OrderDetails, products: Iterable[ProductSpec]) -> bool:
    """Whether amending an order to ``details`` leaves it taking no more credit than it does now."""
    if details.price is None or current.details.price is None:
        return details.price is current.details.price and details.quantity <= current.details.quantity
    if details.option_type:  # valued mainly by its strike, so a lower premium does not make room for more
        return details.price <= current.details.price and details.quantity <= current.details.quantity
    if details.price <= 0 or current.details.price <= 0 or _index_priced(details.instrument, products):
        # How these are valued depends on the reference price, so only a smaller quantity is sure to be less
        return details.price == current.details.price and details.quantity <= current.details.quantity
    remaining = max(details.quantity - current.filled_quantity, 0.0)
    return remaining * details.price <= current.remaining_quantity * current.details.price


def _position_checked(
    message: OrderMessage, current: OrderSnapshot | None, positions: ListedPositions, at: datetime
) -> str:
    """Run the position limit check a message calls for, and return why it is refused or an empty string."""
    if isinstance(message, NewOrder):
        order = OrderSnapshot(order_id=message.order_id, details=message.details, status=OrderStatus.PENDING)
    elif current is None:
        return ""
    elif isinstance(message, AmendOrder) and current.is_open:
        order = replace(current, details=amended_details(current.details, message))
        if order.details.quantity <= current.details.quantity:
            return ""
    elif isinstance(message, AcceptOrder) and current.status is OrderStatus.PENDING:
        order = current
    else:
        return ""
    return check_position_limits(order, positions, at=at)


def _with_hold(message: OrderMessage, hold: str) -> OrderMessage:
    assert isinstance(message, (NewOrder, AmendOrder, ApproveCredit, RequestCreditExtension))
    return replace(message, credit_hold=hold)


def _credit_checked(
    message: OrderMessage,
    current: OrderSnapshot | None,
    orders: OrdersByCounterparty,
    credit: Mapping[str, CreditPosition],
    rules: CreditRules,
    at: datetime,
) -> tuple[OrderMessage, str]:
    """Run the credit check a message calls for.

    What the check decides about a hold, an override or an extension is written onto the message, so
    that it is logged and a replay repeats it without the credit data of the day.

    :returns: The message to apply, and why it is refused or an empty string.
    """
    pending = current is not None and current.status is OrderStatus.PENDING
    order: OrderSnapshot | None = None
    if isinstance(message, NewOrder):
        message = replace(message, credit_hold=None)
        order = OrderSnapshot(order_id=message.order_id, details=message.details, status=OrderStatus.PENDING)
    elif isinstance(message, AmendOrder):
        message = replace(message, credit_hold=None)
        if current is not None and current.is_open:
            details = amended_details(current.details, message)
            # Taking risk off is always allowed, whatever has happened to the limit
            order = None if _reduces(current, details, rules.products) else replace(current, details=details)
    elif isinstance(message, AcceptOrder):
        message = replace(message, credit_override=False)
        order = current if pending else None
    elif isinstance(message, ApproveCredit):
        message = replace(message, credit_hold=None)
        order = current if pending else None
    elif isinstance(message, RequestCreditExtension):
        message = replace(message, credit_hold=None, terms=None)
        order = current if pending else None
    if order is None:
        return message, ""

    position = credit.get(order.details.counterparty)
    if not uses_credit(order.details, rules):  # without going through the clearing broker's other orders
        if isinstance(message, (ApproveCredit, RequestCreditExtension)):
            return message, "This order is for an exchange's contract, which is not checked against credit"
        failure = check_credit(order, (), position, rules, at=at)
        return (message if failure or isinstance(message, AcceptOrder) else _with_hold(message, "")), failure
    others = [o for o in orders.of(order.details.counterparty) if o.order_id != order.order_id]
    failure = check_credit(order, (o for o in others if not o.is_held), position, rules, at=at)
    no_limit = position is not None and position.limit_amount is None and bool(failure)
    terms = None
    if failure and rules.limit_extensions:
        # Room is asked for on top of what has been asked for already
        asked = (o for o in others if not o.is_held or o.credit_extension is not None)
        terms = extension_terms(order, asked, position, rules, at=at)

    if isinstance(message, RequestCreditExtension):
        if terms is None:
            return message, failure or "Cannot ask for a limit extension: the order fits within the credit limit"
        return replace(message, terms=terms, credit_hold=order.credit_hold or failure), ""

    if isinstance(message, ApproveCredit):
        if not no_limit:
            return message, failure or "Cannot approve a credit override: the counterparty has a credit limit"
    elif not failure:
        return (message if isinstance(message, AcceptOrder) else _with_hold(message, "")), ""
    elif not (no_limit and rules.override_approvals) and terms is None:
        return message, failure

    if isinstance(message, AcceptOrder):
        return _accepted_without_room(message, order, failure, rules, can_override=no_limit)

    if isinstance(message, AmendOrder) and not pending:
        return message, f"{failure}, so an order that has been accepted cannot be made bigger"
    try:
        value, currency = order_value(order, rules)  # the approvers must be able to see what they approve
    except ValueError as exc:
        return message, f"{failure}, and the order cannot be valued for an override: {exc}"
    return _with_hold(message, f"{failure} (order value {value:,.0f} {currency})"), ""


def _accepted_without_room(
    message: AcceptOrder, order: OrderSnapshot, failure: str, rules: CreditRules, *, can_override: bool
) -> tuple[OrderMessage, str]:
    """Accept the order on a complete override, or say what it is still waiting for."""
    waiting = []
    if can_override and rules.override_approvals:
        given = {a.approval for a in order.credit_approvals}
        missing = [a for a in rules.override_approvals if a not in given]
        if not missing:
            return replace(message, credit_override=True), ""
        waiting.append(f"Still needs override approval from: {', '.join(missing)}")
    if rules.limit_extensions and order.credit_extension is not None:
        if order.credit_extension.status is ExtensionStatus.APPROVED:
            waiting.append("A limit extension is approved, but the credit system has not raised the limit enough yet")
        else:
            waiting.append("A limit extension is waiting for credit's decision")
    return message, ". ".join([failure, *waiting])


def listed_positions(
    orders: Iterable[OrderSnapshot],
    rules: CreditRules,
    limits: FirmLimits | None = None,
    firm: FirmPosition | None = None,
) -> ListedPositions:
    """Work out the positions in exchange contracts from every order.

    :param limits: The firm's limits, if the rules say it sends them and it has.
    :param firm: What the firm holds elsewhere, if it has reported it.
    """
    positions = ListedPositions(
        with_firm_limits(rules.products, limits) if rules.needs_firm_limits else rules.products,
        needs_firm=rules.needs_firm_position,
        needs_limits=rules.needs_firm_limits and limits is None,
    )
    if firm is not None:
        positions.set_firm(firm)
    for order in orders:
        positions.update(order)
    return positions


def _decide(
    message: OrderMessage,
    current: OrderSnapshot | None,
    orders: OrdersByCounterparty,
    credit: Mapping[str, CreditPosition],
    permissions: Mapping[str, frozenset[str]],
    *,
    at: datetime,
    enforce_entitlements: bool,
    allow_self_fill: bool,
    rules: CreditRules,
    positions: ListedPositions,
) -> tuple[OrderMessage, OrderSnapshot | None, str]:
    """Check one message and apply it, without recording anything.

    :returns: The message as decided, the order as it now stands, and why it is refused or an empty string.
    """
    failure = check_draft_only(message.user_id, permissions)
    if failure:
        pass
    elif isinstance(message, DecideCreditExtension):
        failure = check_extension_decision(message.user_id, rules, permissions)
    elif isinstance(message, (ApproveCredit, DeclineCredit)):
        approval = message.approval if isinstance(message, ApproveCredit) else None
        failure = check_override_decision(message.user_id, approval, rules, permissions)
    else:
        failure = check_order_permission(message, current, permissions if enforce_entitlements else None)
        if isinstance(message, RequestCreditExtension) and not rules.limit_extensions:
            failure = failure or "Credit limit extensions are switched off"
    if not failure and isinstance(message, FillOrder):
        failure = check_fill(message, current, allow_self_fill=allow_self_fill)
    if not failure and isinstance(message, (CorrectFill, CancelFill)):
        failure = check_fill_change(message, current, allow_self_fill=allow_self_fill)
    if not failure:
        failure = _position_checked(message, current, positions, at)
    if not failure:
        message, failure = _credit_checked(message, current, orders, credit, rules, at)

    updated, reason = apply_message(current, message, check_failure=failure, at=at)
    return message, updated, reason


def process_messages(
    orders: dict[str, OrderSnapshot],
    messages: tuple[OrderMessage, ...],
    credit: Mapping[str, CreditPosition],
    permissions: Mapping[str, frozenset[str]],
    *,
    at: datetime,
    enforce_entitlements: bool = False,
    allow_self_fill: bool = False,
    rules: CreditRules = CreditRules(),
    by_counterparty: OrdersByCounterparty | None = None,
    positions: ListedPositions | None = None,
) -> tuple[dict[str, OrderSnapshot], tuple[OrderResponse, ...]]:
    """Check and apply a batch of messages in order.

    :param orders: All known orders by ID.  Updated in place.
    :param messages: The messages to process, in arrival order.
    :param credit: Credit position per counterparty symbol.
    :param permissions: Allowed actions per user.  AI agents are refused and credit decisions are
        checked against these even when entitlements are not enforced.
    :param at: Processing time stamped on the orders and responses, and the date limits must be valid on.
    :param enforce_entitlements: Whether every message needs its user to hold the matching action.
    :param allow_self_fill: Whether whoever entered or amended an order may also fill it.
    :param rules: How orders are valued for the credit check.
    :param by_counterparty: The same orders by counterparty.  Updated in place.  Left out, it is built from
        ``orders``, which takes longer the more orders there are.
    :param positions: The desk's positions in exchange contracts from the same orders.  Likewise.
    :returns: ``(changed, responses)`` — the orders that changed, and one response per message.
    """
    if by_counterparty is None:
        by_counterparty = OrdersByCounterparty(orders.values())
    if positions is None:
        positions = listed_positions(orders.values(), rules)
    changed: dict[str, OrderSnapshot] = {}
    responses: list[OrderResponse] = []

    for message in messages:
        current = orders.get(message.order_id)
        try:
            decided, updated, reason = _decide(
                message,
                current,
                by_counterparty,
                credit,
                permissions,
                at=at,
                enforce_entitlements=enforce_entitlements,
                allow_self_fill=allow_self_fill,
                rules=rules,
                positions=positions,
            )
        except Exception:
            # Raised here it would stop the engine, and fail everyone else's orders with this one. Nothing has been
            # recorded for this message yet, so refusing it is safe. An error after this point does stop the engine,
            # which then starts again from the event log.
            logger.exception("Could not decide %s for order %s", type(message).__name__, message.order_id)
            decided = message
            updated, reason = apply_message(current, message, check_failure=UNEXPECTED_ERROR, at=at)
        if updated is not None and updated is not current:
            orders[updated.order_id] = updated
            by_counterparty.update(updated)
            positions.update(updated)
            changed[updated.order_id] = updated
        responses.append(
            OrderResponse(message=decided, accepted=not reason, reason=reason, snapshot=updated, processed_at=at)
        )

    return changed, tuple(responses)


@dataclass
class _OrderBookState:
    orders: dict[str, OrderSnapshot] = field(default_factory=dict)
    by_counterparty: OrdersByCounterparty = field(default_factory=OrdersByCounterparty)
    positions: ListedPositions | None = None
    firm_set_at: datetime | None = None
    limits_set_at: datetime | None = None
    seeded: bool = False


@dataclass
class OrderBookOutput(TimeSeriesSchema):
    """Output of :func:`order_book`.

    ``orders`` holds the latest snapshot of every order and ticks only for orders that changed.
    ``responses`` ticks once per batch with one response per message, in order.
    """

    orders: TSD[str, TS[OrderSnapshot]]
    responses: TS[tuple[OrderResponse, ...]]


@compute_node(active=("messages",), valid=("messages",))
def order_book(
    messages: TS[tuple[OrderMessage, ...]],
    credit: TSD[str, TS[CreditPosition]],
    permissions: TSD[str, TS[frozenset[str]]],
    rates: TS[MarketRates] = None,
    firm: TS[FirmPosition] = None,
    limits: TS[FirmLimits] = None,
    enforce_entitlements: bool = False,
    allow_self_fill: bool = False,
    initial_orders: tuple[OrderSnapshot, ...] = (),
    rules: CreditRules = CreditRules(),
    _state: STATE[_OrderBookState] = None,
) -> TSB[OrderBookOutput]:
    """Check and apply order messages, publishing order snapshots and responses.

    Only ``messages`` triggers evaluation; ``credit``, ``permissions``, ``rates``, ``firm`` and ``limits`` are read at
    their latest values when a message arrives.  Orders and responses are stamped with
    the engine time of the cycle, so a simulation run reproduces the same timestamps.

    :param messages: Batches of order messages.
    :param credit: Credit position per counterparty symbol.  A counterparty with no entry is
        unknown and its orders are refused.
    :param permissions: Allowed entitlement actions per user.
    :param rates: Reference prices and exchange rates used ahead of those in ``rules``.
    :param firm: What the firm holds in exchange contracts beyond these orders.
    :param limits: The firm's position limits, if ``rules`` say that it sends them.
    :param enforce_entitlements: When ``True``, every message's user must hold the action it needs
        (see :func:`~hgraph_oms.pre_trade.check_order_permission`).
    :param allow_self_fill: When ``True``, whoever entered or amended an order may also fill it.
    :param initial_orders: Orders to start with, e.g. rebuilt from the event log after a restart.
    :param rules: How orders are valued for the credit check.
    """
    if not _state.seeded:
        _state.seeded = True
        _state.orders.update({o.order_id: o for o in initial_orders})
        _state.by_counterparty = OrdersByCounterparty(_state.orders.values())
        _state.positions = listed_positions(_state.orders.values(), rules)

    if firm is not None and firm.valid and firm.last_modified_time != _state.firm_set_at:
        _state.firm_set_at = firm.last_modified_time
        _state.positions.set_firm(firm.value)
    if limits is not None and limits.valid and limits.last_modified_time != _state.limits_set_at:
        # Which contracts count together can change with them, so this goes through every order; it is seldom
        _state.limits_set_at = limits.last_modified_time
        held_by_firm = firm.value if firm is not None and firm.valid else None
        _state.positions = listed_positions(_state.orders.values(), rules, limits.value, held_by_firm)

    credit_now = dict(credit.value) if credit.valid else {}
    held = dict(permissions.value) if permissions.valid else {}
    rules_now = with_market_rates(rules, rates.value if rates is not None and rates.valid else None)

    at = messages.last_modified_time.replace(tzinfo=timezone.utc)
    changed, responses = process_messages(
        _state.orders,
        messages.value,
        credit_now,
        held,
        at=at,
        enforce_entitlements=enforce_entitlements,
        allow_self_fill=allow_self_fill,
        rules=rules_now,
        by_counterparty=_state.by_counterparty,
        positions=_state.positions,
    )
    return {"orders": changed, "responses": responses}
