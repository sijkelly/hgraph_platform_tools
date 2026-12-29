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

from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Mapping

from hgraph import STATE, TS, TSB, TSD, TimeSeriesSchema, compute_node

from hgraph_oms.exposure import CreditRules, order_value
from hgraph_oms.model import (
    AcceptOrder,
    AmendOrder,
    ApproveCredit,
    CreditPosition,
    DeclineCredit,
    FillOrder,
    NewOrder,
    OrderDetails,
    OrderMessage,
    OrderResponse,
    OrderSnapshot,
    OrderStatus,
)
from hgraph_oms.pre_trade import (
    check_credit,
    check_draft_only,
    check_fill,
    check_order_permission,
    check_override_decision,
)
from hgraph_oms.state_machine import amended_details, apply_message

__all__ = ("OrderBookOutput", "process_messages", "order_book")


def _reduces(current: OrderSnapshot, details: OrderDetails) -> bool:
    """Whether amending an order to ``details`` leaves it taking no more credit than it does now."""
    if details.price is None or current.details.price is None:
        return details.price is current.details.price and details.quantity <= current.details.quantity
    remaining = max(details.quantity - current.filled_quantity, 0.0)
    return remaining * details.price <= current.remaining_quantity * current.details.price


def _with_hold(message: OrderMessage, hold: str) -> OrderMessage:
    assert isinstance(message, (NewOrder, AmendOrder, ApproveCredit))
    return replace(message, credit_hold=hold)


def _credit_checked(
    message: OrderMessage,
    current: OrderSnapshot | None,
    orders: Mapping[str, OrderSnapshot],
    credit: Mapping[str, CreditPosition],
    rules: CreditRules,
    at: datetime,
) -> tuple[OrderMessage, str]:
    """Run the credit check a message calls for.

    What the check decides about a hold or an override is written onto the message, so that it is
    logged and a replay repeats it without the credit data of the day.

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
            order = None if _reduces(current, details) else replace(current, details=details)
    elif isinstance(message, (AcceptOrder, ApproveCredit)):
        if isinstance(message, AcceptOrder):
            message = replace(message, credit_override=False)
        else:
            message = replace(message, credit_hold=None)
        order = current if pending else None
    if order is None:
        return message, ""

    position = credit.get(order.details.counterparty)
    others = (o for o in orders.values() if o.order_id != order.order_id)
    failure = check_credit(order, others, position, rules, at=at)
    no_limit = position is not None and position.limit_amount is None and bool(failure)

    if isinstance(message, ApproveCredit):
        if not no_limit:
            return message, failure or "Cannot approve a credit override: the counterparty has a credit limit"
    elif not failure:
        return (message if isinstance(message, AcceptOrder) else _with_hold(message, "")), ""
    elif not no_limit or not rules.override_approvals:
        return message, failure

    if isinstance(message, AcceptOrder):
        given = {a.approval for a in order.credit_approvals}
        missing = [a for a in rules.override_approvals if a not in given]
        if missing:
            return message, f"{failure}. Still needs override approval from: {', '.join(missing)}"
        return replace(message, credit_override=True), ""

    if isinstance(message, AmendOrder) and not pending:
        return message, f"{failure}, so an order that has been accepted cannot be made bigger"
    try:
        value, currency = order_value(order, rules)  # the approvers must be able to see what they approve
    except ValueError as exc:
        return message, f"{failure}, and the order cannot be valued for an override: {exc}"
    return _with_hold(message, f"{failure} (order value {value:,.0f} {currency})"), ""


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
) -> tuple[dict[str, OrderSnapshot], tuple[OrderResponse, ...]]:
    """Check and apply a batch of messages in order.

    :param orders: All known orders by ID.  Updated in place.
    :param messages: The messages to process, in arrival order.
    :param credit: Credit position per counterparty symbol.
    :param permissions: Allowed actions per user.  AI agents are refused and credit override decisions
        are checked against these even when entitlements are not enforced.
    :param at: Processing time stamped on the orders and responses, and the date limits must be valid on.
    :param enforce_entitlements: Whether every message needs its user to hold the matching action.
    :param allow_self_fill: Whether whoever entered or amended an order may also fill it.
    :param rules: How orders are valued for the credit check.
    :returns: ``(changed, responses)`` — the orders that changed, and one response per message.
    """
    changed: dict[str, OrderSnapshot] = {}
    responses: list[OrderResponse] = []

    for message in messages:
        current = orders.get(message.order_id)
        failure = check_draft_only(message.user_id, permissions)
        if failure:
            pass
        elif isinstance(message, (ApproveCredit, DeclineCredit)):
            approval = message.approval if isinstance(message, ApproveCredit) else None
            failure = check_override_decision(message.user_id, approval, rules, permissions)
        else:
            failure = check_order_permission(message, current, permissions if enforce_entitlements else None)
        if not failure and isinstance(message, FillOrder):
            failure = check_fill(message, current, allow_self_fill=allow_self_fill)
        if not failure:
            message, failure = _credit_checked(message, current, orders, credit, rules, at)

        updated, reason = apply_message(current, message, check_failure=failure, at=at)
        if updated is not None and updated is not current:
            orders[updated.order_id] = updated
            changed[updated.order_id] = updated
        responses.append(
            OrderResponse(message=message, accepted=not reason, reason=reason, snapshot=updated, processed_at=at)
        )

    return changed, tuple(responses)


@dataclass
class _OrderBookState:
    orders: dict[str, OrderSnapshot] = field(default_factory=dict)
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
    enforce_entitlements: bool = False,
    allow_self_fill: bool = False,
    initial_orders: tuple[OrderSnapshot, ...] = (),
    rules: CreditRules = CreditRules(),
    _state: STATE[_OrderBookState] = None,
) -> TSB[OrderBookOutput]:
    """Check and apply order messages, publishing order snapshots and responses.

    Only ``messages`` triggers evaluation; ``credit`` and ``permissions`` are read at
    their latest values when a message arrives.  Orders and responses are stamped with
    the engine time of the cycle, so a simulation run reproduces the same timestamps.

    :param messages: Batches of order messages.
    :param credit: Credit position per counterparty symbol.  A counterparty with no entry is
        unknown and its orders are refused.
    :param permissions: Allowed entitlement actions per user.
    :param enforce_entitlements: When ``True``, every message's user must hold the action it needs
        (see :func:`~hgraph_oms.pre_trade.check_order_permission`).
    :param allow_self_fill: When ``True``, whoever entered or amended an order may also fill it.
    :param initial_orders: Orders to start with, e.g. rebuilt from the event log after a restart.
    :param rules: How orders are valued for the credit check.
    """
    if not _state.seeded:
        _state.seeded = True
        _state.orders.update({o.order_id: o for o in initial_orders})

    credit_now = dict(credit.value) if credit.valid else {}
    held = dict(permissions.value) if permissions.valid else {}

    at = messages.last_modified_time.replace(tzinfo=timezone.utc)
    changed, responses = process_messages(
        _state.orders,
        messages.value,
        credit_now,
        held,
        at=at,
        enforce_entitlements=enforce_entitlements,
        allow_self_fill=allow_self_fill,
        rules=rules,
    )
    return {"orders": changed, "responses": responses}
