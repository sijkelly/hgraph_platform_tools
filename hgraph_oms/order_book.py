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

from hgraph_oms.exposure import CreditRules
from hgraph_oms.model import (
    AmendOrder,
    CreditPosition,
    NewOrder,
    OrderDetails,
    OrderMessage,
    OrderResponse,
    OrderSnapshot,
    OrderStatus,
)
from hgraph_oms.pre_trade import EXECUTE_TRADE, OVERRIDE_CREDIT, check_credit, check_entitlement
from hgraph_oms.state_machine import amended_details, apply_message

__all__ = ("OrderBookOutput", "process_messages", "order_book")


def _reduces(current: OrderSnapshot, details: OrderDetails) -> bool:
    """Whether amending an order to ``details`` leaves it taking no more credit than it does now."""
    if details.price is None or current.details.price is None:
        return details.price is current.details.price and details.quantity <= current.details.quantity
    remaining = max(details.quantity - current.filled_quantity, 0.0)
    return remaining * details.price <= current.remaining_quantity * current.details.price


def process_messages(
    orders: dict[str, OrderSnapshot],
    messages: tuple[OrderMessage, ...],
    credit: Mapping[str, CreditPosition],
    permissions: Mapping[str, frozenset[str]] | None = None,
    *,
    at: datetime,
    rules: CreditRules = CreditRules(),
    override_permissions: Mapping[str, frozenset[str]] | None = None,
) -> tuple[dict[str, OrderSnapshot], tuple[OrderResponse, ...]]:
    """Check and apply a batch of messages in order.

    :param orders: All known orders by ID.  Updated in place.
    :param messages: The messages to process, in arrival order.
    :param credit: Credit position per counterparty symbol.
    :param permissions: Allowed actions per user, or ``None`` when entitlements are not enforced.
    :param at: Processing time stamped on the orders and responses, and the date limits must be valid on.
    :param rules: How orders are valued for the credit check.
    :param override_permissions: Allowed actions per user, for credit overrides.  These are checked
        even when ``permissions`` is ``None``: a user not listed cannot override.
    :returns: ``(changed, responses)`` — the orders that changed, and one response per message.
    """
    changed: dict[str, OrderSnapshot] = {}
    responses: list[OrderResponse] = []

    for message in messages:
        current = orders.get(message.order_id)
        failure = check_entitlement(message.user_id, EXECUTE_TRADE, permissions)

        proposed: OrderSnapshot | None = None
        if isinstance(message, NewOrder):
            proposed = OrderSnapshot(order_id=message.order_id, details=message.details, status=OrderStatus.PENDING)
        elif isinstance(message, AmendOrder) and current is not None and current.is_open:
            details = amended_details(current.details, message)
            # Taking risk off is always allowed, whatever has happened to the limit
            if not _reduces(current, details):
                proposed = replace(current, details=details)

        if isinstance(message, (NewOrder, AmendOrder)):
            if proposed is not None and not failure:
                failure = check_credit(
                    proposed,
                    (o for o in orders.values() if o.order_id != message.order_id),
                    credit.get(proposed.details.counterparty),
                    rules,
                    at=at,
                    override_reason=message.credit_override_reason,
                    override_failure=check_entitlement(message.user_id, OVERRIDE_CREDIT, override_permissions or {}),
                )
        elif failure:
            # Not entitled: refuse without touching the order
            responses.append(
                OrderResponse(message=message, accepted=False, reason=failure, snapshot=current, processed_at=at)
            )
            continue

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
    :param enforce_entitlements: When ``True``, every message's user must hold ``execute_trade``.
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
        held if enforce_entitlements else None,
        at=at,
        rules=rules,
        override_permissions=held,
    )
    return {"orders": changed, "responses": responses}
