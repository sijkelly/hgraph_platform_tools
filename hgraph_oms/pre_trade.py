"""
Pre-trade checks.

Pure functions that return a rejection reason, or an empty string when the
order may proceed.  They are given everything they need as arguments, so they
can be run live inside the order book graph and re-run offline for audit.
"""

from datetime import datetime
from typing import Iterable, Mapping

from hgraph_oms.exposure import CreditRules, convert, order_exposure
from hgraph_oms.model import (
    AmendOrder,
    CancelOrder,
    CreditPosition,
    FillOrder,
    NewOrder,
    OrderMessage,
    OrderSnapshot,
    OrderStatus,
)

__all__ = (
    "PLACE_ORDER",
    "EXECUTE_TRADE",
    "DRAFT_ONLY",
    "OVERRIDE_ACTIONS",
    "check_credit",
    "check_draft_only",
    "check_entitlement",
    "check_fill",
    "check_order_permission",
    "check_override_decision",
)

# Entitlements actions: entering an order, and accepting, rejecting or filling one
PLACE_ORDER = "place_order"
EXECUTE_TRADE = "execute_trade"
# Marks an AI agent, which may never change an order
DRAFT_ONLY = "draft_only"
# Approvals a credit override can need, and the entitlements action that lets a user give each one
OVERRIDE_ACTIONS: Mapping[str, str] = {
    "compliance": "approve_override_compliance",
    "credit": "approve_override_credit",
    "senior_management": "approve_override_senior_management",
}


def check_credit(
    order: OrderSnapshot,
    others: Iterable[OrderSnapshot],
    position: CreditPosition | None,
    rules: CreditRules,
    *,
    at: datetime,
) -> str:
    """Check an order against its counterparty's credit limit.

    What is committed is the utilisation the credit system reports, plus the counterparty's other
    open orders, plus fills made since that report.  An order that cannot be checked is refused.
    Buys and sells add up; they are not netted.

    :param order: The order as it would be if accepted.
    :param others: Every other order.  Those for other counterparties are ignored.
    :param position: The counterparty's credit position, or ``None`` if the counterparty is unknown.
    :param at: When the order is being checked; a limit must be in force on that (UTC) date.
    :returns: A rejection reason, or an empty string.
    """
    counterparty = order.details.counterparty
    if not counterparty.strip():
        return "A counterparty is required for the credit check"
    if position is None:
        return f"Unknown counterparty '{counterparty}': use the exact symbol from the counterparty list"

    if position.limit_amount is None:
        return f"No credit limit is set for {counterparty}"

    today = at.date()
    if position.status != "Active":
        return f"The credit limit for {counterparty} is not active (status: {position.status})"
    if position.effective_date is not None and today < position.effective_date:
        return f"The credit limit for {counterparty} does not start until {position.effective_date.isoformat()}"
    if position.expiry_date is not None and today > position.expiry_date:
        return f"The credit limit for {counterparty} expired on {position.expiry_date.isoformat()}"

    limit, currency = position.limit_amount, position.currency
    try:
        exposure = order_exposure(order, rules, currency, reported_to=position.utilized_as_of)
    except ValueError as exc:
        return f"The order cannot be valued for the credit check: {exc}"

    try:
        committed = convert(position.utilized_amount, position.utilized_currency, currency, rules)
    except ValueError as exc:
        return f"Credit used by {counterparty} cannot be compared with its limit: {exc}"
    for other in others:
        if other.details.counterparty != counterparty:
            continue
        try:
            committed += order_exposure(other, rules, currency, reported_to=position.utilized_as_of)
        except ValueError as exc:
            return f"Existing order {other.order_id} for {counterparty} cannot be valued for the credit check: {exc}"

    if committed >= limit:
        return f"Credit limit exceeded for {counterparty}: {committed:,.0f} of {limit:,.0f} {currency} committed"
    if committed + exposure > limit:
        return (
            f"Order exposure {exposure:,.0f} {currency} would breach credit limit for {counterparty}: "
            f"{committed:,.0f} of {limit:,.0f} {currency} already committed"
        )
    return ""


def check_entitlement(user_id: str, action: str, permissions: Mapping[str, frozenset[str]] | None) -> str:
    """Check the user holds ``action``.

    :param permissions: Allowed actions per user, or ``None`` when entitlements are not enforced.
    :returns: A rejection reason, or an empty string.
    """
    if permissions is None:
        return ""
    if not user_id:
        return "User ID is required"
    if action not in permissions.get(user_id, frozenset()):
        return f"User '{user_id}' lacks permission '{action}'"
    return ""


def check_draft_only(user_id: str, permissions: Mapping[str, frozenset[str]]) -> str:
    """Refuse an AI agent, which may draft an order but never submit or change one.

    This is never skipped, whether or not entitlements are enforced, and no other permission outweighs it.
    """
    if DRAFT_ONLY in permissions.get(user_id, frozenset()):
        return f"'{user_id}' is an AI agent: it can draft an order for a person to confirm, but not change one"
    return ""


def check_order_permission(
    message: OrderMessage, current: OrderSnapshot | None, permissions: Mapping[str, frozenset[str]] | None
) -> str:
    """Check the user may send this message about this order.

    Entering and amending need ``place_order``; accepting, rejecting and filling need ``execute_trade``.
    Someone who only has ``place_order`` can amend and cancel the orders they entered, not other people's.

    :param current: The order as it stands, or ``None`` if there is none.
    :param permissions: Allowed actions per user, or ``None`` when entitlements are not enforced.
    :returns: A rejection reason, or an empty string.
    """
    if permissions is None:
        return ""
    if not isinstance(message, (NewOrder, AmendOrder, CancelOrder)):
        return check_entitlement(message.user_id, EXECUTE_TRADE, permissions)

    executes = not check_entitlement(message.user_id, EXECUTE_TRADE, permissions)
    if isinstance(message, CancelOrder) and executes:
        return ""
    failure = check_entitlement(message.user_id, PLACE_ORDER, permissions)
    if failure or executes or isinstance(message, NewOrder) or current is None:
        return failure
    if message.user_id not in current.entered_by:
        return f"Only a trader or whoever entered order {current.order_id} can amend or cancel it"
    return ""


def check_fill(message: FillOrder, current: OrderSnapshot | None, *, allow_self_fill: bool) -> str:
    """Check who is filling the order, and that the price is no worse than its limit.

    An order that cannot be filled at all is left for the state machine to refuse.

    :param allow_self_fill: Whether whoever entered or amended the order may also fill it.
    :returns: A rejection reason, or an empty string.
    """
    if current is None or current.status not in (OrderStatus.WORKING, OrderStatus.PARTIALLY_FILLED):
        return ""
    if not allow_self_fill and message.user_id in current.entered_by:
        return "An order must be filled by someone other than whoever entered or amended it"
    limit = current.details.price
    if limit is None:
        return ""
    buying = current.details.side == "Buy"
    if message.price > limit if buying else message.price < limit:
        return (
            f"Fill price {message.price:g} is worse than the order's limit: "
            f"{'at most' if buying else 'at least'} {limit:g} for a {current.details.side} order"
        )
    return ""


def check_override_decision(
    user_id: str, approval: str | None, rules: CreditRules, permissions: Mapping[str, frozenset[str]]
) -> str:
    """Check the user may decide a credit override.

    Unlike :func:`check_entitlement` this is never skipped, whether or not entitlements are enforced.

    :param approval: The approval being given, or ``None`` when declining, which any approver may do.
    :returns: A rejection reason, or an empty string.
    """
    if not rules.override_approvals:
        return "Credit overrides are switched off"
    if approval is not None:
        if approval not in rules.override_approvals:
            return f"Approval must be one of: {', '.join(rules.override_approvals)}"
        return check_entitlement(user_id, OVERRIDE_ACTIONS[approval], permissions)
    failures = [check_entitlement(user_id, OVERRIDE_ACTIONS[a], permissions) for a in rules.override_approvals]
    return "" if "" in failures else failures[0]
