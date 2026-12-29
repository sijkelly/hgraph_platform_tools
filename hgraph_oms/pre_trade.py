"""
Pre-trade checks.

Pure functions that return a rejection reason, or an empty string when the
order may proceed.  They are given everything they need as arguments, so they
can be run live inside the order book graph and re-run offline for audit.
"""

from datetime import datetime
from typing import Iterable, Mapping

from hgraph_oms.exposure import CreditRules, convert, order_exposure
from hgraph_oms.model import CreditPosition, OrderSnapshot

__all__ = ("EXECUTE_TRADE", "OVERRIDE_ACTIONS", "check_credit", "check_entitlement", "check_override_decision")

# Entitlements action required to create or change an order
EXECUTE_TRADE = "execute_trade"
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
