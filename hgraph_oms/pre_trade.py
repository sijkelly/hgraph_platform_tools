"""
Pre-trade checks.

Pure functions that return a rejection reason, or an empty string when the
order may proceed.  They are given everything they need as arguments, so they
can be run live inside the order book graph and re-run offline for audit.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Mapping

from hgraph_oms.exposure import CreditRules, convert, order_exposure, order_value, uses_credit
from hgraph_oms.model import (
    AmendOrder,
    CancelFill,
    CancelOrder,
    CorrectFill,
    CreditPosition,
    ExtensionTerms,
    FillOrder,
    NewOrder,
    OrderMessage,
    OrderSnapshot,
    OrderStatus,
    RequestCreditExtension,
)

__all__ = (
    "PLACE_ORDER",
    "EXECUTE_TRADE",
    "CORRECT_TRADE",
    "DRAFT_ONLY",
    "OVERRIDE_ACTIONS",
    "CreditRoom",
    "check_credit",
    "check_draft_only",
    "check_entitlement",
    "check_fill",
    "check_fill_change",
    "check_order_permission",
    "credit_room",
    "check_override_decision",
    "check_extension_decision",
    "extension_terms",
)

# Entitlements actions: entering an order, and accepting, rejecting or filling one
PLACE_ORDER = "place_order"
EXECUTE_TRADE = "execute_trade"
# Correcting or cancelling a booked trade
CORRECT_TRADE = "correct_trade"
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
    An exchange's contract only needs a known counterparty, unless the rules check the clearing broker's credit.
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
    if not uses_credit(order.details, rules):
        return ""

    if position.limit_amount is None:
        return f"No credit limit is set for {counterparty}"
    if problem := _not_in_force(position, at):
        return problem

    limit, currency = position.limit_amount, position.currency
    try:
        committed, exposure = _credit_used(order, others, position, rules, currency)
    except ValueError as exc:
        return str(exc)

    if committed >= limit:
        return f"Credit limit exceeded for {counterparty}: {committed:,.0f} of {limit:,.0f} {currency} committed"
    if committed + exposure > limit:
        return (
            f"Order exposure {exposure:,.0f} {currency} would breach credit limit for {counterparty}: "
            f"{committed:,.0f} of {limit:,.0f} {currency} already committed"
        )
    return ""


def _not_in_force(position: CreditPosition, at: datetime) -> str:
    counterparty, today = position.counterparty, at.date()
    if position.status != "Active":
        return f"The credit limit for {counterparty} is not active (status: {position.status})"
    if position.effective_date is not None and today < position.effective_date:
        return f"The credit limit for {counterparty} does not start until {position.effective_date.isoformat()}"
    if position.expiry_date is not None and today > position.expiry_date:
        return f"The credit limit for {counterparty} expired on {position.expiry_date.isoformat()}"
    return ""


def _credit_used(
    order: OrderSnapshot,
    others: Iterable[OrderSnapshot],
    position: CreditPosition,
    rules: CreditRules,
    currency: str,
) -> tuple[float, float]:
    """Return what is already committed, and what the order adds, in ``currency``.

    :raises ValueError: If either cannot be worked out, with a reason for the trader.
    """
    counterparty = position.counterparty
    try:
        exposure = order_exposure(order, rules, currency, reported_to=position.utilized_as_of)
    except ValueError as exc:
        raise ValueError(f"The order cannot be valued for the credit check: {exc}") from exc
    try:
        committed = convert(position.utilized_amount, position.utilized_currency, currency, rules)
    except ValueError as exc:
        raise ValueError(f"Credit used by {counterparty} cannot be compared with its limit: {exc}") from exc
    for other in others:
        if other.details.counterparty != counterparty or not uses_credit(other.details, rules):
            continue
        try:
            committed += order_exposure(other, rules, currency, reported_to=position.utilized_as_of)
        except ValueError as exc:
            raise ValueError(
                f"Existing order {other.order_id} for {counterparty} cannot be valued for the credit check: {exc}"
            ) from exc
    return committed, exposure


@dataclass(frozen=True, kw_only=True)
class CreditRoom:
    """What an order takes from its counterparty's credit, and what that leaves.

    Amounts are in ``currency``: the limit's, or the product's if there is no limit.  ``None`` means it
    cannot be worked out, and ``problem`` says why.

    :param checked: ``False`` for an exchange's contract that is not checked against credit.
    :param used: The utilisation the credit system reports, plus our other orders and trades it does not know of.
    :param problem: Why :func:`check_credit` would refuse the order; empty if it would not.
    """

    currency: str = ""
    checked: bool = True
    limit: float | None = None
    used: float | None = None
    order_value: float | None = None
    problem: str = ""

    @property
    def left(self) -> float | None:
        """The credit left with the order counted; below zero when it does not fit."""
        if self.limit is None or self.used is None or self.order_value is None:
            return None
        return self.limit - self.used - self.order_value


def credit_room(
    order: OrderSnapshot,
    orders: Iterable[OrderSnapshot],
    position: CreditPosition | None,
    rules: CreditRules,
    *,
    at: datetime,
) -> CreditRoom:
    """Return the figures behind :func:`check_credit`, so that a person sees them before the order is refused.

    :param orders: Every order.  Held ones take no credit, and the order itself is not counted twice.
    """
    others = [o for o in orders if o.order_id != order.order_id and not o.is_held]
    problem = check_credit(order, others, position, rules, at=at)
    checked = uses_credit(order.details, rules)
    if checked and position is not None and position.limit_amount is not None:
        try:
            used, value = _credit_used(order, others, position, rules, position.currency)
        except ValueError:
            return CreditRoom(currency=position.currency, limit=position.limit_amount, problem=problem)
        return CreditRoom(
            currency=position.currency, limit=position.limit_amount, used=used, order_value=value, problem=problem
        )
    try:
        value, currency = order_value(order, rules)
    except ValueError:
        return CreditRoom(checked=checked, problem=problem)
    return CreditRoom(currency=currency, checked=checked, order_value=value, problem=problem)


def extension_terms(
    order: OrderSnapshot,
    others: Iterable[OrderSnapshot],
    position: CreditPosition | None,
    rules: CreditRules,
    *,
    at: datetime,
) -> ExtensionTerms | None:
    """Return the limit the counterparty would need for the order to pass :func:`check_credit`.

    :returns: The terms, or ``None`` if a bigger limit is not what the order needs: it already fits,
        its counterparty is unknown, its limit is not in force, or it cannot be valued.
    """
    if position is None or not order.details.counterparty.strip():
        return None
    if position.limit_amount is not None and _not_in_force(position, at):
        return None
    try:
        # With no limit yet, ask for one in the currency the product is priced in
        currency = order_value(order, rules)[1] if position.limit_amount is None else position.currency
        committed, exposure = _credit_used(order, others, position, rules, currency)
    except ValueError:
        return None
    if position.limit_amount is not None and committed + exposure <= position.limit_amount:
        return None
    return ExtensionTerms(
        requested_limit=committed + exposure,
        current_limit=position.limit_amount,
        currency=currency,
        order_value=exposure,
    )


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

    Entering, amending and asking for a limit extension need ``place_order``; accepting, rejecting and
    filling need ``execute_trade``.  Someone who only has ``place_order`` can do these, and cancel, for the
    orders they entered, not other people's.  Correcting or cancelling a trade needs ``correct_trade``.

    :param current: The order as it stands, or ``None`` if there is none.
    :param permissions: Allowed actions per user, or ``None`` when entitlements are not enforced.
    :returns: A rejection reason, or an empty string.
    """
    if permissions is None:
        return ""
    if isinstance(message, (CorrectFill, CancelFill)):
        return check_entitlement(message.user_id, CORRECT_TRADE, permissions)
    if not isinstance(message, (NewOrder, AmendOrder, CancelOrder, RequestCreditExtension)):
        return check_entitlement(message.user_id, EXECUTE_TRADE, permissions)

    executes = not check_entitlement(message.user_id, EXECUTE_TRADE, permissions)
    if isinstance(message, CancelOrder) and executes:
        return ""
    failure = check_entitlement(message.user_id, PLACE_ORDER, permissions)
    if failure or executes or isinstance(message, NewOrder) or current is None:
        return failure
    if message.user_id not in current.entered_by:
        return f"Only a trader or whoever entered order {current.order_id} can change it"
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
    return _worse_than_limit(message.price, current)


def check_fill_change(
    message: CorrectFill | CancelFill, current: OrderSnapshot | None, *, allow_self_fill: bool
) -> str:
    """Check who is correcting or cancelling a trade, and that a new price is no worse than the order's limit.

    :param allow_self_fill: Whether whoever entered or amended the order may also do this.
    :returns: A rejection reason, or an empty string.
    """
    if current is None:
        return ""
    if not allow_self_fill and message.user_id in current.entered_by:
        return "A trade must be corrected or cancelled by someone other than whoever entered or amended its order"
    if isinstance(message, CancelFill) or message.price is None:
        return ""
    # The limit may have been amended since the fill, so a price that stays the same is left alone
    if any(fill.fill_id == message.fill_id and fill.price == message.price for fill in current.fills):
        return ""
    return _worse_than_limit(message.price, current)


def _worse_than_limit(price: float, order: OrderSnapshot) -> str:
    limit = order.details.price
    if limit is None:
        return ""
    buying = order.details.side == "Buy"
    if price > limit if buying else price < limit:
        return (
            f"Fill price {price:g} is worse than the order's limit: "
            f"{'at most' if buying else 'at least'} {limit:g} for a {order.details.side} order"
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


def check_extension_decision(user_id: str, rules: CreditRules, permissions: Mapping[str, frozenset[str]]) -> str:
    """Check the user may decide a limit extension, which is credit's decision alone. Never skipped.

    :returns: A rejection reason, or an empty string.
    """
    if not rules.limit_extensions:
        return "Credit limit extensions are switched off"
    return check_entitlement(user_id, OVERRIDE_ACTIONS["credit"], permissions)
