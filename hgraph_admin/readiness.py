"""
What would stop a deployment from trading, or make it unsafe to.

Pure functions over a :class:`DeploymentState`, so that ``hgraph-tools customer status``
can say what is missing before the customer's first order finds out.
"""

from dataclasses import dataclass, field
from datetime import date
from typing import Mapping

from hg_oap.credit.credit_limit import CreditLimit

from hgraph_api.services.order_engine import governing_limit, in_force
from hgraph_entitlements import get_allowed_actions
from hgraph_oms.etrm import EtrmMapping, etrm_gaps
from hgraph_oms.exposure import CreditRules, convert
from hgraph_oms.pre_trade import OVERRIDE_ACTIONS
from hgraph_oms.products import find_product, limited_with

__all__ = ("DeploymentState", "Readiness", "assess")

_DEFAULT_PARTY = "INTERNAL"


@dataclass(frozen=True, kw_only=True)
class DeploymentState:
    """A deployment's settings and stored data, as far as readiness depends on them.

    :param users: Role per user ID.
    :param entities: Symbols of the legal entities.
    :param limits: Every credit limit.
    :param reported: Counterparties the credit system has reported utilisation for.
    :param rules: The credit rules in force, including prices set while running.
    :param portfolios: Symbols of the portfolios.
    :param etrm: The names in use, if trades are sent as deal requests.
    :param internal_party: Our own legal entity on trades (``INTERNAL_PARTY_ID``).
    """

    users: Mapping[str, str] = field(default_factory=dict)
    entities: frozenset[str] = frozenset()
    limits: tuple[CreditLimit, ...] = ()
    reported: frozenset[str] = frozenset()
    rules: CreditRules = CreditRules()
    internal_party: str = _DEFAULT_PARTY
    verified_sign_in: bool = False
    enforce_entitlements: bool = True
    allow_self_fill: bool = False
    own_products: bool = False
    delivers_trades: bool = False
    confirms_trades: bool = False
    portfolios: frozenset[str] = frozenset()
    etrm: EtrmMapping | None = None
    limits_from_file: bool = False


@dataclass(frozen=True)
class Readiness:
    """:param blockers: Nobody can take an order from entry to fill until these are put right.
    :param warnings: Orders can be traded, but something is unsafe, or will be refused."""

    blockers: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()


def _people(state: DeploymentState) -> tuple[list[str], list[str]]:
    can = {user: get_allowed_actions(role) for user, role in state.users.items()}
    enter = {user for user, actions in can.items() if "place_order" in actions}
    fill = {user for user, actions in can.items() if "execute_trade" in actions}
    blockers = []
    if not enter:
        blockers.append("Nobody can enter an order: give someone the Sales or Trader role")
    if not fill:
        blockers.append("Nobody can accept or fill an order: give someone the Trader role")
    if enter and fill and len(enter | fill) < 2 and not state.allow_self_fill:
        blockers.append(
            "One person cannot both enter and fill an order, and only one is set up: add another, "
            "or set ORDER_ALLOW_SELF_FILL=true for a one-person desk"
        )
    held = {action for actions in can.values() for action in actions}
    missing = [a for a in state.rules.override_approvals if OVERRIDE_ACTIONS[a] not in held]
    warnings = [f"Credit overrides are on, but nobody can give the '{approval}' approval" for approval in missing]
    if state.rules.limit_extensions and OVERRIDE_ACTIONS["credit"] not in held:
        warnings.append("Limit extensions are on, but nobody has the Credit Manager role to approve one")
    return (blockers if state.enforce_entitlements else []), warnings


def _credit(state: DeploymentState, today: date) -> tuple[list[str], list[str]]:
    by_party: dict[str, list[CreditLimit]] = {}
    for limit in state.limits:
        by_party.setdefault(limit.counterparty_symbol, []).append(limit)
    governing = {party: governing_limit(limits, today) for party, limits in by_party.items()}
    usable = {party: limit for party, limit in governing.items() if limit is not None and in_force(limit, today)}

    blockers, warnings = [], []
    if not usable and not state.rules.override_approvals and not state.rules.limit_extensions:
        blockers.append("Every order will be refused: no counterparty has a credit limit in force")
    without = sorted((state.entities | set(by_party)) - set(usable) - {state.internal_party})
    if usable and without:
        warnings.append(
            f"Orders for these will be refused, as they have no credit limit in force: {', '.join(without)}"
        )
    if usable and not state.reported:
        warnings.append(
            "The credit system has not reported what is used, so every fill counts against its limit from now on"
        )
    if state.limits_from_file and state.reported:
        warnings.append("The credit system is connected, so switch CREDIT_LIMITS_FROM_FILE off and let it decide")

    limit_currencies = {limit.limit_currency.upper() for limit in usable.values()}
    needed = {(p.currency, currency) for p in state.rules.products for currency in limit_currencies}
    for product_currency, currency in sorted(needed):
        try:
            convert(1.0, product_currency, currency, state.rules)
        except ValueError:
            warnings.append(
                f"Orders in {product_currency} will be refused against limits in {currency}: "
                f"there is no {product_currency}/{currency} exchange rate"
            )
    return blockers, warnings


def _unpriced(state: DeploymentState) -> list[str]:
    priced = {find_product(name, state.rules.products).name for name, _price in state.rules.reference_prices}
    missing = [product.name for product in state.rules.products if product.name not in priced]
    if not missing:
        return []
    problems = [f"Market orders will be refused for these, as they have no reference price: {', '.join(missing)}"]
    if index_priced := [p.name for p in state.rules.products if p.is_index_priced and p.name in missing]:
        problems.append(f"So will every order for these, whose price is a differential: {', '.join(index_priced)}")
    return problems


def _undated(state: DeploymentState, today: date) -> list[str]:
    """Warn of exchange contracts whose last trading days are missing or have run out."""
    undated = [
        product.name
        for product in state.rules.products
        if product.is_listed and not any(day >= today.isoformat() for _month, day in product.last_trading_days)
    ]
    if not undated:
        return []
    return [
        f"Contracts of these are refused only once their month is over: give last_trading_days for {', '.join(undated)}"
    ]


def _unlimited(state: DeploymentState) -> list[str]:
    products = state.rules.products
    if state.rules.needs_firm_limits:
        return []  # the firm sends them, and an alert says if it has not
    without = [product.name for product in products if product.is_listed and not limited_with(product, products)]
    if not without:
        return []
    return [f"Every order for these will be refused, as they have no position_limits: {', '.join(without)}"]


def _etrm(state: DeploymentState) -> list[str]:
    if state.etrm is None:
        return []
    gaps = etrm_gaps(
        state.etrm,
        counterparties={limit.counterparty_symbol for limit in state.limits},
        portfolios=state.portfolios,
        products=state.rules.products,
        traders={user for user, role in state.users.items() if "place_order" in get_allowed_actions(role)},
    )
    return [
        f"Trades with these {kind} will not reach the ETRM, as ETRM_MAPPING_FILE does not name them: {', '.join(names)}"
        for kind, names in gaps.items()
    ]


def assess(state: DeploymentState, today: date) -> Readiness:
    """Say what stops this deployment from trading, and what is unsafe or missing."""
    people_blockers, people_warnings = _people(state)
    credit_blockers, credit_warnings = _credit(state, today)
    warnings = []
    if not state.verified_sign_in:
        warnings.append("Sign-in is not checked (AUTH_MODE=header): anyone who can reach the API can act as anyone")
    if not state.enforce_entitlements:
        warnings.append("Roles are not enforced (API_ENFORCE_ENTITLEMENTS=false)")
    warnings += people_warnings + credit_warnings + _unpriced(state) + _undated(state, today) + _unlimited(state)
    if not state.own_products:
        warnings.append("The demo product list is in use: set PRODUCTS_FILE to the customer's own")
    if state.internal_party == _DEFAULT_PARTY:
        warnings.append("Trades will name our side 'INTERNAL': set INTERNAL_PARTY_ID to the customer's legal entity")
    elif state.internal_party not in state.entities:
        warnings.append(f"INTERNAL_PARTY_ID is '{state.internal_party}', which is not one of the legal entities")
    if not state.delivers_trades:
        warnings.append("Booked trades stay on this server: set ETRM_URL or TRADE_KAFKA_TOPIC to send them to the ETRM")
    elif not state.confirms_trades:
        warnings.append(
            "The ETRM has no way to say it refused a trade: set TRADE_REPLY_KAFKA_TOPIC to where it answers"
        )
    warnings += _etrm(state)
    return Readiness(blockers=tuple(people_blockers + credit_blockers), warnings=tuple(warnings))
