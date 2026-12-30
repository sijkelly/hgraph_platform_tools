"""
Applying a customer file to a deployment's stores.

The file is compared with what is stored and only the differences are written, so it
can be applied again after a change or an interruption.  Nothing is ever removed: what
is stored but not in the file is left alone, because a Kafka feed may have put it there.
"""

import os
from dataclasses import dataclass
from datetime import date
from functools import partial
from typing import Any, Callable, Iterator

from hgraph_admin.customer_file import CustomerFile, CustomerFileError, KnownNames, parse_customer
from hgraph_admin.readiness import DeploymentState, Readiness, assess
from hgraph_api.config import api_config
from hgraph_api.services.credit_rules import credit_rules_from_settings
from hgraph_api.services.order_engine import MARKET_RATES_DB, order_db_target
from hgraph_api.services.tokens import OIDC, auth_settings
from hgraph_api.services.trade_delivery import trade_destination, trade_reply_topic
from hgraph_entitlements import get_db_connection, initialize_db, list_user_roles, update_user_role
from hgraph_oms.endur import load_endur_mapping
from hgraph_oms.exposure import with_market_rates
from hgraph_oms.market_rates import FX, PRICE, MarketRateStore
from hgraph_oms.products import products_from_settings
from hgraph_oms.settings import switch, tenant_id
from hgraph_static_admin import credit_store, party_store, portfolio_store

__all__ = ("LIMITS_FROM_FILE", "Change", "Stores", "plan_changes", "read_customer", "readiness")

LIMITS_FROM_FILE = "CREDIT_LIMITS_FROM_FILE"


@dataclass(frozen=True)
class Change:
    """One difference between the file and the stores. ``apply`` writes it."""

    description: str
    apply: Callable[[], object]


class Stores:
    """The stores of the deployment this process is configured for.

    :param db_dir: The API's database directory, used for SQLite.
    :raises CustomerFileError: If the directory does not exist, which would otherwise create empty stores in
        a place the API does not look.
    """

    def __init__(self, db_dir: str):
        if not os.path.isdir(db_dir):
            raise CustomerFileError([f"The database directory {db_dir} does not exist (set --db-dir)"])
        self.party = order_db_target(None, db_dir, "party_data.db")
        self.portfolio = order_db_target(None, db_dir, "portfolio_data.db")
        self.credit = order_db_target(None, db_dir, "credit_data.db")
        party_store.init_party_db(self.party)
        portfolio_store.init_portfolio_db(self.portfolio)
        credit_store.init_credit_db(self.credit)
        self.rates = MarketRateStore(order_db_target(None, db_dir, MARKET_RATES_DB))

    def users(self) -> dict[str, str]:
        connection = get_db_connection()
        try:
            initialize_db(connection)
            return list_user_roles(connection)
        finally:
            connection.close()

    def set_role(self, user_id: str, role: str) -> None:
        connection = get_db_connection()
        try:
            initialize_db(connection)
            update_user_role(connection, user_id, role)
        finally:
            connection.close()


def read_customer(data: dict[str, Any], stores: Stores) -> CustomerFile:
    """Check a customer file against this deployment.

    :raises CustomerFileError: If anything in it is wrong, it is for another customer, or it sets credit limits
        where only the credit system may.
    """
    problems: list[str] = []
    try:
        products = products_from_settings()
    except ValueError as exc:
        raise CustomerFileError([f"PRODUCTS_FILE: {exc}"]) from exc
    known = KnownNames(
        entities={e.symbol: e for e in party_store.get_all_legal_entities(stores.party)},
        portfolios=frozenset(p.symbol for p in portfolio_store.get_all_portfolios(stores.portfolio)),
    )
    try:
        customer = parse_customer(data, products=products, known=known)
    except CustomerFileError as exc:
        customer = CustomerFile(tenant_id=str(data.get("tenant_id", "")))
        problems += exc.problems

    if customer.tenant_id != tenant_id():
        problems.insert(
            0,
            f"The file is for {_named(customer.tenant_id)}, but this deployment serves {_named(tenant_id())} "
            "(tenant_id in the file must be the same as TENANT_ID)",
        )
    if data.get("credit_limits") and not switch(LIMITS_FROM_FILE, default=False):
        problems.append(
            "credit_limits: limits come from the credit system. To set them from a file until it is connected, "
            f"set {LIMITS_FROM_FILE}=true"
        )
    if problems:
        raise CustomerFileError(problems)
    return customer


def _named(tenant: str) -> str:
    return f"customer '{tenant}'" if tenant else "a customer with no name"


def _differences(
    what: str, wanted: dict[Any, Any], stored: dict[Any, Any], write: Callable[[Any], object]
) -> Iterator[Change]:
    for key, item in wanted.items():
        if stored.get(key) != item:
            name = " / ".join(str(part) for part in key) if isinstance(key, tuple) else key
            verb = "Change" if key in stored else "Add"
            yield Change(f"{verb} {what} {name}", partial(write, item))


def plan_changes(customer: CustomerFile, stores: Stores, *, set_by: str) -> list[Change]:
    """Return what has to be written for the stores to match the file, in the order to write it.

    :param set_by: Who to record against prices and exchange rates.
    """
    changes: list[Change] = []
    changes += _differences(
        "legal entity",
        {e.symbol: e for e in customer.entities},
        {e.symbol: e for e in party_store.get_all_legal_entities(stores.party)},
        lambda entity: party_store.upsert_legal_entity(stores.party, entity),
    )
    changes += _differences(
        "trading relationship",
        {(r.internal_party.symbol, r.external_party.symbol): r for r in customer.relationships},
        {
            (r.internal_party.symbol, r.external_party.symbol): r
            for r in party_store.get_all_trading_relationships(stores.party)
        },
        lambda relationship: party_store.upsert_trading_relationship(stores.party, relationship),
    )
    changes += _differences(
        "portfolio",
        {p.symbol: p for p in customer.portfolios},
        {p.symbol: p for p in portfolio_store.get_all_portfolios(stores.portfolio)},
        lambda portfolio: portfolio_store.upsert_portfolio(stores.portfolio, portfolio),
    )
    changes += _differences(
        "book",
        {b.symbol: b for b in customer.books},
        {b.symbol: b for b in portfolio_store.get_all_books(stores.portfolio)},
        lambda book: portfolio_store.upsert_book(stores.portfolio, book),
    )

    stored_limits = {
        (c.counterparty_symbol, c.limit_type): c for c in credit_store.get_all_credit_limits(stores.credit)
    }
    for limit in customer.limits:
        before = stored_limits.get((limit.counterparty_symbol, limit.limit_type))
        if before == limit:
            continue
        was = f", was {before.limit_amount:,.0f} {before.limit_currency}" if before else ""
        changes.append(
            Change(
                f"{'Change' if before else 'Add'} {limit.limit_type.value} credit limit for "
                f"{limit.counterparty_symbol}: {limit.limit_amount:,.0f} {limit.limit_currency}{was}",
                partial(credit_store.upsert_credit_limit, stores.credit, limit),
            )
        )

    stored_rates = {(rate.kind, rate.name): rate.value for rate in stores.rates.all()}
    for kind, what, rates in (
        (PRICE, "reference price", customer.reference_prices),
        (FX, "exchange rate", customer.fx_rates),
    ):
        for name, value in rates.items():
            old = stored_rates.get((kind, name))
            if old != value:
                changes.append(
                    Change(
                        f"{'Add' if old is None else 'Change'} {what} {name}: {value:g}"
                        + (f", was {old:g}" if old is not None else ""),
                        partial(stores.rates.set, kind, name, value, set_by=set_by),
                    )
                )

    # Last, so that nobody can trade on a half-finished set-up
    stored_users = stores.users()
    for user_id, role in customer.users.items():
        current = stored_users.get(user_id)
        if current != role:
            changes.append(
                Change(
                    f"Give {user_id} the role {role}" + (f", instead of {current}" if current else ""),
                    partial(stores.set_role, user_id, role),
                )
            )
    return changes


def readiness(stores: Stores) -> Readiness:
    """Say whether this deployment, as configured and with what is stored, is ready to trade.

    :raises RuntimeError: If a setting would stop the API from starting.
    """

    def setting(name: str) -> str:
        return (os.getenv(name) or api_config.get(name) or "").strip()

    mode, _verifier = auth_settings()
    destination = trade_destination()
    endur_file = setting("ENDUR_MAPPING_FILE")
    state = DeploymentState(
        users=stores.users(),
        entities=frozenset(e.symbol for e in party_store.get_all_legal_entities(stores.party)),
        limits=tuple(credit_store.get_all_credit_limits(stores.credit)),
        reported=frozenset(u.counterparty_symbol for u in credit_store.get_all_credit_utilizations(stores.credit)),
        rules=with_market_rates(credit_rules_from_settings(), stores.rates.current()),
        internal_party=setting("INTERNAL_PARTY_ID") or "INTERNAL",
        verified_sign_in=mode == OIDC,
        enforce_entitlements=switch("API_ENFORCE_ENTITLEMENTS", default=True),
        allow_self_fill=switch("ORDER_ALLOW_SELF_FILL", default=False),
        own_products=bool(setting("PRODUCTS_FILE")),
        delivers_trades=destination is not None,
        confirms_trades=bool(setting("ENDUR_URL") or trade_reply_topic()),
        portfolios=frozenset(p.symbol for p in portfolio_store.get_all_portfolios(stores.portfolio)),
        endur=load_endur_mapping(endur_file) if endur_file else None,
        limits_from_file=switch(LIMITS_FROM_FILE, default=False),
    )
    return assess(state, date.today())
