"""Create the demo's made-up companies, credit limits, books, users and earlier orders.

Usage:
    python -m scripts.demo.seed --db-dir /data

Does nothing if the directory has been seeded before, so it is safe to run on every start.
"""

import argparse
import os
from datetime import date, datetime, timedelta, timezone

from hg_oap.credit.credit_limit import CreditLimit, CreditLimitType, CreditStatus, CreditUtilization
from hg_oap.parties.party import LegalEntity, PartyClassification
from hg_oap.portfolio.portfolio_info import BookInfo, BookType, PortfolioInfo, PortfolioStatus, PortfolioType

from hgraph_api.services.credit_rules import credit_rules_from_settings
from hgraph_api.services.order_engine import (
    ORDER_EVENTS_DB,
    details_from_fields,
    new_order_id,
    sync_credit,
    sync_permissions,
)
from hgraph_entitlements import get_db_connection, initialize_db, update_user_role
from hgraph_oms.engine import OrderEngine
from hgraph_oms.model import AcceptOrder, NewOrder
from hgraph_static_admin.credit_store import init_credit_db, upsert_credit_limit, upsert_credit_utilization
from hgraph_static_admin.party_store import init_party_db, upsert_legal_entity
from hgraph_static_admin.portfolio_store import init_portfolio_db, upsert_book, upsert_portfolio

__all__ = ("seed",)

_DESK = "DEMO-DESK"
_USER = PartyClassification.NON_FINANCIAL_END_USER

# symbol, name, credit limit and credit already used, in USD
_CLIENTS = (
    ("LARKMOOR", "Larkmoor Energy", 40_000_000.0, 12_000_000.0),
    ("TARNWICK", "Tarnwick Utilities", 25_000_000.0, 9_000_000.0),
    ("PELLBROOK", "Pellbrook Gas", 15_000_000.0, 12_300_000.0),
)

# The names are the demo accounts on the front end's sign-in screen
_USERS = (("sales1", "Sales"), ("demo", "Trader"), ("admin", "Super User"), ("ai-agent", "AI Agent"))


def seed(db_dir: str, today: date) -> bool:
    """Create the demo data in ``db_dir``.

    :returns: ``False`` if it was already there, in which case nothing is changed.
    """
    os.makedirs(db_dir, exist_ok=True)
    marker = os.path.join(db_dir, ".demo-seeded")
    if os.path.exists(marker):
        return False

    party_db = os.path.join(db_dir, "party_data.db")
    credit_db = os.path.join(db_dir, "credit_data.db")
    _seed_clients(party_db, credit_db, today)
    _seed_books(os.path.join(db_dir, "portfolio_data.db"))

    connection = get_db_connection()
    try:
        initialize_db(connection)
        for user_id, role in _USERS:
            update_user_role(connection, user_id, role)
    finally:
        connection.close()

    _seed_orders(os.path.join(db_dir, ORDER_EVENTS_DB), credit_db, party_db, today)
    with open(marker, "w") as file:
        file.write(today.isoformat())
    return True


def _seed_clients(party_db: str, credit_db: str, today: date) -> None:
    init_party_db(party_db)
    init_credit_db(credit_db)
    upsert_legal_entity(
        party_db,
        LegalEntity(symbol=_DESK, name="Demo Trading Desk", classification=PartyClassification.SWAP_DEALER),
    )
    for symbol, name, limit, used in _CLIENTS:
        upsert_legal_entity(party_db, LegalEntity(symbol=symbol, name=name, classification=_USER, jurisdiction="US"))
        upsert_credit_limit(
            credit_db,
            CreditLimit(
                counterparty_symbol=symbol,
                limit_type=CreditLimitType.TOTAL,
                limit_amount=limit,
                limit_currency="USD",
                effective_date=today - timedelta(days=90),
                expiry_date=today + timedelta(days=275),
                status=CreditStatus.ACTIVE,
                approved_by="Credit Committee",
                last_review_date=today - timedelta(days=90),
            ),
        )
        upsert_credit_utilization(
            credit_db,
            CreditUtilization(
                counterparty_symbol=symbol,
                utilized_amount=used,
                limit_amount=limit,
                available_amount=limit - used,
                utilization_percentage=round(100 * used / limit, 1),
                as_of_timestamp=datetime.now(timezone.utc).isoformat(timespec="seconds"),
            ),
        )


def _seed_books(portfolio_db: str) -> None:
    init_portfolio_db(portfolio_db)
    for symbol, name, book, book_name, owner in (
        ("GAS-TRADING", "Gas Trading Portfolio", "GAS-BOOK-1", "Gas Trading Book 1", "Gas Desk"),
        ("POWER-TRADING", "Power Trading Portfolio", "POWER-BOOK-1", "Power Trading Book 1", "Power Desk"),
    ):
        upsert_portfolio(
            portfolio_db,
            PortfolioInfo(
                symbol=symbol,
                name=name,
                portfolio_type=PortfolioType.TRADING,
                owner=owner,
                base_currency="USD",
                legal_entity_symbol=_DESK,
                status=PortfolioStatus.ACTIVE,
            ),
        )
        upsert_book(
            portfolio_db,
            BookInfo(
                symbol=book,
                name=book_name,
                book_type=BookType.TRADING,
                owner=owner,
                base_currency="USD",
                portfolio_symbol=symbol,
                status=PortfolioStatus.ACTIVE,
            ),
        )


def _seed_orders(order_db: str, credit_db: str, party_db: str, today: date) -> None:
    """Enter two orders that are already being worked, so the order screen is not empty."""
    gas = {"instrument": "Henry Hub Natural Gas", "unit": "MMBtu", "portfolio": "GAS-TRADING", "book": "GAS-BOOK-1"}
    orders = (
        {**gas, "side": "Buy", "quantity": "20000", "price": "3.70", "counterparty": "PELLBROOK"},
        {**gas, "side": "Sell", "quantity": "30000", "price": "3.95", "counterparty": "LARKMOOR"},
    )
    engine = OrderEngine(order_db, credit_rules=credit_rules_from_settings())
    engine.start()
    try:
        for user_id in ("sales1", "demo"):
            sync_permissions(engine, user_id)
        for fields in orders:
            details = details_from_fields(**fields, delivery_period=f"Q2 {today.year + 1}", order_type="Limit")
            sync_credit(engine, credit_db, party_db, details.counterparty)
            order_id = new_order_id()
            for message in (
                NewOrder(order_id=order_id, user_id="sales1", details=details),
                AcceptOrder(order_id=order_id, user_id="demo"),
            ):
                response = engine.submit(message)
                if not response.accepted:
                    raise RuntimeError(f"Demo order refused: {response.reason}")
    finally:
        engine.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create the demo data")
    parser.add_argument("--db-dir", required=True, help="The API's database directory")
    args = parser.parse_args()
    print("Demo data created" if seed(args.db_dir, date.today()) else "Demo data is already there")
