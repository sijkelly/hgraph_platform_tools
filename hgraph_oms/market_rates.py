"""
Reference prices and exchange rates set while the system runs.

Market orders are valued at a reference price, and orders in another currency than
the credit limit's at an exchange rate.  Both can be given in the settings, which
are read when the API starts; a value stored here is used in place of the setting
from the next order on.  Each records who set it and when, because an old price
understates or overstates what an order takes from a credit limit.

A product can also have a price for one delivery month.  Those only value the desk's trades
(:mod:`hgraph_oms.profit`): the credit check keeps to the product's one reference price.
"""

import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone

from hgraph_oms.db import Database, get_database
from hgraph_oms.model import MarketRates

__all__ = ("PRICE", "MONTH_PRICE", "FX", "MarketRate", "MarketRateStore", "currency_pair", "month_price_name")

PRICE = "price"
MONTH_PRICE = "month price"
FX = "fx"

_PAIR = re.compile(r"^([A-Za-z]{3})/([A-Za-z]{3})$")

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS market_rates (
    kind       TEXT NOT NULL,
    name       TEXT NOT NULL,
    value      DOUBLE PRECISION NOT NULL,
    set_by     TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (kind, name)
)
"""


@dataclass(frozen=True, kw_only=True)
class MarketRate:
    """One stored value.

    :param kind: ``PRICE``, ``MONTH_PRICE`` or ``FX``.
    :param name: The product's name, that and a month (:func:`month_price_name`), or a currency pair such as
        ``EUR/USD``.
    """

    kind: str
    name: str
    value: float
    set_by: str = ""
    updated_at: str = ""


def month_price_name(product: str, month: str) -> str:
    """Return what the price for a delivery month is stored under.

    :param month: Such as ``2027-01``.
    """
    return f"{product} {month}"


def currency_pair(text: str) -> str:
    """Return a currency pair in upper case, or an empty string if the text is not one."""
    match = _PAIR.match(text.strip())
    if match is None or match.group(1).upper() == match.group(2).upper():
        return ""
    return text.strip().upper()


class MarketRateStore:
    """Store of reference prices and exchange rates.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`.
    """

    def __init__(self, db: str | Database):
        self._db = get_database(db)
        if self._db.needs_init("market_rates"):
            self._db.create(_CREATE_TABLE_SQL)

    def set(self, kind: str, name: str, value: float, *, set_by: str) -> None:
        """Store a value, replacing the one there is.

        :param name: For ``PRICE`` the product's own name, not an alias.
        :raises ValueError: If the value is not a positive number, or an ``FX`` name is not a currency pair.
        """
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"the value for {name} must be a number above zero")
        with self._db.transaction() as tx:
            if kind == FX:
                name = currency_pair(name)
                if not name:
                    raise ValueError("an exchange rate needs a pair of currency codes such as EUR/USD")
                # The rate works both ways, so keeping EUR/USD and USD/EUR would let them disagree
                base, _, quote = name.partition("/")
                tx.execute("DELETE FROM market_rates WHERE kind = ? AND name = ?", (FX, f"{quote}/{base}"))
            elif kind not in (PRICE, MONTH_PRICE):
                raise ValueError(f"unknown kind of rate '{kind}'")
            tx.execute(
                "INSERT INTO market_rates (kind, name, value, set_by, updated_at) VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT (kind, name) DO UPDATE SET value = excluded.value, set_by = excluded.set_by, "
                "updated_at = excluded.updated_at",
                (kind, name, value, set_by, datetime.now(timezone.utc).isoformat()),
            )

    def remove(self, kind: str, name: str) -> bool:
        """Remove a stored value, so that the setting applies again. Returns whether there was one."""
        return self._db.execute("DELETE FROM market_rates WHERE kind = ? AND name = ?", (kind, name)) > 0

    def all(self) -> list[MarketRate]:
        """Return every stored value, by kind and name."""
        rows = self._db.query("SELECT kind, name, value, set_by, updated_at FROM market_rates ORDER BY kind, name")
        return [MarketRate(**row) for row in rows]

    def current(self) -> MarketRates:
        """Return the stored values as the order engine takes them."""
        rates = self.all()
        return MarketRates(
            reference_prices=tuple((r.name, r.value) for r in rates if r.kind == PRICE),
            fx_rates=tuple((r.name, r.value) for r in rates if r.kind == FX),
        )
