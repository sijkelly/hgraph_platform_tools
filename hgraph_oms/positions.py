"""
What the desk is long or short, by product and delivery month (pure).

Counts every trade made on this platform, whether or not it has been booked or sent: the desk carries
the position from the moment it trades.  It is not the whole book, because trades entered straight into
the ETRM are not known here.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from functools import lru_cache
from typing import Iterable
from zoneinfo import ZoneInfo

from hgraph_oms.model import OrderDetails, OrderSnapshot
from hgraph_oms.strips import month_amounts
from hgraph_oms.products import (
    TERM,
    ProductSpec,
    find_product,
    hours_delivered,
    months_in,
    parse_delivery_period,
    priced_quantity,
    quantity_terms,
)

__all__ = ("Position", "UncountedTrade", "current_months", "desk_positions", "traded_months")


@dataclass(frozen=True, kw_only=True)
class Position:
    """What the desk has traded in one product for one delivery month.

    :param month: The delivery month, as ``2027-01``.
    :param unit: The unit the product is priced in, which every quantity here is in.
    :param lot: How much one lot delivers in the month, in ``unit``; 0 if the product has no lot size.
    :param trades: How many trades deliver in the month.  A trade for a quarter counts in all three.
    :param option_type: ``Call`` or ``Put`` if these are options, which are kept apart by type and ``strike``.
        How much they move with the price is not worked out, so they must not be added to a swap or future.
    """

    instrument: str
    month: str
    unit: str
    bought: float
    sold: float
    lot: float
    trades: int
    option_type: str = ""
    strike: float | None = None

    @property
    def net(self) -> float:
        """Above zero when the desk is long, below when it is short."""
        return round(self.bought - self.sold, 6)

    @property
    def net_lots(self) -> float | None:
        """The same in lots, or ``None`` if the product has no lot size."""
        return round((self.bought - self.sold) / self.lot, 6) if self.lot else None


@dataclass(frozen=True, kw_only=True)
class UncountedTrade:
    """A trade that is in no position, and why: for example, its product has left the product list."""

    trade_id: str
    reason: str


@lru_cache(maxsize=1024)
def _monthly_amounts(unit: str, delivery_period: str, product: ProductSpec) -> tuple[tuple[str, float], ...]:
    """Return how much one ``unit`` delivers in each month of the period, in the product's price unit.

    A total for a period longer than a month is spread evenly over its days, as the order does not say more.
    Peak and off-peak power is spread over its hours instead.
    """
    months = months_in(delivery_period)
    terms = quantity_terms(unit, product)
    if terms.frequency != TERM:
        return tuple((month, priced_quantity(1.0, unit, month, product)) for month in months)
    share: list[float]
    if product.load:
        share = [hours_delivered(month, product) for month in months]
    else:
        share = [(until - since).days + 1 for since, until in map(parse_delivery_period, months)]
    return tuple((month, terms.size * part / sum(share)) for month, part in zip(months, share))


def traded_months(details: OrderDetails, product: ProductSpec) -> tuple[tuple[str, float], ...]:
    """Return how much one unit of the order's quantity delivers in each month, in the product's price unit.

    :raises ValueError: If the order cannot be counted: its unit, period or side is not understood.
    """
    if details.side not in ("Buy", "Sell"):
        raise ValueError(f"Side '{details.side}' is neither Buy nor Sell")
    if details.months:
        strip = month_amounts(details.months, details.unit, product)
        return tuple((month, amount / details.quantity) for month, amount in strip.items() if amount)
    return _monthly_amounts(details.unit, details.delivery_period, product)


def current_months(products: Iterable[ProductSpec], now: datetime) -> dict[str, str]:
    """Return the month it is where each product is delivered, by the product's name."""
    return {p.name: _month_of(now.astimezone(ZoneInfo(p.timezone)).date()) for p in products}


def desk_positions(
    orders: Iterable[OrderSnapshot], products: Iterable[ProductSpec], *, now: datetime
) -> tuple[tuple[Position, ...], tuple[UncountedTrade, ...]]:
    """Return the desk's positions, in the order of the product list and then by month, and what is not in them.

    Months that are over where the product is delivered are left out.  The current month counts in full.
    Cancelled trades do not count, and corrected ones count as they now stand.

    :param now: An aware time.
    """
    products = tuple(products)
    this_month = current_months(products, now)
    # By product, month, option type and strike
    bought: dict[tuple[str, str, str, float], float] = defaultdict(float)
    sold: dict[tuple[str, str, str, float], float] = defaultdict(float)
    trades: dict[tuple[str, str, str, float], int] = defaultdict(int)
    uncounted: list[UncountedTrade] = []

    for order in orders:
        fills = [fill for fill in order.fills if not fill.cancelled]
        if not fills:
            continue
        details = order.details
        try:
            product = find_product(details.instrument, products)
            amounts = traded_months(details, product)
        except ValueError as exc:
            uncounted.extend(
                UncountedTrade(trade_id=f"{order.order_id}-{fill.fill_id}", reason=str(exc)) for fill in fills
            )
            continue
        side = bought if details.side == "Buy" else sold
        quantity = sum(fill.quantity for fill in fills)
        for month, amount in amounts:
            if month >= this_month[product.name]:
                key = (product.name, month, details.option_type, details.strike or 0.0)
                side[key] += quantity * amount
                trades[key] += len(fills)

    positions = tuple(
        Position(
            instrument=product.name,
            month=key[1],
            unit=product.price_unit,
            bought=round(bought[key], 6),
            sold=round(sold[key], 6),
            lot=priced_quantity(1.0, "lots", key[1], product) if product.lot_size else 0.0,
            trades=trades[key],
            option_type=key[2],
            strike=key[3] or None,
        )
        for product in products
        for key in sorted(key for key in trades if key[0] == product.name)
    )
    return positions, tuple(uncounted)


def _month_of(day: date) -> str:
    return f"{day.year:04d}-{day.month:02d}"
