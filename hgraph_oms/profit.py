"""
What the desk has made or lost, by product and delivery month (pure).

Each trade is compared with the price now: a buy has made what the price has risen since, a sell what it has
fallen.  It covers the same trades and months as :mod:`hgraph_oms.positions`, so it leaves out trades entered
straight into the ETRM and months that are over.  Nothing is discounted, and there are no fees.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Mapping

from hgraph_oms.model import OrderSnapshot
from hgraph_oms.positions import current_months, traded_months
from hgraph_oms.products import ProductSpec, find_product

__all__ = ("MonthProfit", "NotValued", "desk_profit")


@dataclass(frozen=True, kw_only=True)
class MonthProfit:
    """What the trades in one product for one delivery month have made.

    :param price: The price they are compared with, or ``None`` if the product has none.
    :param is_month_price: Whether that is the month's own price, not the product's one price for any month.
    :param profit: Below zero for a loss, in ``currency``; ``None`` without a price.
    """

    instrument: str
    month: str
    currency: str
    price: float | None
    is_month_price: bool
    profit: float | None


@dataclass(frozen=True, kw_only=True)
class NotValued:
    """A product whose trades are not in the profit at all, and why."""

    instrument: str
    reason: str


def _check_can_be_valued(product: ProductSpec) -> None:
    if product.is_option:
        raise ValueError("Options are not valued: there are no option prices")
    if product.is_index_priced:
        raise ValueError(
            "Trades at an index plus or minus an amount are not valued: there are no prices for the amount"
        )


def desk_profit(
    orders: Iterable[OrderSnapshot],
    products: Iterable[ProductSpec],
    *,
    prices: Mapping[str, float],
    month_prices: Mapping[tuple[str, str], float],
    now: datetime,
) -> tuple[tuple[MonthProfit, ...], tuple[NotValued, ...]]:
    """Return what the desk has made, in the order of the product list and then by month, and what is not in it.

    :param prices: A price for each product, by its own name, for months without one of their own.
    :param month_prices: A price for a product and delivery month, such as ``("Henry Hub Natural Gas", "2027-01")``.
    :param now: An aware time.
    """
    products = tuple(products)
    first_month = current_months(products, now)
    # Net amount, and what was paid for it less what was received, by product and month
    held: dict[tuple[str, str], float] = defaultdict(float)
    paid: dict[tuple[str, str], float] = defaultdict(float)
    not_valued: dict[NotValued, None] = {}  # in the order found

    for order in orders:
        fills = [fill for fill in order.fills if not fill.cancelled]
        if not fills:
            continue
        details = order.details
        name = details.instrument
        try:
            product = find_product(name, products)
            name = product.name
            _check_can_be_valued(product)
            amounts = traded_months(details, product)
        except ValueError as exc:
            not_valued[NotValued(instrument=name, reason=str(exc))] = None
            continue
        own_prices = {month.month: month.price for month in details.months if month.price is not None}
        sign = 1 if details.side == "Buy" else -1
        quantity = sum(fill.quantity for fill in fills)
        cost = sum(fill.quantity * fill.price for fill in fills)
        for month, amount in amounts:
            if month >= first_month[name]:
                held[name, month] += sign * quantity * amount
                at_own_price = month in own_prices
                paid[name, month] += sign * amount * (quantity * own_prices[month] if at_own_price else cost)

    found = []
    for product in products:
        for key in sorted(key for key in held if key[0] == product.name):
            price = month_prices.get(key, prices.get(product.name))
            found.append(
                MonthProfit(
                    instrument=product.name,
                    month=key[1],
                    currency=product.currency,
                    price=price,
                    is_month_price=key in month_prices,
                    profit=None if price is None else round(held[key] * price - paid[key], 2),
                )
            )
    return tuple(found), tuple(not_valued)
