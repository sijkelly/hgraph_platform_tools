"""
Strips: one swap over several months, with a volume and perhaps a price for each month (pure).

An order for a strip still has a ``quantity`` and a ``price``, so that everything which needs only the size and
the value of an order treats it like any other.  They are the flat equivalents: the quantity that would deliver
the same total if it were the same in every month, and the average price, weighted by volume.  The months
themselves are on the order as :class:`~hgraph_oms.model.StripMonth` and are what is booked.

A fill takes the same share of every month.
"""

import math
from dataclasses import replace
from functools import lru_cache

from hgraph_oms.model import OrderDetails, StripMonth
from hgraph_oms.products import ProductSpec, by_month, priced_quantity

__all__ = ("with_months", "month_amounts", "filled_months")

# Enough for a flat equivalent to deliver the same total to within a rounding error
_DECIMALS = 8


def with_months(details: OrderDetails, months: tuple[StripMonth, ...], product: ProductSpec) -> OrderDetails:
    """Return the order as a strip, with the quantity and price that follow from its months.

    :param details: The order; its quantity is not used, nor is its price if the months have their own.
    :raises ValueError: If the months are not every month of the delivery period, or cannot be traded.
    """
    if product.is_listed:
        raise ValueError(f"{product.described}, so it cannot vary by month")
    parts = by_month(details.delivery_period)
    if any(month != part for month, part in parts):
        raise ValueError(f"'{details.delivery_period}' is not whole months, so it cannot vary by month")
    period = [month for month, _ in parts]
    if len(period) < 2:
        raise ValueError(f"'{details.delivery_period}' is a single month, so it cannot vary by month")
    if [month.month for month in months] != period:
        raise ValueError(f"Give every month of {details.delivery_period} once, in order: {', '.join(period)}")
    if not all(math.isfinite(month.quantity) and month.quantity >= 0 for month in months):
        raise ValueError("The quantity of a month must be zero or more")

    amounts = month_amounts(months, details.unit, product)
    total = sum(amounts.values())
    if not total:
        raise ValueError("At least one month must have a quantity")
    quantity = round(total / priced_quantity(1.0, details.unit, details.delivery_period, product), _DECIMALS)

    prices = [month.price for month in months if month.price is not None]
    if not prices:
        return replace(details, quantity=quantity, months=months)
    if any(month.price is None and month.quantity for month in months):
        raise ValueError("Give every month a price, or none of them")
    if not all(math.isfinite(price) and price > 0 for price in prices):
        # One month below zero would hide what the others take from credit
        raise ValueError("The price of a month must be above zero")
    value = sum(amount * (month.price or 0.0) for amount, month in zip(amounts.values(), months))
    return replace(details, quantity=quantity, price=round(value / total, _DECIMALS), months=months)


@lru_cache(maxsize=1024)
def _amounts(months: tuple[StripMonth, ...], unit: str, product: ProductSpec) -> tuple[tuple[str, float], ...]:
    return tuple((m.month, priced_quantity(m.quantity, unit, m.month, product)) for m in months)


def month_amounts(months: tuple[StripMonth, ...], unit: str, product: ProductSpec) -> dict[str, float]:
    """Return how much is delivered in each month, in the unit the product is priced in.

    :raises ValueError: If the unit does not fit the product.
    """
    return dict(_amounts(months, unit, product))


def filled_months(details: OrderDetails, quantity: float, price: float) -> tuple[StripMonth, ...]:
    """Return what a fill of ``quantity`` at ``price`` trades in each month; nothing if the order is not a strip."""
    share = quantity / details.quantity
    return tuple(
        StripMonth(
            month=month.month,
            quantity=round(month.quantity * share, _DECIMALS),
            price=price if month.price is None else month.price,
        )
        for month in details.months
    )
