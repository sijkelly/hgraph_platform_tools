"""
What an order is worth against a credit limit.

Pure functions.  An order's quantity and price are only an amount of money once
three things are known: how the quantity relates to the price (1,000 MW at a
price per MWh is 1,000 MWh for every hour of the delivery period), which
currency the product is priced in, and, for a market order, what price to
assume.  Anything that cannot be worked out raises ``ValueError`` with a reason
for the trader, so that the credit check refuses the order rather than guess.

:class:`CreditRules` holds the choices a deployment makes.
"""

from dataclasses import dataclass
from datetime import datetime
from functools import lru_cache

from hgraph_oms.model import OrderDetails, OrderSnapshot
from hgraph_oms.trades import DEFAULT_PRODUCTS, ProductSpec, find_product, parse_delivery_period

__all__ = ("CreditRules", "priced_quantity", "assumed_price", "convert", "order_exposure", "order_value")

# Spellings of the units that products are priced in
_UNIT_NAMES = {
    **dict.fromkeys(("mmbtu", "mmbtus", "dth", "dekatherm", "dekatherms"), "MMBtu"),
    **dict.fromkeys(("mwh", "mwhs"), "MWh"),
    **dict.fromkeys(("bbl", "bbls", "barrel", "barrels"), "bbl"),
}
_HOURS_PER_DAY = 24


@dataclass(frozen=True, kw_only=True)
class CreditRules:
    """How orders are valued and what happens when there is no limit to check them against.

    :param override_approvals: The approvals that together let an order go ahead for a counterparty with
        no credit limit, for example ``("compliance", "credit", "senior_management")``.  Empty, the
        default, means there are no overrides: such an order is refused.
    :param limit_extensions: Hold an order the limit has no room for, so that the desk can ask credit to
        raise it.  ``False``, the default, refuses the order.
    :param reference_prices: ``(instrument, price)`` pairs used to value market orders.  A market
        order for an instrument that is not listed is refused.
    :param market_order_buffer: Added to the reference price, as a fraction, because a market order
        can fill at a worse price.
    :param fx_rates: ``("EUR/USD", 1.10)`` pairs: how much of the second currency one unit of the first buys.
    """

    override_approvals: tuple[str, ...] = ()
    limit_extensions: bool = False
    products: tuple[ProductSpec, ...] = DEFAULT_PRODUCTS
    reference_prices: tuple[tuple[str, float], ...] = ()
    market_order_buffer: float = 0.2
    fx_rates: tuple[tuple[str, float], ...] = ()


@lru_cache(maxsize=1024)
def _days(delivery_period: str) -> int:
    """Days in a delivery period. Cached: every open order is valued again on each check."""
    start, end = parse_delivery_period(delivery_period)
    return (end - start).days + 1


def priced_quantity(quantity: float, unit: str, delivery_period: str, product: ProductSpec) -> float:
    """Return the total quantity over the delivery period, in the unit the product is priced in.

    A volume (``MMBtu``, ``MWh``, ``bbl``) is already the total.  ``MW`` is a rate: it is delivered
    every hour of the period, counted round the clock because an order does not say peak or off-peak.
    A volume per day (``MMBtu/day``) is delivered every day of the period.

    :raises ValueError: If the unit does not fit the product or the delivery period is not understood.
    """
    name = unit.lower().replace(" ", "")
    if _UNIT_NAMES.get(name) == product.price_unit:
        return quantity

    volume, _, per = name.partition("/")
    if name == "mw" and product.price_unit == "MWh":
        periods_per_day = _HOURS_PER_DAY
    elif per in ("day", "d") and _UNIT_NAMES.get(volume) == product.price_unit:
        periods_per_day = 1
    else:
        usable = f"{product.price_unit}, {product.price_unit}/day" + (" or MW" if product.price_unit == "MWh" else "")
        problem = f"unit '{unit}' cannot be used" if name else "a unit is needed"
        raise ValueError(f"{problem} for {product.name} (use {usable})")

    return quantity * periods_per_day * _days(delivery_period)


def assumed_price(details: OrderDetails, rules: CreditRules) -> float:
    """Return the limit price, or for a market order the buffered reference price.

    :raises ValueError: If a market order's instrument has no reference price.
    """
    if details.price is not None:
        return details.price
    wanted = details.instrument.strip().lower()
    for instrument, price in rules.reference_prices:
        if instrument.lower() == wanted:
            return price * (1 + rules.market_order_buffer)
    raise ValueError(f"there is no reference price for a market order in {details.instrument}; use a limit price")


def convert(amount: float, currency: str, to_currency: str, rules: CreditRules) -> float:
    """Convert an amount between currencies at the configured rates.

    :raises ValueError: If no rate is configured for the pair, in either direction.
    """
    if currency == to_currency:
        return amount
    rates = dict(rules.fx_rates)
    if rate := rates.get(f"{currency}/{to_currency}"):
        return amount * rate
    if rate := rates.get(f"{to_currency}/{currency}"):
        return amount / rate
    raise ValueError(f"no exchange rate is configured from {currency} to {to_currency}")


def order_exposure(
    order: OrderSnapshot, rules: CreditRules, currency: str, *, reported_to: datetime | None = None
) -> float:
    """Return what the order takes from the counterparty's credit, in ``currency``.

    That is the part still open plus every fill the credit system does not know about yet.
    A closed order keeps counting for its fills until then.

    :param reported_to: The time up to which the credit system's utilisation includes our trades.
        ``None`` means it is not known to include any, so every fill counts.
    :raises ValueError: If the order cannot be valued.
    """
    amount = 0.0
    if order.is_open:
        amount += order.remaining_quantity * assumed_price(order.details, rules)
    for fill in order.fills:
        if reported_to is None or fill.at is None or fill.at > reported_to:
            amount += fill.quantity * fill.price
    if not amount:
        return 0.0

    product = find_product(order.details.instrument, rules.products)
    total = priced_quantity(amount, order.details.unit, order.details.delivery_period, product)
    return convert(total, product.currency, currency, rules)


def order_value(order: OrderSnapshot, rules: CreditRules) -> tuple[float, str]:
    """Return what the order is worth and the currency its product is priced in.

    :raises ValueError: If the order cannot be valued.
    """
    currency = find_product(order.details.instrument, rules.products).currency
    return order_exposure(order, rules, currency), currency
