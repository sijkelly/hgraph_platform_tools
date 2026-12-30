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

from dataclasses import dataclass, replace
from datetime import datetime

from hgraph_oms.model import FillTerms, MarketRates, OrderDetails, OrderFill, OrderSnapshot
from hgraph_oms.products import DEFAULT_PRODUCTS, ProductSpec, find_product, priced_quantity

__all__ = (
    "CreditRules",
    "uses_credit",
    "with_market_rates",
    "priced_quantity",
    "assumed_price",
    "convert",
    "order_exposure",
    "order_value",
    "reference_price",
)


@dataclass(frozen=True, kw_only=True)
class CreditRules:
    """How orders are valued and what happens when there is no limit to check them against.

    :param override_approvals: The approvals that together let an order go ahead for a counterparty with
        no credit limit, for example ``("compliance", "credit", "senior_management")``.  Empty, the
        default, means there are no overrides: such an order is refused.
    :param clearing_broker_credit: Check futures and listed options against the credit limit of the clearing broker
        named on the order.  ``False``, the default, is for a desk that clears its own and posts margin.
    :param needs_firm_position: The ETRM reports what the whole firm holds in exchange contracts.  Orders for them are
        refused until it has.  ``False``, the default, counts only the trades made on this platform.
    :param needs_firm_limits: The firm sends its position limits, which replace those in the product list.  Until it
        has, orders for exchange contracts are refused.
    :param limit_extensions: Hold an order the limit has no room for, so that the desk can ask credit to
        raise it.  ``False``, the default, refuses the order.
    :param reference_prices: ``(instrument, price)`` pairs used to value market orders.  A market
        order for an instrument that is not listed is refused.
    :param market_order_buffer: Added to the reference price, as a fraction, because a market order
        can fill at a worse price.
    :param fx_rates: ``("EUR/USD", 1.10)`` pairs: how much of the second currency one unit of the first buys.
    """

    override_approvals: tuple[str, ...] = ()
    clearing_broker_credit: bool = False
    needs_firm_position: bool = False
    needs_firm_limits: bool = False
    limit_extensions: bool = False
    products: tuple[ProductSpec, ...] = DEFAULT_PRODUCTS
    reference_prices: tuple[tuple[str, float], ...] = ()
    market_order_buffer: float = 0.2
    fx_rates: tuple[tuple[str, float], ...] = ()


def with_market_rates(rules: CreditRules, rates: MarketRates | None) -> CreditRules:
    """Return the rules with rates set while running put ahead of the ones they came with.

    A price for a product that is no longer in the list is left out: it cannot be used, and must not get in
    the way of the others.
    """
    if rates is None:
        return rules
    known = {name.lower() for product in rules.products for name in (product.name, *product.aliases)}
    prices = tuple((name, price) for name, price in rates.reference_prices if name.strip().lower() in known)
    # A pair works in both directions, so a newer USD/EUR replaces an older EUR/USD too
    newer = {frozenset(pair.split("/")) for pair, _rate in rates.fx_rates}
    older = tuple((pair, rate) for pair, rate in rules.fx_rates if frozenset(pair.split("/")) not in newer)
    return replace(rules, reference_prices=prices + rules.reference_prices, fx_rates=older + rates.fx_rates)


def uses_credit(details: OrderDetails, rules: CreditRules) -> bool:
    """Whether an order is checked against its counterparty's credit limit, and takes from it."""
    if rules.clearing_broker_credit:
        return True
    try:
        return not find_product(details.instrument, rules.products).is_listed
    except ValueError:
        return True  # cannot be told, so the credit check refuses it


def reference_price(instrument: str, rules: CreditRules) -> float | None:
    """Return the reference price in use for an instrument, or ``None`` if there is none."""
    product = find_product(instrument, rules.products)
    for name, price in rules.reference_prices:
        if find_product(name, rules.products) is product:
            return price
    return None


def _buffered_reference(instrument: str, rules: CreditRules) -> float | None:
    price = reference_price(instrument, rules)
    return None if price is None else price * (1 + rules.market_order_buffer)


def _price_at_risk(price: float, instrument: str, rules: CreditRules) -> float:
    """Return what one unit traded at ``price`` counts for.

    A price of zero or less must not make an order free, or let it offset others.  It counts for its
    size, or for the buffered reference price if there is one and it is bigger.
    """
    if price > 0:
        return price
    return max(abs(price), _buffered_reference(instrument, rules) or 0.0)


def _index_priced_at_risk(differential: float | None, instrument: str, rules: CreditRules) -> float:
    """Return what one unit bought or sold at the index plus ``differential`` counts for.

    :raises ValueError: If the instrument has no reference price: the index is most of what will be owed.
    """
    index = _buffered_reference(instrument, rules)
    if index is None:
        raise ValueError(f"an order priced against an index needs a reference price for {instrument}")
    value = max(index + (differential or 0.0), abs(index), abs(differential or 0.0))
    if not value:
        raise ValueError(f"the reference price for {instrument} is zero, so the order cannot be valued")
    return value


def _option_at_risk(strike: float, premium: float | None) -> float:
    """Return what one unit of an option counts for: its strike, as a swap at that price would.

    The premium alone would hide what the other side may owe once the market has moved.
    """
    return max(strike, premium or 0.0)


def assumed_price(details: OrderDetails, rules: CreditRules) -> float:
    """Return the price per unit an order is valued at, which is always above zero.

    That is the limit price, or for a market order the buffered reference price.  See
    :func:`_price_at_risk` for a limit price of zero or less.

    :raises ValueError: If the instrument is not known, or has no reference price and the order needs one
        because it is a market order or at a price of zero.
    """
    if details.strike is not None:
        return _option_at_risk(details.strike, details.price)
    if find_product(details.instrument, rules.products).is_index_priced:
        return _index_priced_at_risk(details.price, details.instrument, rules)
    if details.price is not None:
        value = _price_at_risk(details.price, details.instrument, rules)
        if not value:
            raise ValueError(f"an order at a price of zero needs a reference price for {details.instrument}")
        return value
    reference = _buffered_reference(details.instrument, rules)
    if reference is not None:
        return reference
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


def _unreported(fill: OrderFill, details: OrderDetails, rules: CreditRules, reported_to: datetime | None) -> float:
    """Return what a fill takes from credit beyond what the credit system knows of it.

    If the credit system had the fill before it was corrected, only an increase counts.  After a decrease
    or a cancellation nothing is given back until the credit system's next report includes it.
    """

    def value(terms: OrderFill | FillTerms) -> float:
        if find_product(details.instrument, rules.products).is_index_priced:
            return terms.quantity * _index_priced_at_risk(terms.price, details.instrument, rules)
        if details.strike is not None:
            return terms.quantity * _option_at_risk(details.strike, terms.price)
        return terms.quantity * _price_at_risk(terms.price, details.instrument, rules)

    if reported_to is None or fill.at is None or fill.at > reported_to:
        return 0.0 if fill.cancelled else value(fill)
    if fill.changed_at is None or fill.changed_at <= reported_to:
        return 0.0  # without valuing it, as its product may since have left the list
    now = 0.0 if fill.cancelled else value(fill)
    known = [terms for terms in fill.earlier if terms.at is not None and terms.at <= reported_to]
    return max(now - value(known[-1]), 0.0) if known else now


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
    amount, counts = 0.0, order.is_open
    if order.is_open:
        amount += order.remaining_quantity * assumed_price(order.details, rules)
    for fill in order.fills:
        unreported = _unreported(fill, order.details, rules, reported_to)
        if unreported:
            amount += unreported
            counts = True
    if not counts:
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
