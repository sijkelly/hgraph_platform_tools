"""
The products the desk trades, and what an order's quantity means for each.

A product turns the instrument name on an order into something that can be valued and booked: the
index it settles against, its currency and price unit, and how big a lot is.  It is a swap, a basis swap, an exchange
future, an option or a physical delivery.  Each deployment gives
its own list in a JSON file (``PRODUCTS_FILE``); :data:`DEMO_PRODUCTS` is demo data.
"""

import calendar
import json
import math
import os
import re
from dataclasses import asdict, dataclass, fields, replace
from datetime import date, datetime, timedelta
from functools import lru_cache
from typing import Any, Iterable
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from hgraph_oms.power_hours import NERC, OFF_PEAK, PEAK, delivery_hours, parse_peak_hours
from hgraph_trade.hgraph_trade_mapping.instrument_mappings import map_pricing_instrument

__all__ = (
    "ProductSpec",
    "PHYSICAL_ASSETS",
    "SPOT_MONTH",
    "SINGLE_MONTH",
    "ALL_MONTHS",
    "DEFAULT_PRODUCTS",
    "DEMO_PRODUCTS",
    "find_product",
    "limited_with",
    "parse_delivery_period",
    "months_in",
    "by_month",
    "QuantityTerms",
    "usable_units",
    "check_contract",
    "check_option",
    "check_still_trading",
    "check_whole_lots",
    "quantity_terms",
    "hours_delivered",
    "priced_quantity",
    "load_products",
    "product_row",
    "products_from_settings",
)


# What a swap settles against in each month
AVERAGE = "average"
LAST_DAY = "last-day"
PENULTIMATE_DAY = "penultimate-day"
_PRICINGS = (AVERAGE, LAST_DAY, PENULTIMATE_DAY)

# What a position limit is for: a contract month near its end, any other one, and all of them together
SPOT_MONTH = "spot_month"
SINGLE_MONTH = "single_month"
ALL_MONTHS = "all_months"
_POSITION_LIMITS = (SPOT_MONTH, SINGLE_MONTH, ALL_MONTHS)


@dataclass(frozen=True, kw_only=True)
class ProductSpec:
    """Reference data that turns an order's instrument name into a bookable product.

    :param pricing_instrument: Key into the booking pipeline's instrument mappings (e.g. ``outright``).
        ``future`` makes it an exchange future, traded in whole lots of one contract month, and ``option`` an
        option: one listed on an exchange if it has a ``contract_code``, over the counter if not.
        ``physical`` is delivered at a fixed price, and ``physical_index`` at the index plus the order's price.
        ``basis_swap`` swaps one index for another: the buyer receives ``commodity_reference`` and pays
        ``basis_reference`` plus the order's price.
    :param commodity_reference: The price index a swap settles against, or what a future is on.
    :param basis_reference: The index that a basis swap's price is a differential to.
    :param price_unit: The unit the price is quoted per: ``MMBtu``, ``MWh`` or ``bbl``.
    :param aliases: Other names traders use for exactly this product.  An order can use one in place of the name.
    :param tickers: Futures roots for it, so that ``NG`` lets ``NGG27`` be read as February 2027.
    :param timezone: Where the commodity is delivered, as an IANA name.  A month in which the clocks change
        there has an hour more or less of delivery.
    :param exchange: The exchange a future is listed on, or whose settlement prices a swap, if any.  It goes with each trade, because
        exchanges end their business day at different times.
    :param lot_size: How much one lot is, in ``lot_unit``.  Without it, orders in lots are refused.
    :param lot_unit: The unit of ``lot_size``.  A lot is normally per month of delivery (``MMBtu/month``) or a
        rate (``MW``), so that 10 lots of a quarter are three times 10 lots of a month.
    :param contract_code: The exchange's own code for a future (``NG``) or a listed option.  Nothing else has one.
    :param load: ``peak`` or ``off-peak`` for power delivered only in those hours.  Empty: round the clock.
    :param peak_hours: When peak is on a weekday, in ``timezone``: ``07:00-23:00``.
    :param peak_holidays: ``NERC`` if peak leaves out the NERC holidays.  Empty: holidays make no difference.
    :param pricing: What a swap settles against in each month: :data:`AVERAGE` of the month's daily prices, or, for
        a bullet, the price on the futures contract's :data:`LAST_DAY` or :data:`PENULTIMATE_DAY` of trading.
        Empty: it is not stated.  A price index traded both ways is two products.
    :param exercise_style: ``European`` or ``American``, for an option.
    :param delivery_point: Where a physical product is delivered.  Each place is a product of its own.
    :param last_trading_days: ``("2027-02", "2027-01-27")`` for each contract month of an exchange's contract: the
        last day it trades, as the exchange publishes it.  Nothing is worked out for a month that is not given.
    :param position_limits: ``("all_months", 12000.0)`` for each limit on the desk's position in an exchange's
        contract, in its lots.  Contracts on the same exchange and ``commodity_reference``, such as a mini or an
        option, count towards it by size.
    :param spot_month_from: ``("2027-02", "2027-01-22")`` for each contract month: the day its ``spot_month`` limit
        starts.  For a month that is not given the limit always applies.
    :param delivery_terms: The terms it is delivered on, such as ``Firm`` or ``FOB``, if the desk states them.
    """

    name: str
    pricing_instrument: str
    commodity_reference: str
    currency: str
    basis_reference: str = ""
    price_unit: str = ""
    asset: str = ""
    aliases: tuple[str, ...] = ()
    tickers: tuple[str, ...] = ()
    timezone: str = "UTC"
    lot_size: float = 0.0
    lot_unit: str = ""
    exchange: str = ""
    contract_code: str = ""
    load: str = ""
    peak_hours: str = ""
    peak_holidays: str = ""
    pricing: str = ""
    exercise_style: str = ""
    delivery_point: str = ""
    delivery_terms: str = ""
    last_trading_days: tuple[tuple[str, str], ...] = ()
    position_limits: tuple[tuple[str, float], ...] = ()
    spot_month_from: tuple[tuple[str, str], ...] = ()

    @property
    def is_future(self) -> bool:
        return self.kind == "future"

    @property
    def is_option(self) -> bool:
        return self.kind == "option"

    @property
    def is_physical(self) -> bool:
        return self.kind == "physical"

    @property
    def is_index_priced(self) -> bool:
        """Whether an order's price is a differential to the index, which can be zero or less, not a price."""
        return self.is_basis_swap or map_pricing_instrument(self.pricing_instrument) == ("physical", "indexPhysical")

    @property
    def is_basis_swap(self) -> bool:
        return self.pricing_instrument == "basis_swap"

    @property
    def priced_against(self) -> str:
        """The index that an order's price is a differential to; empty if it is a price."""
        return (self.basis_reference or self.commodity_reference) if self.is_index_priced else ""

    @property
    def is_listed(self) -> bool:
        """Whether it is an exchange's own contract, traded in whole lots of one contract month."""
        return self.is_future or bool(self.is_option and self.contract_code)

    @property
    def kind(self) -> str:
        """``swap``, ``basis_swap``, ``future``, ``option`` or ``physical``."""
        return "basis_swap" if self.is_basis_swap else map_pricing_instrument(self.pricing_instrument)[0]

    @property
    def described(self) -> str:
        """The product in an error message: ``Henry Hub Future is a future``."""
        kind = {
            "basis_swap": "a basis swap",
            "future": "a future",
            "option": "an exchange option" if self.is_listed else "an option",
            "physical": "a physical product",
        }
        return f"{self.name} is {kind.get(self.kind, 'a swap')}"


# Demo reference data: a swap in each commodity
DEFAULT_PRODUCTS: tuple[ProductSpec, ...] = (
    ProductSpec(
        name="Henry Hub Natural Gas",
        pricing_instrument="outright",
        commodity_reference="NATURAL GAS-HENRY HUB-NYMEX",
        currency="USD",
        price_unit="MMBtu",
        asset="NaturalGas",
        aliases=("Henry Hub", "Henry Hub gas", "HH", "HH gas"),
        tickers=("NG", "HH"),
        exchange="NYMEX",
        lot_size=10_000.0,
        lot_unit="MMBtu/month",
    ),
    ProductSpec(
        name="WTI Crude Oil",
        pricing_instrument="outright",
        commodity_reference="OIL-WTI-NYMEX",
        currency="USD",
        price_unit="bbl",
        asset="Oil",
        aliases=("WTI", "WTI crude"),
        tickers=("CL", "WTI"),
        exchange="NYMEX",
        lot_size=1_000.0,
        lot_unit="bbl/month",
    ),
    ProductSpec(
        name="TTF Natural Gas",
        pricing_instrument="outright",
        commodity_reference="NATURAL GAS-TTF-ICE ENDEX",
        currency="EUR",
        price_unit="MWh",
        asset="NaturalGas",
        aliases=("TTF", "TTF gas"),
        tickers=("TTF", "TFM"),
        exchange="ICE Endex",
        lot_size=1.0,
        lot_unit="MW",
        timezone="Europe/Amsterdam",
    ),
    ProductSpec(
        name="PJM Western Hub Power",
        pricing_instrument="outright",
        commodity_reference="ELECTRICITY-PJM-WESTERN HUB-REAL TIME",
        currency="USD",
        price_unit="MWh",
        asset="Electricity",
        aliases=("PJM Western Hub", "PJM West", "PJM West power", "PJM-W"),
        timezone="America/New_York",
    ),
)

# What is traded until a deployment gives its own list: the swaps above and one of each other kind
DEMO_PRODUCTS: tuple[ProductSpec, ...] = (
    *DEFAULT_PRODUCTS,
    ProductSpec(
        name="Waha Basis",
        pricing_instrument="basis_swap",
        commodity_reference="NATURAL GAS-WAHA-INSIDE FERC",
        basis_reference="NATURAL GAS-HENRY HUB-NYMEX",
        currency="USD",
        price_unit="MMBtu",
        asset="NaturalGas",
        aliases=("Waha basis swap",),  # not "Waha", whose price could be outright
        timezone="America/Chicago",
        lot_size=10_000.0,
        lot_unit="MMBtu/month",
    ),
    ProductSpec(
        name="Henry Hub Future",
        pricing_instrument="future",
        commodity_reference="NATURAL GAS-HENRY HUB-NYMEX",
        currency="USD",
        price_unit="MMBtu",
        asset="NaturalGas",
        exchange="NYMEX",
        contract_code="NG",
        lot_size=10_000.0,
        lot_unit="MMBtu/month",
        position_limits=((SINGLE_MONTH, 1_000.0), (ALL_MONTHS, 2_000.0)),  # made up, for the demo
    ),
    ProductSpec(
        name="Henry Hub Option",
        pricing_instrument="option",
        commodity_reference="NATURAL GAS-HENRY HUB-NYMEX",
        currency="USD",
        price_unit="MMBtu",
        asset="NaturalGas",
        exchange="NYMEX",
        contract_code="LN",
        lot_size=10_000.0,
        lot_unit="MMBtu/month",
        exercise_style="European",
    ),
    ProductSpec(
        name="Henry Hub Physical",
        pricing_instrument="physical",
        commodity_reference="NATURAL GAS-HENRY HUB-GAS DAILY",
        currency="USD",
        price_unit="MMBtu",
        asset="NaturalGas",
        delivery_point="Henry Hub",
        delivery_terms="Firm",
    ),
)


def find_product(instrument: str, products: Iterable[ProductSpec] = DEFAULT_PRODUCTS) -> ProductSpec:
    """Return the product with this name or alias, ignoring case.

    :raises ValueError: If it is not in the product reference data.
    """
    wanted = instrument.strip().lower()
    for product in products:
        if wanted == product.name.lower() or wanted in (alias.lower() for alias in product.aliases):
            return product
    raise ValueError(f"Instrument '{instrument}' is not in the product reference data")


# ---------------------------------------------------------------------------
# Delivery periods
# ---------------------------------------------------------------------------

_MONTHS = {name.lower(): i for i, name in enumerate(calendar.month_name) if name}
_MONTHS.update({name.lower(): i for i, name in enumerate(calendar.month_abbr) if name})

_YEAR_DIGITS = r"(?:'?([2-9]\d)|(\d{4}))"  # "27" is 2027; "Feb 12" would more likely be a day
_MONTH_YEAR = re.compile(rf"^([A-Za-z]+)[\s-]*{_YEAR_DIGITS}$")
_ISO_MONTH = re.compile(r"^(\d{4})-(\d{2})$")
_QUARTER = re.compile(rf"^Q([1-4])[\s-]*{_YEAR_DIGITS}$", re.IGNORECASE)
_YEAR = re.compile(rf"^(?:Cal(?:endar)?[\s-]*{_YEAR_DIGITS}|(\d{{4}}))$", re.IGNORECASE)
_ISO_DAY = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_DAY_MONTH_YEAR = re.compile(
    rf"^(\d{{1,2}})(?:st|nd|rd|th)?(?:\s+of)?[\s-]*([A-Za-z]+)[\s-]*{_YEAR_DIGITS}$", re.IGNORECASE
)
_FROM_TO = re.compile(r"^(.+?)\s+(?:to|-|–)\s+(.+)$", re.IGNORECASE)
_LONGEST_PERIOD = 30  # years; longer is a mistyped year


def _year(*digits: str | None) -> int:
    given = next(text for text in digits if text)
    return int(given) if len(given) == 4 else 2000 + int(given)


def _month_range(year: int, first_month: int, last_month: int) -> tuple[date, date]:
    return date(year, first_month, 1), date(year, last_month, calendar.monthrange(year, last_month)[1])


def _single_period(text: str) -> tuple[date, date] | None:
    """Return the days of one month, quarter, calendar year or day, or ``None`` if it is none of them."""
    if (match := _MONTH_YEAR.match(text)) and (month := _MONTHS.get(match[1].lower())):
        return _month_range(_year(match[2], match[3]), month, month)
    if match := _ISO_MONTH.match(text):
        month = int(match[2])
        return _month_range(int(match[1]), month, month) if 1 <= month <= 12 else None
    if match := _QUARTER.match(text):
        last_month = int(match[1]) * 3
        return _month_range(_year(match[2], match[3]), last_month - 2, last_month)
    if match := _YEAR.match(text):
        return _month_range(_year(*match.groups()), 1, 12)
    try:
        if match := _ISO_DAY.match(text):
            day = date(int(match[1]), int(match[2]), int(match[3]))
            return day, day
        if (match := _DAY_MONTH_YEAR.match(text)) and (month := _MONTHS.get(match[2].lower())):
            day = date(_year(match[3], match[4]), month, int(match[1]))
            return day, day
    except ValueError:
        pass  # no such day
    return None


def parse_delivery_period(text: str) -> tuple[date, date]:
    """Return the first and last day of a delivery period, which is the tenor of an order.

    Understands a month (``January 2027``, ``Jan27``, ``2027-01``), a quarter (``Q3 2026``), a calendar year
    (``Cal 2027``, ``Cal 27``, ``2027``), a day (``12 Feb 2027``, ``2027-02-12``), and from any of these to
    another: a strip (``Feb 2027 to Nov 2027``) or any dates (``12 Feb 2027 to 14 Nov 2027``).

    :raises ValueError: If the period is empty or not in one of those forms.
    """
    period = text.strip()
    if not period:
        raise ValueError("Delivery period is required to book a trade")
    if single := _single_period(period):
        return single
    if match := _FROM_TO.match(period):
        first, last = _single_period(match[1].strip()), _single_period(match[2].strip())
        if first and last:
            if last[1] < first[0]:
                raise ValueError(f"Delivery period '{text}' ends before it starts")
            if last[1].year - first[0].year > _LONGEST_PERIOD:
                raise ValueError(f"Delivery period '{text}' is longer than {_LONGEST_PERIOD} years")
            return first[0], last[1]
    raise ValueError(
        f"Delivery period '{text}' is not understood "
        "(use e.g. 'January 2027', 'Q3 2026', 'Cal 2027', 'Feb 2027 to Nov 2027' or '12 Feb 2027 to 14 Nov 2027')"
    )


def by_month(delivery_period: str) -> tuple[tuple[str, str], ...]:
    """Return each month of a delivery period, as ``2027-01``, with the part of the period that is in it.

    The part is a delivery period too: ``2027-01`` again for a whole month, or ``2027-01-15 to 2027-01-31``.

    :raises ValueError: If the period is not understood.
    """
    start, end = parse_delivery_period(delivery_period)
    parts = []
    while start <= end:
        _, month_end = _month_range(start.year, start.month, start.month)
        last, month = min(month_end, end), f"{start:%Y-%m}"
        whole = start.day == 1 and last == month_end
        parts.append((month, month if whole else f"{start.isoformat()} to {last.isoformat()}"))
        start = last + timedelta(days=1)
    return tuple(parts)


def months_in(delivery_period: str) -> tuple[str, ...]:
    """Return the months of a delivery period, as ``2027-01``, with any that are only partly in it.

    :raises ValueError: If the period is not understood.
    """
    return tuple(month for month, _ in by_month(delivery_period))


# ---------------------------------------------------------------------------
# Quantities
# ---------------------------------------------------------------------------

# Other spellings of the units that products are priced in
_UNIT_NAMES = {
    **dict.fromkeys(("mmbtu", "mmbtus", "dth", "dekatherm", "dekatherms"), "mmbtu"),
    **dict.fromkeys(("mwh", "mwhs"), "mwh"),
    **dict.fromkeys(("bbl", "bbls", "barrel", "barrels"), "bbl"),
    **dict.fromkeys(("therm", "therms", "th"), "therm"),
    **dict.fromkeys(("tonne", "tonnes", "mt"), "tonne"),  # a "ton" may be a short ton, so it is not listed
    **dict.fromkeys(("gal", "gals", "gallon", "gallons"), "gal"),
}
_LOTS = frozenset({"lot", "lots", "contract", "contracts"})

# How often a quantity is delivered
TERM = "Term"  # once: it is the whole amount
PER_MONTH = "PerMonth"
PER_DAY = "PerCalendarDay"
PER_HOUR = "PerHour"
_FREQUENCIES = {"day": PER_DAY, "d": PER_DAY, "month": PER_MONTH, "mo": PER_MONTH}


@dataclass(frozen=True, kw_only=True)
class QuantityTerms:
    """What one of an order's units means.

    ``MMBtu/day`` is 1 ``MMBtu`` ``PerCalendarDay``; a ``lot`` might be 10,000 ``MMBtu`` ``PerMonth``.
    """

    unit: str
    frequency: str
    size: float = 1.0


def _unit_name(unit: str) -> str:
    name = unit.lower().replace(" ", "")
    return _UNIT_NAMES.get(name, name)


def usable_units(product: ProductSpec) -> tuple[str, ...]:
    """Return the units an order for this product can be in."""
    if product.is_listed:
        return ("lots",)
    unit = product.price_unit
    return (
        *((unit, *(() if product.load else (f"{unit}/day",)), f"{unit}/month") if unit else ()),
        *(("MW",) if _unit_name(unit) == "mwh" else ()),
        *(("lots",) if product.lot_size else ()),
    )


def quantity_terms(unit: str, product: ProductSpec) -> QuantityTerms:
    """Return what a unit means for a product.

    The unit the product is priced in (``MMBtu``, ``MWh``, ``bbl``) is the total.  With ``/day`` or
    ``/month`` it is delivered every day or month of the period.  ``MW`` is a rate: it is delivered every
    hour, or every hour of the product's load if it is peak or off-peak; those have no ``/day``, as their days
    differ.  Lots are whatever the product says one lot is.

    :raises ValueError: If the unit does not fit the product.
    """
    name = _unit_name(unit)
    if name in _LOTS and product.lot_size:
        lot = quantity_terms(product.lot_unit, replace(product, lot_size=0.0))
        return replace(lot, size=product.lot_size)
    priced_in = _unit_name(product.price_unit)
    if name and name == priced_in:
        return QuantityTerms(unit=product.price_unit, frequency=TERM)
    if name == "mw" and priced_in == "mwh":
        return QuantityTerms(unit="MW", frequency=PER_HOUR)
    volume, _, per = name.partition("/")
    if (
        per in _FREQUENCIES
        and not (product.load and _FREQUENCIES[per] == PER_DAY)
        and volume
        and _unit_name(volume) == priced_in
    ):
        return QuantityTerms(unit=product.price_unit, frequency=_FREQUENCIES[per])

    *others, last = usable_units(product) or ("no unit: the product has no price unit",)
    usable = f"{', '.join(others)} or {last}" if others else last
    problem = f"unit '{unit}' cannot be used" if name else "a unit is needed"
    raise ValueError(f"{problem} for {product.name} (use {usable})")


def check_whole_lots(quantity: float, product: ProductSpec) -> None:
    """:raises ValueError: If this is part of a lot of an exchange's contract.  Other products can be any size."""
    if product.is_listed and quantity != int(quantity):
        raise ValueError(f"{product.name} trades in whole lots, not {quantity:g}")


def check_contract(quantity: float, unit: str, delivery_period: str, product: ProductSpec) -> None:
    """Check that an order for a future or listed option names something the exchange lists: whole lots of one contract month.

    :raises ValueError: If it does not.  Any other product passes.
    """
    if not product.is_listed:
        return
    if _unit_name(unit) not in _LOTS:
        raise ValueError(f"{product.described}, so its quantity must be in lots, not '{unit}'")
    check_whole_lots(quantity, product)
    if not delivery_period.strip():
        raise ValueError(f"{product.described}, so it needs a contract month")
    parts = by_month(delivery_period)
    if len(parts) != 1 or parts[0][0] != parts[0][1]:
        raise ValueError(f"{product.described}, so it is for one contract month, not '{delivery_period}'")


def check_still_trading(delivery_period: str, product: ProductSpec, now: datetime) -> None:
    """Check that a new order is not for an exchange's contract that has stopped trading.

    It can trade up to the end of its last trading day where the commodity is delivered.  If the product list does
    not give that day, only a contract month that is over is refused.  Trades made in time can still be recorded.

    :param now: An aware time.
    :raises ValueError: If it has.  Any other product passes, as does a period that is not understood.
    """
    if not product.is_listed:
        return
    try:
        start, end = parse_delivery_period(delivery_period)
    except ValueError:
        return  # check_contract says what is wrong with it
    today = now.astimezone(ZoneInfo(product.timezone)).date()
    last_day = dict(product.last_trading_days).get(f"{start:%Y-%m}")
    if last_day and date.fromisoformat(last_day) < today:
        raise ValueError(f"{product.name} for {delivery_period} stopped trading on {last_day}")
    if not last_day and end < today:
        raise ValueError(f"{product.name} for {delivery_period} has expired: that month is over")


def _days_by_month(name: str, value: Any) -> tuple[tuple[str, str], ...]:
    if not isinstance(value, dict):
        raise ValueError(f'{name} must be an object such as {{"2027-02": "2027-01-27"}}')
    for month, day in value.items():
        try:
            month_start = datetime.strptime(month, "%Y-%m").date()
            last_day = datetime.strptime(day, "%Y-%m-%d").date()
        except (TypeError, ValueError):
            raise ValueError(f"{name}: '{month}': '{day}' must be a month and a day") from None
        if (f"{month_start:%Y-%m}", last_day.isoformat()) != (month, day):
            raise ValueError(f"{name}: '{month}': '{day}' must be written like \"2027-02\": \"2027-01-27\"")
        if abs((last_day - month_start).days) > _FURTHEST_LAST_DAY:
            raise ValueError(f"{name}: {day} is too far from {month} to be right")
    return tuple(sorted(value.items()))


def _position_limits(value: Any) -> tuple[tuple[str, float], ...]:
    if not isinstance(value, dict) or set(value) - set(_POSITION_LIMITS):
        raise ValueError(f"position_limits must be an object with any of {', '.join(_POSITION_LIMITS)}")
    for name, lots in value.items():
        if isinstance(lots, bool) or not isinstance(lots, (int, float)) or not 0 < lots < math.inf:
            raise ValueError(f"position_limits: {name} must be a number of lots above zero")
    return tuple((name, float(value[name])) for name in _POSITION_LIMITS if name in value)


def limited_with(product: ProductSpec, products: Iterable[ProductSpec]) -> ProductSpec | None:
    """Return the contract whose position limits an exchange's contract counts towards, which may be itself."""
    if not product.is_listed:
        return None
    contract = (product.exchange.lower(), product.commodity_reference)
    for other in products:
        if other.position_limits and (other.exchange.lower(), other.commodity_reference) == contract:
            return other
    return None


def check_option(option_type: str, product: ProductSpec) -> None:
    """:raises ValueError: If an option is not said to be a call or a put, or anything else is."""
    if product.is_option and not option_type:
        raise ValueError(f"{product.described}, so it must be a Call or a Put with a strike")
    if option_type and not product.is_option:
        raise ValueError(f"{product.described}, so it cannot be a {option_type}")


@lru_cache(maxsize=1024)
def _deliveries(delivery_period: str, frequency: str, zone: str, *load: str) -> float:
    """How many times a quantity is delivered. Cached: every open order is valued again on each credit check.

    Part of a month counts for its share of that month's days.
    """
    start, end = parse_delivery_period(delivery_period)
    if frequency == PER_MONTH:
        count = 0.0
        for month, part in by_month(delivery_period):
            (first, last), (month_first, month_last) = parse_delivery_period(part), parse_delivery_period(month)
            count += ((last - first).days + 1) / ((month_last - month_first).days + 1)
        return count
    if frequency == PER_DAY:
        return (end - start).days + 1
    return delivery_hours(start, end, zone, *load)


def hours_delivered(delivery_period: str, product: ProductSpec) -> float:
    """Return how many hours of the period the product is delivered in.

    :raises ValueError: If the delivery period is not understood.
    """
    return _deliveries(
        delivery_period, PER_HOUR, product.timezone, product.load, product.peak_hours, product.peak_holidays
    )


def priced_quantity(quantity: float, unit: str, delivery_period: str, product: ProductSpec) -> float:
    """Return the total quantity over the delivery period, in the unit the product is priced in.

    :raises ValueError: If the unit does not fit the product or the delivery period is not understood.
    """
    terms = quantity_terms(unit, product)
    if terms.frequency == TERM:
        return quantity * terms.size
    if terms.frequency == PER_HOUR:
        return quantity * terms.size * hours_delivered(delivery_period, product)
    return quantity * terms.size * _deliveries(delivery_period, terms.frequency, product.timezone)


# ---------------------------------------------------------------------------
# A deployment's own list
# ---------------------------------------------------------------------------

_REQUIRED = ("name", "commodity_reference", "currency", "price_unit")
# The assets that can be delivered, which decides how a physical trade is written
PHYSICAL_ASSETS = {
    "NaturalGas": "gasPhysical",
    "Oil": "oilPhysical",
    "Electricity": "electricityPhysical",
    "Coal": "coalPhysical",
}
_NOT_SWAPS = ("future", "option", "physical", "physical_index", "basis_swap")
_EXERCISE_STYLES = ("European", "American")
_LISTED_REQUIRED = ("exchange", "contract_code", "lot_size", "lot_unit")
_LISTS = ("aliases", "tickers")
_FURTHEST_LAST_DAY = 180  # days from the start of the contract month; further is a mistyped year


def load_products(path: str) -> tuple[ProductSpec, ...]:
    """Read a product list from a JSON file: a list of objects with the fields of :class:`ProductSpec`.

    ``name``, ``commodity_reference``, ``currency`` and ``price_unit`` are required.

    :raises ValueError: If the list cannot be read, or anything in it is missing, unknown or ambiguous.
        A mistake here would misprice or misroute trades, so nothing is guessed.
    """
    try:
        with open(path, encoding="utf-8") as file:
            rows = json.load(file)
    except (OSError, ValueError) as exc:
        raise ValueError(f"The product list {path} cannot be read: {exc}") from exc
    if not isinstance(rows, list) or not rows:
        raise ValueError(f"The product list {path} must be a list with at least one product")

    products: list[ProductSpec] = []
    taken: dict[str, str] = {}
    for number, row in enumerate(rows, 1):
        label = f"Product {number} in {path}"
        if isinstance(row, dict) and row.get("name"):
            label += f" ({row['name']})"
        try:
            product = _product(row)
            if product.position_limits and (limited := limited_with(product, products)):
                raise ValueError(f"{limited.name} already has the position_limits for this contract")
            for kind, names in (("name", (product.name, *product.aliases)), ("ticker", product.tickers)):
                for name in {name.lower() for name in names}:
                    if other := taken.get(f"{kind} {name}"):
                        raise ValueError(f"the {kind} '{name}' is already used by {other}")
                    taken[f"{kind} {name}"] = product.name
        except ValueError as exc:
            raise ValueError(f"{label}: {exc}") from None
        products.append(product)
    return tuple(products)


def product_row(product: ProductSpec) -> dict[str, Any]:
    """Return a product as :func:`load_products` reads it."""
    pairs = ("last_trading_days", "position_limits", "spot_month_from")
    return asdict(product) | {name: dict(getattr(product, name)) for name in pairs}


def _product(row: Any) -> ProductSpec:
    if not isinstance(row, dict):
        raise ValueError("must be an object")
    known = {field.name for field in fields(ProductSpec)}
    if unknown := sorted(set(row) - known):
        raise ValueError(f"unknown field {', '.join(unknown)}")
    values: dict[str, Any] = {"pricing_instrument": "outright"}
    for name, value in row.items():
        if name == "lot_size":
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value < math.inf:
                raise ValueError("lot_size must be a number, zero or more")
            values[name] = float(value)
        elif name in _LISTS:
            if not isinstance(value, list) or not all(isinstance(item, str) and item.strip() for item in value):
                raise ValueError(f"{name} must be a list of names")
            values[name] = tuple(item.strip() for item in value)
        elif name in ("last_trading_days", "spot_month_from"):
            values[name] = _days_by_month(name, value)
        elif name == "position_limits":
            values[name] = _position_limits(value)
        elif not isinstance(value, str):
            raise ValueError(f"{name} must be text")
        else:
            values[name] = value.strip()
    if missing := [name for name in _REQUIRED if not values.get(name)]:
        raise ValueError(f"{', '.join(missing)} must be given")

    product = ProductSpec(**values)
    if product.pricing_instrument not in _NOT_SWAPS and map_pricing_instrument(product.pricing_instrument) != (
        "swap",
        "fixedFloat",
    ):
        raise ValueError(
            "pricing_instrument must be 'future', 'option', 'physical', 'physical_index', 'basis_swap' or a fixed-for-floating swap, such as 'outright'"
        )
    if product.is_basis_swap and product.basis_reference in ("", product.commodity_reference):
        raise ValueError(
            "a basis swap also needs a basis_reference: another index, which its price is a differential to"
        )
    if product.basis_reference and not product.is_basis_swap:
        raise ValueError("basis_reference is only for a basis_swap")
    if product.is_listed:
        if missing := [name for name in _LISTED_REQUIRED if not getattr(product, name)]:
            raise ValueError(f"a {'listed option' if product.is_option else 'future'} also needs {', '.join(missing)}")
    elif product.contract_code:
        raise ValueError("contract_code is only for a future or a listed option")
    if product.last_trading_days and not product.is_listed:
        raise ValueError("last_trading_days is only for a future or a listed option")
    if product.position_limits and not product.is_listed:
        raise ValueError("position_limits is only for a future or a listed option")
    if product.spot_month_from and SPOT_MONTH not in dict(product.position_limits):
        raise ValueError(f"spot_month_from needs a {SPOT_MONTH} limit in position_limits")
    if product.is_option and product.exercise_style not in _EXERCISE_STYLES:
        raise ValueError(f"an option also needs an exercise_style: {' or '.join(_EXERCISE_STYLES)}")
    if product.exercise_style and not product.is_option:
        raise ValueError("exercise_style is only for an option")
    if product.is_physical:
        if not product.delivery_point:
            raise ValueError("a physical product also needs a delivery_point")
        if product.asset not in PHYSICAL_ASSETS:
            raise ValueError(f"a physical product also needs an asset: {', '.join(PHYSICAL_ASSETS)}")
        if product.pricing and not product.is_index_priced:
            raise ValueError("pricing is not for a physical product at a fixed price")
    elif product.delivery_point or product.delivery_terms:
        raise ValueError("delivery_point and delivery_terms are only for a physical product")
    if not re.fullmatch(r"[A-Z]{3}", product.currency):
        raise ValueError(f"currency must be a code such as USD, not '{product.currency}'")
    try:
        ZoneInfo(product.timezone)
    except (ZoneInfoNotFoundError, ValueError, OSError):
        raise ValueError(f"timezone '{product.timezone}' is not known; use a name such as Europe/London") from None
    if product.load:
        if product.load not in (PEAK, OFF_PEAK):
            raise ValueError(f"load must be '{PEAK}' or '{OFF_PEAK}', or left out for round the clock")
        if _unit_name(product.price_unit) != "mwh":
            raise ValueError("load is only for a product priced in MWh")
        parse_peak_hours(product.peak_hours)
        if product.peak_holidays not in ("", NERC):
            raise ValueError(f"peak_holidays must be '{NERC}', or left out if holidays make no difference")
    elif product.peak_hours or product.peak_holidays:
        raise ValueError("peak_hours and peak_holidays need a load")
    if product.pricing and product.is_listed:
        raise ValueError("pricing is not for an exchange's contract")
    if product.pricing and product.pricing not in _PRICINGS:
        raise ValueError(f"pricing must be {', '.join(_PRICINGS)}, or left out")
    if bool(product.lot_size) != bool(product.lot_unit):
        raise ValueError("lot_size and lot_unit must be given together")
    if product.lot_size:
        quantity_terms(product.lot_unit, replace(product, lot_size=0.0))
    return product


def products_from_settings() -> tuple[ProductSpec, ...]:
    """Return the deployment's product list: the one in ``PRODUCTS_FILE``, or the demo list if that is not set.

    :raises ValueError: If the file is not a valid list.
    """
    path = os.getenv("PRODUCTS_FILE", "").strip()
    return load_products(path) if path else DEMO_PRODUCTS
