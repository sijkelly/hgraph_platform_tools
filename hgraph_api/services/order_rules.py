"""
Reads orders written in ordinary trader shorthand, with fixed rules and no AI.

    buy 50k HH Feb 27 @ 3.42 from ACME
    [09:15] J. Doe (Globex): we'd sell 60,000 MMBtu TTF Cal 27, 31.00 or better

The rules are deliberately strict.  Every word and number in the message must be accounted for: each is
part of a field, or on a short list of words that cannot change an order's meaning.  Anything else
("WTI *Midland*", "*don't* buy", "*if* it trades 3.40") becomes a doubt.  A message with doubts still
gives the fields that were found, but the caller should have something or someone else read it too.
"""

import re
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Iterable

from hgraph_api.services.order_products import (
    as_kind,
    as_option,
    as_physical,
    find_differential,
    find_months,
    find_option,
    strip_rows,
)
from hgraph_api.services.order_periods import find_ranges
from hgraph_api.services.order_text import (
    CURRENCY,
    MONTH,
    MONTH_CODES,
    MONTHS,
    NUMBER,
    PER_DAY,
    PER_MONTH,
    UNIT,
    YEAR,
    OrderText,
    full_year,
    month_number,
    plain_quantity,
    unit_name,
    word_pattern,
)
from hgraph_oms.power_hours import OFF_PEAK, PEAK
from hgraph_oms.products import DEFAULT_PRODUCTS, ProductSpec, parse_delivery_period, usable_units

__all__ = ("RulesReading", "read_with_rules")

_SURE, _UNSURE = 0.95, 0.6
_LONGEST = 4_000  # characters; an order is short, and the patterns slow down on very long text

# Words that cannot change what an order says.  Never add one that could, such as "not", "or", "if" or "cancel".
_HARMLESS = frozenset("""
    a all am an and are can cheers could crude delivery do for from good hello here hey hi i i'd i'm is it like limit
    looking me morning afternoon my natural need of ok okay on our please pls speak later soon thank thanks thx the
    this to us want wants we we'd we're with work would you your order at hope weekend was the
    counterparty cpty side price px tenor start end
    """.split())
_WANTS = re.compile(r"\b(?:we|i|we'd|i'd|we're|i'm|wants?|looking|like|need)\b", re.IGNORECASE)
_CORRECTION = re.compile(r"\b(?:sorry|correction|i mean|make that|actually)\b", re.IGNORECASE)
_COMPANY_WORD = r"(?:energy|trading|power|gas|oil|commodities|corp(?:oration)?|company|co|inc|llc|llp|ltd|limited|plc|gmbh|ag|sa|bv)"

_STAMP = r"(?:\d{1,2}[/.-]\d{1,2}[/.-]\d{2,4},?\s+)?\d{1,2}:\d{2}(?::\d{2})?(?:\s?[ap]m)?"
_STAMPED_LINE = re.compile(rf"^\s*(?:\[{_STAMP}\]|{_STAMP})\s*(?:-\s*)?(?:(?P<who>[^:\n]{{1,60}}):\s)?", re.IGNORECASE)
_TAGGED_LINE = re.compile(r"^\s*(?:\[(?P<tag>[^\]\d]{1,60})\]|(?P<who>[^:\n]{1,60}):\s)")


@dataclass(kw_only=True)
class RulesReading:
    """What the rules made of a message.

    :param fields: Each field found, with its ``value`` and ``confidence``.
    :param notes: Things a reviewer should know that are not in doubt, such as an assumed unit.
    :param months: What a strip that varies by month has in each: ``month``, ``quantity`` and ``price``, as an
        order takes them.  The order's own quantity is then left out, and its price if each month has one.
    :param beyond_model: Whether the message has a strike or months, which an AI model is not asked for and would lose.
    :param doubts: What the rules could not settle; empty means the whole message was understood.
    """

    fields: dict[str, dict[str, Any]] = field(default_factory=dict)
    months: list[dict[str, str]] = field(default_factory=list)
    beyond_model: bool = False
    notes: list[str] = field(default_factory=list)
    doubts: list[str] = field(default_factory=list)


def _known(symbols: Iterable[str], text: str) -> list[tuple[int, int, str]]:
    """Where known counterparties are named, in order. Short symbols must be in capitals ("BP", not "bp")."""
    found: list[tuple[int, int, str]] = []
    for symbol in sorted(symbols, key=len, reverse=True):
        flags = re.IGNORECASE if len(symbol) > 3 else re.NOFLAG
        for match in re.finditer(word_pattern(symbol), text, flags):
            if not any(start <= match.start() < end for start, end, _ in found):
                found.append((*match.span(), symbol))
    return sorted(found)


def _speakers(text: str, counterparties: Iterable[str]) -> tuple[str, list[str]]:
    """Remove who-said-it headers from each line; return the rest and the speakers."""
    lines, speakers = [], []
    for line in text.splitlines():
        header = _STAMPED_LINE.match(line)
        who = header.group("who") if header else None
        if not header and (tagged := _TAGGED_LINE.match(line)):
            name = tagged.group("tag") or tagged.group("who")
            symbols = _known(counterparties, name)
            # Without a time, only a company, or a person at one, is taken as a speaker
            if symbols and (tagged.group("tag") or name.strip().lower() == symbols[0][2].lower() or "(" in name):
                header, who = tagged, name
        if header:
            line = line[header.end() :]
        if who and who.strip() not in speakers:
            speakers.append(who.strip())
        lines.append(line)
    return "\n".join(lines), speakers


def _find_periods(text: OrderText, today: date, doubts: list[str]) -> list[str]:
    """Take delivery periods out of the text, in the form the platform books on."""
    found: list[tuple[int, str]] = []

    def add(match: re.Match[str], name: str, year: str | None, first_month: int, months: int) -> None:
        if year:
            number = full_year(year, today)
        else:
            number = today.year + (first_month <= today.month)
            if first_month <= today.month < first_month + months:
                doubts.append(f"'{match.group().strip()}' could mean this year or next")
        found.append((match.start(), f"{name} {number}"))

    found += find_ranges(text, today, doubts)
    if spreads := text.take(rf"\b{MONTH.replace('?P<month>', '?:')}\s*/\s*{MONTH}\b(?:[\s'-]*{YEAR})?"):
        doubts.append(f"'{spreads[0].group().strip()}' could be a strip or a spread between two months")
    for match in text.take(r"\b(20\d\d)-(0[1-9]|1[0-2])\b"):
        found.append((match.start(), f"{MONTHS[int(match.group(2)) - 1]} {match.group(1)}"))
    for match in text.take(rf"\b(?:q(?P<a>[1-4])|(?P<b>[1-4])q)(?:[\s'-]*{YEAR})?(?!\w)"):
        quarter = int(match.group("a") or match.group("b"))
        add(match, f"Q{quarter}", match.group("year"), quarter * 3 - 2, 3)
    for match in text.take(rf"\b(?:cal(?:endar)?|cy)[\s'-]*{YEAR}(?!\w)"):
        found.append((match.start(), f"Cal {full_year(match.group('year'), today)}"))
    # "may" is also a verb, so on its own it must follow a word such as "for"
    lone_may = r"(?<!for )(?<!in )(?<!delivery )may(?![\s'-]*(?:20\d\d|'?\d\d)\b)"
    for match in text.take(rf"\b(?!{lone_may}){MONTH}(?:[\s'-]*{YEAR})?(?![\w])"):
        number = month_number(match.group("month"))
        add(match, MONTHS[number - 1], match.group("year"), number, 1)
    return [period for _, period in sorted(found)]


def _find_products(
    text: OrderText, products: tuple[ProductSpec, ...], today: date
) -> tuple[list[tuple[int, str]], list[str]]:
    """Take product names and futures tickers out of the text; tickers also give a delivery month."""
    found, periods = [], []
    for product in products:
        for root in product.tickers:
            for match in text.take(rf"\b{re.escape(root)}([{MONTH_CODES}])(\d\d?)\b"):
                found.append((match.start(), product.name))
                month = MONTHS[MONTH_CODES.index(match.group(1).upper())]
                periods.append(f"{month} {full_year(match.group(2), today)}")
    names = [(name, product.name) for product in products for name in (product.name, *product.aliases)]
    for name, product_name in sorted(names, key=lambda pair: len(pair[0]), reverse=True):
        found += [(match.start(), product_name) for match in text.take(word_pattern(name))]
    return _with_load(text, sorted(found), products), periods


def _with_load(
    text: OrderText, found: list[tuple[int, str]], products: tuple[ProductSpec, ...]
) -> list[tuple[int, str]]:
    """Turn a power product into its peak or off-peak one if the message says so apart from the name.

    The word is left in the text, to be reported as not understood, if there is not exactly one such product.
    """
    before = text.left
    loads = {
        OFF_PEAK if match.group().lower().startswith("off") else PEAK
        for match in text.take(r"(?<![\w-])(?:off[- ]?peak|on[- ]?peak|peak)(?![\w-])")
    }
    named = {name for _, name in found}
    index = {product.commodity_reference for product in products if product.name in named and not product.load}
    wanted = [
        product.name
        for product in products
        if {product.load} == loads and {product.commodity_reference} == index and product.kind == "swap"
    ]
    if len(named) == 1 and len(wanted) == 1:
        return [(start, wanted[0]) for start, _ in found]
    text.left = before
    return found


def _find_prices(text: OrderText, premium: bool = False) -> tuple[list[str], bool]:
    """Take prices out of the text; also say whether it asks for the market price."""
    per_unit = rf"(?:\s*{CURRENCY})?(?:\s*(?:/|per|a)\s*(?:{UNIT})\b)?(?:\s+or\s+better\b)?"
    not_a_quantity = rf"(?![\d,]|\.\d|\s*(?:k|mm|m|{UNIT})\b)"
    amount = rf"(?P<price>{NUMBER})"
    found = []
    words = r"at|limit|px|price|around|about|circa" + (r"|premium(?:\s+of)?" if premium else "")
    # A minus sign counts only straight after a word such as "at", where it cannot be a dash
    signed = rf"(?P<sign>-(?={CURRENCY}?(?:\d|\.\d)))?{CURRENCY}?\s*(?P<sign2>-(?=\d|\.\d))?"
    for pattern in (
        rf"(?:@|\b(?:{words})\b)\s*{signed}{amount}{not_a_quantity}{per_unit}",
        rf"{CURRENCY}\s*{amount}{not_a_quantity}{per_unit}",
        rf"(?<![\w.,:/-]){amount}(?:\s*{CURRENCY}|\s*(?:/|per)\s*(?:{UNIT})\b|\s+or\s+better\b){per_unit}",
        r"(?<![\w.,:/-])(?P<price>\d*\.\d+)(?![\d:/-]|\s*(?:k|mm|m|" + UNIT + r")\b)",
    ):
        for match in text.take(pattern):
            groups = match.groupdict()
            sign = "-" if groups.get("sign") or groups.get("sign2") else ""
            found.append((match.start(), sign + match.group("price")))
    market = text.take(r"(?:@|\bat\b)?\s*\b(?:the\s+)?(?:market|mkt)\b(?:\s+price\b)?")
    return [price for _, price in sorted(found)], bool(market)


def _find_quantities(text: OrderText, doubts: list[str]) -> list[tuple[int, int, str, str]]:
    """Take quantities out of the text, as (start, end, number, unit)."""
    found = []
    for match in text.take(
        rf"(?<![\w.,:/#-])(?P<number>{NUMBER})\s*(?P<scale>k|mm|m|million|thousand)?(?:\s*(?P<unit>{UNIT})\b(?:(?P<day>{PER_DAY})|(?P<each_month>{PER_MONTH}))?|\b)(?![:/\d])"
    ):
        number, scale, unit = match.group("number", "scale", "unit")
        if not (scale or unit or "," in number or re.search(r"\b(?:buy|sell)\s+$", text.left[: match.start()], re.I)):
            text.left = text.left[: match.start()] + match.group() + text.left[match.end() :]  # just a number
            continue
        if scale and scale.lower() == "m":
            doubts.append(f"'{match.group().strip()}' could mean thousands or millions")
            continue
        if re.fullmatch(r"\d{1,3}\.\d{3}", number) and not scale:
            doubts.append(f"'{number}' could be a decimal or thousands")
        name = unit_name(unit, per_day=bool(match.group("day")), per_month=bool(match.group("each_month")))
        found.append((*match.span(), plain_quantity(number, scale), name))
    return found


def read_with_rules(
    text: str,
    context: str | None = None,
    *,
    counterparties: Iterable[str] = (),
    products: Iterable[ProductSpec] = DEFAULT_PRODUCTS,
    today: date | None = None,
) -> RulesReading:
    """Read an order from free text or a pasted chat, without AI.

    :param context: What the screen already knows; used only for a counterparty the text does not name.
    :param counterparties: Known counterparty symbols.
    :param today: The date used to resolve periods given without a year; defaults to today.
    """
    today, products, counterparties = today or date.today(), tuple(products), tuple(counterparties)
    notes: list[str] = []
    doubts: list[str] = []
    values: dict[str, str] = {}

    if len(text) > _LONGEST:
        return RulesReading(doubts=["The message is too long to be read as one order"])

    message, speakers = _speakers(text.replace("’", "'").replace("\x00", " "), counterparties)
    left = OrderText(message)
    corrected = _CORRECTION.search(message)
    if corrected:
        doubts.append("The message corrects itself")
    if "?" in message:
        doubts.append("The message asks a question")
    if len(speakers) > 1:
        doubts.append("More than one person is speaking")

    def choose(name: str, found: list[str]) -> str:
        """Return the value meant: the first, or the last if the author corrected themselves."""
        if len(set(found)) > 1:
            doubts.append(f"More than one {name} is given: {', '.join(dict.fromkeys(found))}")
        return (found[-1] if corrected else found[0]) if found else ""

    # What an order cannot carry, but a reviewer must see
    for match in left.take(
        r"\b(?:good\s+(?:until|till?)|gtc|valid\s+(?:until|till?))\b(?:\s+\d{1,2}(?::\d{2})?(?:\s?[ap]m)?)?"
    ):
        notes.append(f"Not carried on the order: {match.group().strip()}")
    left.take(r"\b(?:ref(?:erence)?|deal|ticket)\.?\s*(?:no\.?|#)?\s*:?\s*[A-Za-z-]*\d[\w-]*")
    found = left.take(
        r"\b(?:portfolio|book):?\s+(?=[\w-]*(?-i:[A-Z0-9]))([A-Za-z0-9][\w-]*)"
    )  # two words for one thing
    if portfolio := choose("portfolio", [match.group(1) for match in found]):
        values["portfolio"] = portfolio

    # Who the order is with, and whether they or the desk are speaking
    named = _known(counterparties, left.left)
    speaking = [symbol for who in speakers for _, _, symbol in _known(counterparties, who)]
    client_speaking = bool(speaking)
    for start, end, symbol in named:
        rest = left.left[end:]
        client_speaking = client_speaking or bool(
            re.match(r"\s+(?:here\b|wants?\b|would\s+like|is\s+looking|are\s+looking|looking\b|needs?\b)", rest, re.I)
        )
        suffix = re.match(rf"(?:\s+{_COMPANY_WORD}\b\.?)*", rest, re.I)
        left.blank(start, end + (suffix.end() if suffix else 0))
    # Not "to Nov27", which ends a period
    company = rf"(?!(?i:{MONTH}|cal|q[1-4])(?![a-z]))[A-Z][\w&-]*"
    others = (
        left.take(re.compile(rf"\b(?:to|from|with|counterparty|cpty)\s+({company}(?:\s+[A-Z][\w&-]*)*)"))
        if not (named or speaking)
        else []
    )
    counterparty = choose("counterparty", speaking or [symbol for *_, symbol in named] or [m.group(1) for m in others])
    if others:
        notes.append(f"{counterparty} is not a known counterparty")
    if not counterparty and context:
        counterparty = choose("counterparty", [symbol for *_, symbol in _known(counterparties, context)])

    if re.search(r"\b(?:us|you)\s+to\s+(?:buy|sell)\b", message, re.I):
        doubts.append("It is not clear who is to buy or sell")
    if not client_speaking and re.search(r"\bbuy\b[^.;\n]*\bto\s*\x00|\bsell\b[^.;\n]*\bfrom\s*\x00", left.left, re.I):
        doubts.append("The side and the direction ('to' or 'from') do not agree")
    if approximate := re.search(r"\b(?:around|about|circa|roughly|approx(?:imately)?)\b", message, re.I):
        doubts.append(f"'{approximate.group()}' means a figure is not exact")
    currencies = {
        {"$": "USD", "€": "EUR", "£": "GBP"}.get(match.group(), match.group().upper())
        for match in re.finditer(CURRENCY, message, re.I)
    }

    named_products, ticker_periods = _find_products(left, products, today)
    rows = find_months(left)
    beyond_model = bool(rows) or bool(
        re.search(r"\b(?:calls|puts|options?|strike|struck|strad+le|strangle)\b", message, re.I)
    )
    option_type, strike = find_option(left, doubts)
    if option_type:
        named_products = as_option(named_products, products, doubts)
    beyond_model = beyond_model or bool(option_type)
    named_products = as_kind(left, named_products, products)
    differential = find_differential(left, products, named_products, doubts)
    named_products = as_physical(left, message, named_products, products, index_priced=differential is not None)
    periods = _find_periods(left, today, doubts) + ticker_periods
    if any(period[0] in "QC" or " to " in period for period in periods):
        left.take(r"\bstrip\b")
    prices, at_market = _find_prices(left, premium=bool(option_type))
    quantities = _find_quantities(left, doubts)

    # The desk's side: a client who buys is one the desk sells to
    sides = [match.group(1).capitalize() for match in left.take(r"\b(buy|sell)\b")]
    left.take(r"\bshow\s+(?:us|me)\s+(?:an\s+offer|a\s+bid)\b")
    side = ""
    if len(set(sides)) > 1:
        doubts.append("Both buying and selling are mentioned")
    elif sides:
        side = sides[0]
        wanting = bool(_WANTS.search(message))
        opening = re.match(r"\W*(?:(?:hi|hey|hello|please|pls|ok|morning)\W+)*(?:buy|sell)\b", message, re.I)
        if client_speaking:
            side = "Sell" if side == "Buy" else "Buy"
        if client_speaking != wanting or not (client_speaking or opening) or (speakers and not speaking):
            doubts.append(f"It is not clear whose side '{sides[0].lower()}' describes")

    if not side and not sides and not quantities and not rows:
        return RulesReading(doubts=["No order was found"])

    instrument = choose("product", [name for _, name in named_products])
    if not instrument and quantities:
        # Something is named where a product belongs: report it as written
        start = quantities[0][1]
        after = re.match(
            r"\s*(?:of\s+)?((?:(?!(?:for|at|to|from|with)\b)[A-Za-z][\w-]*\s*){1,4})", left.left[start:], re.I
        )
        if after:
            instrument = after.group(1).strip()
            left.blank(start + after.start(), start + after.end())
            doubts.append(f"'{instrument}' is not a known product")
    amounts = choose("quantity", [f"{number} {unit}".strip() for _, _, number, unit in quantities]).split(" ", 1)
    quantity, unit = amounts[0], amounts[1] if len(amounts) > 1 else ""
    if quantity and not unit:
        product = next((product for product in products if product.name == instrument), None)
        if product and product.price_unit:
            unit = usable_units(product)[0]
            notes.append(f"No unit was given, so {unit} is assumed")
            if float(quantity) < 1_000 and not product.is_listed:
                doubts.append(f"{quantity} with no unit could mean {quantity} lots")
    traded_in = next((product.currency for product in products if product.name == instrument), "")
    if traded_in and currencies - {traded_in}:
        doubts.append(f"{instrument} is priced in {traded_in}, but the message says {', '.join(sorted(currencies))}")
    period = choose("delivery period", periods)
    if period and parse_delivery_period(period)[1] < today:
        doubts.append(f"{period} has already passed")
    traded = next((product for product in products if product.name == instrument), None)
    months: list[dict[str, str]] = []
    if rows:
        whole = {"quantity": quantity, "unit": unit, "price": "".join(prices[:1]), "delivery_period": period}
        months, whole = strip_rows(rows, whole, traded, today, doubts)
        quantity, unit, period = whole["quantity"], whole["unit"], whole["delivery_period"]
    price = choose("price", prices)
    if differential is not None:
        if prices:
            doubts.append("Both a price and a differential to the index are given")
        price = differential
        if traded and not traded.is_index_priced:
            doubts.append(f"The price is against an index, but {instrument} is not priced that way")
    elif price and traded and traded.is_basis_swap:
        if "." not in price and float(price.replace(",", "")):
            doubts.append(f"A basis of {price} could be in cents")
    elif price and traded and traded.is_index_priced:
        doubts.append(f"{instrument} is priced against an index, so {price} may not be its differential")
    if option_type and price and float(price) >= float(strike):
        doubts.append(f"A premium of {price} is not below the strike, so it could be in cents")
    if traded and traded.is_option and not option_type:
        doubts.append(f"{instrument} is an option, but no call or put with a strike was found")
    if price and at_market:
        doubts.append("Both a price and the market are mentioned")
    priced = price or any(month["price"] for month in months)
    if not priced and not at_market:
        notes.append("No price was given, so this is read as a market order")

    values |= {
        "instrument": instrument,
        "side": side,
        "quantity": quantity,
        "unit": unit,
        "price": price.replace(",", ""),
        "counterparty": counterparty,
        "delivery_period": period,
        "option_type": option_type,
        "strike": strike,
        "order_type": "Limit" if priced else "Market",
    }
    for name in ("instrument", "side", "quantity", "delivery_period"):
        if not values[name] and not (name == "quantity" and months):
            doubts.append(f"No {name.replace('_', ' ')} was found")

    words = re.findall(r"[^\s\x00,;!?()\"]+", left.left)
    unread = [word.strip(".:-") for word in words if word.strip(".:-@") and word.strip(".:-").lower() not in _HARMLESS]
    if unread:
        doubts.append(f"Not understood: {' '.join(unread)}")

    confidence = _UNSURE if doubts else _SURE
    fields = {name: {"value": value, "confidence": confidence} for name, value in values.items() if value}
    return RulesReading(fields=fields, months=months, beyond_model=beyond_model, notes=notes, doubts=doubts)
