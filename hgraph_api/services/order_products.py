"""
Rules for what only some orders say: an option's strike, a strip's months, and a physical deal's price against an index.

They work on what is left of a message, like those in ``order_rules``, and are as strict: a wording that could mean
something else is left in the text, to be reported as not understood.
"""

import re
from dataclasses import dataclass
from datetime import date
from typing import Iterable

from hgraph_api.services.order_text import (
    CURRENCY,
    MONTH,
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
from hgraph_oms.products import TERM, ProductSpec, months_in, quantity_terms

__all__ = (
    "MonthRow",
    "find_option",
    "as_option",
    "as_kind",
    "find_differential",
    "as_physical",
    "find_months",
    "strip_rows",
)

Named = list[tuple[int, str]]  # where a product is named, and which

_AMOUNT = rf"{CURRENCY}?\s*(?P<amount>{NUMBER})(?![\d/]|[.,]\d)"
_STRIKE = r"(?:strike|struck)(?:\s+price)?(?:\s+(?:at|of))?\s*[:=@]?"


# ---------------------------------------------------------------------------
# Options
# ---------------------------------------------------------------------------


def find_option(text: OrderText, doubts: list[str]) -> tuple[str, str]:
    """Take a call or put and its strike out of the text; return both, or two empty strings.

    "Call" and "put" have other meanings, so neither is taken without a strike beside it.
    """
    kind = r"(?P<kind>call|put)s?(?:\s+options?)?"
    found = []
    for pattern in (
        rf"\b{kind}\s*,?\s*(?:with\s+(?:a\s+)?)?{_STRIKE}\s*{_AMOUNT}",
        rf"\b{kind}\s*,?\s*(?:with\s+(?:a\s+)?)?{_AMOUNT}\s*(?:strike|struck)\b",
        # Not straight after "at", where it would be a price: "at 3.50 call me"
        rf"(?<![\w.,:/@-])(?<!@\s)(?<!\bat\s)(?<!\bfor\s){_AMOUNT}[\s-]*(?:(?:strike|struck)\s+)?{kind}\b(?!\s+(?:me|us|you|back)\b)",
        rf"(?<![\w.,:/@-])(?<!@\s){CURRENCY}?(?P<amount>{NUMBER})(?P<kind>[cp])\b(?!\s*/)",
    ):
        for match in text.take(pattern, keep=_after_a_period):
            option_type = {"c": "Call", "p": "Put"}[match.group("kind")[0].lower()]
            found.append((option_type, match.group("amount").replace(",", "")))
    if len(set(found)) > 1:
        doubts.append("More than one option is given: " + ", ".join(f"{strike} {name}" for name, strike in found))
    return found[0] if found else ("", "")


def _after_a_period(match: re.Match[str]) -> bool:
    """Whether a number is the year of the delivery period before it, as in "Mar 27 calls", not a strike."""
    before = match.string[: match.start("amount")]
    whole = "." not in match.group("amount")
    return whole and bool(re.search(rf"\b(?:{MONTH}|Cal(?:endar)?|Q[1-4]|[1-4]Q)[\s'-]*$", before, re.IGNORECASE))


def as_option(named: Named, products: Iterable[ProductSpec], doubts: list[str]) -> Named:
    """Turn the swap or future named into the option on it, if the desk has exactly one."""
    by_name = {product.name: product for product in products}
    names = {name for _, name in named}
    if len(names) != 1 or by_name[next(iter(names))].is_option:
        return named
    on = by_name[next(iter(names))]
    options = [
        product.name
        for product in by_name.values()
        if product.is_option and (product.commodity_reference, product.load) == (on.commodity_reference, on.load)
    ]
    if len(options) == 1:
        return [(start, options[0]) for start, _ in named]
    which = f"could be any of {', '.join(options)}" if options else "is not one the desk trades"
    doubts.append(f"An option on {on.name} {which}")
    return named


def as_kind(text: OrderText, named: Named, products: Iterable[ProductSpec]) -> Named:
    """Take "swap", "basis" and "future" out of the text where they agree with the product named.

    "Future" also turns a swap into the future on the same index, if the desk has exactly one.  A word that does not
    fit is left in the text, to be reported as not understood.
    """
    by_name = {product.name: product for product in products}
    names = {name for _, name in named}
    if len(names) != 1:
        return named
    on = by_name[next(iter(names))]
    if on.is_basis_swap:
        text.take(r"\bbasis(?:\s+swaps?)?\b")
    if on.kind in ("swap", "basis_swap"):
        text.take(r"\bswaps?\b")
    futures = [p.name for p in by_name.values() if p.is_future and p.commodity_reference == on.commodity_reference]
    if (on.is_future or (on.kind == "swap" and len(futures) == 1)) and text.take(r"\bfutures?\b"):
        return named if on.is_future else [(start, futures[0]) for start, _ in named]
    return named


# ---------------------------------------------------------------------------
# Physical deals
# ---------------------------------------------------------------------------


def find_differential(text: OrderText, products: Iterable[ProductSpec], named: Named, doubts: list[str]) -> str | None:
    """Take a price against an index out of the text: ``-0.05`` for "index minus 0.05", ``0`` for "index flat"."""
    amount = rf"{CURRENCY}?\s*(?P<amount>{NUMBER})(?![\d,/]|\.\d|\s*(?:k|mm|m|c|cents?|{UNIT})\b)"
    index = r"(?:the\s+)?index"
    before = r"(?:(?:@|\bat\b)\s*)?"
    patterns = [
        rf"{before}\b{index}\s*(?P<sign>\+|-|plus\b|minus\b)\s*{amount}",
        rf"{before}{amount}\s*(?P<sign>over|above|under|below)\s+{index}\b",
        rf"{before}\b(?:{index}\s+flat|flat\s+(?:to\s+)?{index})\b",
        rf"(?:@|\bat\b)\s*{index}\b(?!\s*[+\d-])",
    ]
    index_priced = {product.name for product in products if product.is_index_priced}
    if named and {name for _, name in named} <= index_priced:  # its name has said "index" already
        patterns += [rf"{before}(?<![\w.])(?P<sign>\+|-|plus\b|minus\b)\s*{amount}", rf"{before}\bflat\b"]
    for pattern in patterns:
        if found := text.take(pattern):
            groups = found[0].groupdict()
            for other in found[1:]:  # leave a second one to be reported
                text.left = text.left[: other.start()] + other.group() + text.left[other.end() :]
            below = (groups.get("sign") or "").lower() in ("-", "minus", "under", "below")
            size = groups.get("amount") or "0"
            if "." not in size and float(size.replace(",", "")) and not re.search(CURRENCY, found[0].group(), re.I):
                doubts.append(f"{size} against the index could be in cents")
            return ("-" if below else "") + (groups.get("amount") or "0").replace(",", "")
    return None


def as_physical(
    text: OrderText, message: str, named: Named, products: Iterable[ProductSpec], *, index_priced: bool
) -> Named:
    """Turn the product named into a physical one if the message says so, by its delivery point if that is given.

    :param message: The whole message, as a delivery point may also be the name of a product already taken out.

    The word is left in the text, to be reported as not understood, unless that leaves exactly one product.
    """
    before = text.left
    if not text.take(r"\bphys(?:ical)?\b"):
        return named
    by_name = {product.name: product for product in products}
    names = {name for _, name in named}
    if len(names) == 1:
        on = by_name[next(iter(names))]
        if on.is_physical:
            return named
        of_its_kind = [
            product
            for product in by_name.values()
            if product.is_physical and product.is_index_priced == index_priced and product.asset == on.asset
        ]
        points = {
            product.delivery_point
            for product in of_its_kind
            if re.search(word_pattern(product.delivery_point), message, re.IGNORECASE)
        }
        wanted = [
            product.name
            for product in of_its_kind
            if (product.delivery_point in points if points else product.commodity_reference == on.commodity_reference)
        ]
        if len(wanted) == 1:
            for point in points:
                text.take(rf"(?:\bat\s+)?{word_pattern(point)}")
            if points:
                text.take(r"\bdelivered(?:\s+at)?\b")
            return [(start, wanted[0]) for start, _ in named]
    text.left = before
    return named


# ---------------------------------------------------------------------------
# Strips that vary by month
# ---------------------------------------------------------------------------


@dataclass(frozen=True, kw_only=True)
class MonthRow:
    """What a message gives for one month.  ``month`` is 1 to 12; what it does not say is empty."""

    month: int
    year: str
    quantity: str
    unit: str
    price: str


def find_months(text: OrderText) -> list[MonthRow]:
    """Take a volume or price for each of several months out of the text, such as "Jan 10k, Feb 15k @ 71".

    Nothing is taken unless at least two months in a row have one and all give the same things.
    """
    month = rf"\b{MONTH}(?:[\s'-]*{YEAR})?\s*[:=]?\s*"
    # A bare number could be a year or a day, so a volume needs a unit, a "k" or a comma
    size = (
        rf"(?P<number>{NUMBER})\s*(?:(?P<scale>k|mm)\b)?\s*"
        rf"(?:(?P<unit>{UNIT})\b(?:(?P<day>{PER_DAY})|(?P<each>{PER_MONTH}))?)?(?![\w.])"
    )
    at = rf"(?:@|\bat\b)\s*{CURRENCY}?\s*(?P<price>{NUMBER})(?![\d/]|\.\d)(?!\s*(?:k|mm|m|{UNIT})\b)"
    decimal = rf"(?:{CURRENCY}\s*)?(?P<bare_price>\d*\.\d+)(?![\d/]|\s*(?:k|mm|m|{UNIT})\b)"
    price = rf"(?:{at}|{decimal})"
    first_size = size.replace("?P<", "?P<first_")
    size_first = rf"(?<![\w.,:/-]){first_size}\s*(?:in\s+|for\s+)?{month}"
    # With a price first: where only the last month has one, it is for the whole strip
    for pattern in (
        rf"{month}{size}\s*{price}",
        rf"{month}{size}",
        rf"{month}{price}",
        rf"{size_first}{price}",
        size_first,
    ):
        matches = [m for m in re.finditer(pattern, text.left, re.IGNORECASE) if _is_size(m)]
        rows = [_row(match) for match in matches]
        gives = {(bool(row.quantity), bool(row.price)) for row in rows}
        in_order = all(b.month == a.month + 1 for a, b in zip(rows, rows[1:]))
        joined = all(
            re.fullmatch(r"[\s,;&|]*(?:and)?\s*", text.left[a.end() : b.start()], re.IGNORECASE)
            for a, b in zip(matches, matches[1:])
        )
        if len(rows) > 1 and len(gives) == 1 and in_order and joined:
            for match in matches:
                text.blank(*match.span())
            return rows
    return []


def _is_size(match: re.Match[str]) -> bool:
    """Whether a match's number is clearly a volume, if it has one."""
    groups = match.groupdict()
    prefix = "first_" if groups.get("first_number") else ""
    number = groups.get(prefix + "number")
    return not number or bool(groups[prefix + "scale"] or groups[prefix + "unit"] or "," in number)


def _row(match: re.Match[str]) -> MonthRow:
    groups = match.groupdict()
    prefix = "first_" if groups.get("first_number") else ""
    number = groups.get(prefix + "number")
    return MonthRow(
        month=month_number(groups["month"]),
        year=groups["year"] or "",
        quantity=plain_quantity(number, groups[prefix + "scale"]) if number else "",
        unit=(
            unit_name(
                groups[prefix + "unit"],
                per_day=bool(groups[prefix + "day"]),
                per_month=bool(groups[prefix + "each"]),
            )
            if number
            else ""
        ),
        price=(groups.get("price") or groups.get("bare_price") or "").replace(",", ""),
    )


def strip_rows(
    rows: list[MonthRow], whole: dict[str, str], product: ProductSpec | None, today: date, doubts: list[str]
) -> tuple[list[dict[str, str]], dict[str, str]]:
    """Return the months of a strip as an order takes them, and what is left to say for the whole order.

    :param whole: The ``quantity``, ``unit``, ``price`` and ``delivery_period`` given apart from the months.
    :param doubts: Added to if the months do not make one order.  They are then not returned.
    """
    period = whole["delivery_period"] or _period(rows, today, doubts)
    if not period:
        return [], whole
    names = months_in(period)
    if [int(name[5:]) for name in names] != [row.month for row in rows]:
        doubts.append(f"The months listed are not all those of {period}")
        return [], whole
    if any(row.year and full_year(row.year, today) != int(names[0][:4]) for row in rows):
        doubts.append(f"A month listed is not in {period}")
        return [], whole

    units = {row.unit for row in rows if row.unit}
    unit = next(iter(units), whole["unit"]) or (product.price_unit if product else "")
    if len(units) > 1 or (units and whole["unit"] and units != {whole["unit"]}):
        doubts.append("The months are not all in the same unit")
        return [], whole
    if rows[0].quantity:
        if whole["quantity"]:
            doubts.append("Quantities are given both by month and for the whole order")
            return [], whole
    elif not whole["quantity"] or not product or not _is_monthly(unit, product):
        # A total could be meant for each month, or to be split between them
        doubts.append("Prices are given by month, but it is not clear how much is for each")
        return [], whole
    if rows[0].price and whole["price"]:
        doubts.append("Prices are given both by month and for the whole order")
        return [], whole
    months = [
        {"month": name, "quantity": row.quantity or whole["quantity"], "price": row.price}
        for name, row in zip(names, rows)
    ]
    return months, {**whole, "quantity": "", "unit": unit, "delivery_period": period}


def _is_monthly(unit: str, product: ProductSpec) -> bool:
    """Whether a quantity in this unit is delivered in every month, as a rate is, not once."""
    try:
        return quantity_terms(unit, product).frequency != TERM
    except ValueError:
        return False


def _period(rows: list[MonthRow], today: date, doubts: list[str]) -> str:
    """Return the quarter or year the months make up, or an empty string and a doubt."""
    first, count = rows[0].month, len(rows)
    years = {full_year(row.year, today) for row in rows if row.year}
    if len(years) > 1 or not (count == 12 or (count == 3 and first % 3 == 1)):
        listed = f"{MONTHS[first - 1]} to {MONTHS[rows[-1].month - 1]}"
        doubts.append(f"{listed} is not one quarter or calendar year, which an order must be for")
        return ""
    if not years and first <= today.month < first + count:
        doubts.append("The months could be of this year or next")
    year = years.pop() if years else today.year + (first <= today.month)
    return f"Cal {year}" if count == 12 else f"Q{(first + 2) // 3} {year}"
