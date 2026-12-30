"""
What the rules for reading orders share: the text still to be read, and how numbers, units and dates are written.
"""

import re
from datetime import date
from typing import Callable

__all__ = (
    "MONTHS",
    "MONTH",
    "MONTH_CODES",
    "YEAR",
    "NUMBER",
    "UNITS",
    "UNIT",
    "PER_DAY",
    "PER_MONTH",
    "CURRENCY",
    "OrderText",
    "word_pattern",
    "full_year",
    "month_number",
    "plain_quantity",
    "unit_name",
)

MONTHS = "January February March April May June July August September October November December".split()  # noqa: SIM905
MONTH = r"(?P<month>jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|aug(?:ust)?|sept?(?:ember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
YEAR = r"(?P<year>20\d\d|'?\d\d)(?![\d.,]\d|\d|k\b|mm\b)"
MONTH_CODES = "FGHJKMNQUVXZ"  # futures delivery months, January to December

NUMBER = r"(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?|\.\d+"
UNITS = {
    r"mmbtus?": "MMBtu",
    r"mwhs?|megawatt[ -]hours?": "MWh",
    r"mws?|megawatts?": "MW",
    r"bbls?|barrels?": "bbl",
    r"lots?": "lots",
    r"contracts?": "contracts",
    r"tonnes?": "tonnes",
    r"tons?": "tons",
    r"mt": "mt",
    r"therms?": "therms",
}
UNIT = "|".join(UNITS)
PER_DAY = r"(?:\s*(?:/|per|a)\s*d(?:ay)?\b)"
PER_MONTH = r"(?:\s*(?:/|per|a)\s*(?:month|mth|mo)\b)"
CURRENCY = r"(?:[$€£]|(?:usd|eur|gbp)\b)"


class OrderText:
    """The message, with each part blanked out once it has been understood."""

    def __init__(self, text: str):
        self.left = text

    def take(
        self, pattern: str | re.Pattern[str], keep: Callable[[re.Match[str]], bool] = lambda _: False
    ) -> list[re.Match[str]]:
        """Find every match in what is left, and blank the matches out, except those to ``keep`` in the text."""
        found = list(
            re.finditer(pattern, self.left, re.IGNORECASE) if isinstance(pattern, str) else pattern.finditer(self.left)
        )
        found = [match for match in found if not keep(match)]
        for match in found:
            self.blank(*match.span())
        return found

    def blank(self, start: int, end: int) -> None:
        self.left = self.left[:start] + "\x00" * (end - start) + self.left[end:]


def word_pattern(text: str) -> str:
    return rf"(?<![\w-]){re.escape(text)}(?![\w-])"


def full_year(text: str, today: date) -> int:
    digits = text.lstrip("'")
    if len(digits) == 1:  # futures shorthand: the next year ending in this digit
        return today.year + (int(digits) - today.year) % 10
    return int(digits) if len(digits) == 4 else 2000 + int(digits)


def month_number(name: str) -> int:
    """Return 1 for ``jan`` or ``January``."""
    return next(i for i, month in enumerate(MONTHS, 1) if month[:3].lower() == name[:3].lower())


def plain_quantity(number: str, scale: str | None) -> str:
    """Return ``50000`` for ``50`` and ``k``."""
    factor = {"k": 1_000, "thousand": 1_000, "mm": 1_000_000, "million": 1_000_000}.get((scale or "").lower(), 1)
    return f"{round(float(number.replace(',', '')) * factor, 6):.6f}".rstrip("0").rstrip(".")


def unit_name(unit: str | None, *, per_day: bool = False, per_month: bool = False) -> str:
    """Return the platform's name for a unit as it was written, or an empty string if there was none."""
    name = next((name for pattern, name in UNITS.items() if unit and re.fullmatch(pattern, unit, re.I)), "")
    return name + ("/day" if per_day else "/month" if per_month else "") if name else ""
