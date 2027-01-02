"""
Rules for a delivery period that runs from one month, quarter, year or day to another.

They are as strict as those in ``order_rules``: a year that is not given is worked out, but reported as a doubt.
"""

import re
from datetime import date

from hgraph_api.services.order_text import MONTH, MONTHS, YEAR, OrderText, full_year, month_number
from hgraph_oms.products import parse_delivery_period

__all__ = ("find_ranges",)

_TO = r"\s*(?:-|–|\b(?:to|until|till|through|thru)\b)\s*(?:the\s+)?"
_DAY = r"(?P<day>\d{1,2})(?:st|nd|rd|th)?(?:\s+of)?[\s-]*"
_IN_YEAR = rf"(?:[\s'-]*{YEAR})?"
_ISO = r"20\d\d-\d\d-\d\d"


def _pair(first: str, last: str) -> re.Pattern[str]:
    """Match ``first`` to ``last``, whose groups get ``1`` and ``2`` after their names."""
    ends = [re.sub(r"\?P<(\w+)>", rf"?P<\g<1>{number}>", end) for number, end in ((1, first), (2, last))]
    return re.compile(rf"(?<![\w/.,-]){ends[0]}{_TO}{ends[1]}(?!\w)", re.IGNORECASE)


_CALENDAR = r"(?:cal(?:endar)?|cy)[\s'-]*"
_ISO_DAYS = _pair(rf"(?P<iso>{_ISO})", rf"(?P<iso>{_ISO})")
_YEARS = _pair(rf"{_CALENDAR}{YEAR}", rf"(?:{_CALENDAR})?{YEAR}")
_DAYS = _pair(rf"{_DAY}{MONTH}{_IN_YEAR}", rf"{_DAY}{MONTH}{_IN_YEAR}")
_QUARTERS = _pair(rf"q(?P<quarter>[1-4]){_IN_YEAR}", rf"q(?P<quarter>[1-4]){_IN_YEAR}")
_MONTHS = _pair(rf"{MONTH}{_IN_YEAR}", rf"{MONTH}{_IN_YEAR}")


def _years(match: re.Match[str], first: tuple[int, int], last: tuple[int, int], today: date) -> tuple[int, int]:
    """Return the year of each end, given its month and day. A year given once is that of the last end."""
    given = match.group("year1"), match.group("year2")
    if given[1]:
        end = full_year(given[1], today)
        return full_year(given[0], today) if given[0] else end - (first > last), end
    start = full_year(given[0], today) if given[0] else today.year + (first < (today.month, today.day))
    return start, start + (first > last)


def find_ranges(text: OrderText, today: date, doubts: list[str]) -> list[tuple[int, str]]:
    """Take periods such as "Feb-Nov 27" and "12 Feb 27 to 14 Nov 27" out of the text, as the platform writes them.

    Returns where each was and the period.  One that is not a period, such as 31 June, becomes a doubt.
    """
    found = []

    def add(match: re.Match[str], first: str, last: str) -> None:
        period = f"{first} to {last}"
        try:
            parse_delivery_period(period)
        except ValueError as exc:
            doubts.append(str(exc))
        else:
            found.append((match.start(), period))

    def check_year(match: re.Match[str]) -> None:
        if not match.group("year2"):
            doubts.append(f"'{match.group().strip()}' does not say which year it ends in")

    for match in text.take(_ISO_DAYS):
        add(match, match.group("iso1"), match.group("iso2"))
    for match in text.take(_YEARS):
        add(match, *(f"Cal {full_year(match.group(name), today)}" for name in ("year1", "year2")))
    for match in text.take(_DAYS):
        days = [int(match.group(name)) for name in ("day1", "day2")]
        months = [month_number(match.group(name)) for name in ("month1", "month2")]
        years = _years(match, (months[0], days[0]), (months[1], days[1]), today)
        add(match, *(f"{day} {MONTHS[month - 1][:3]} {year}" for day, month, year in zip(days, months, years)))
        check_year(match)
    for match in text.take(_QUARTERS):
        quarters = [int(match.group(name)) for name in ("quarter1", "quarter2")]
        years = _years(match, (quarters[0] * 3 - 2, 31), (quarters[1] * 3 - 2, 31), today)
        add(match, *(f"Q{quarter} {year}" for quarter, year in zip(quarters, years)))
        check_year(match)
    for match in text.take(_MONTHS):
        months = [month_number(match.group(name)) for name in ("month1", "month2")]
        years = _years(match, (months[0], 31), (months[1], 31), today)
        add(match, *(f"{MONTHS[month - 1][:3]} {year}" for month, year in zip(months, years)))
        check_year(match)
    return found
