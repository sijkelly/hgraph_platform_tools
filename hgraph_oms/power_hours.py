"""
Which hours of a delivery period power is delivered in: round the clock, peak or off-peak.

Each market has its own peak hours.  PJM's are 07:00 to 23:00 on weekdays that are not NERC holidays; Germany's
are 08:00 to 20:00 on every weekday, holidays included.  Off-peak is every other hour.
"""

import re
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
from zoneinfo import ZoneInfo

__all__ = ("PEAK", "OFF_PEAK", "NERC", "parse_peak_hours", "nerc_holidays", "delivery_hours")

PEAK = "peak"
OFF_PEAK = "off-peak"
NERC = "NERC"

_HOURS = re.compile(r"^(\d\d):00-(\d\d):00$")
_HOUR = timedelta(hours=1)


def parse_peak_hours(text: str) -> tuple[int, int]:
    """Return the hours of the day at which peak starts and ends, from text such as ``07:00-23:00``.

    :raises ValueError: If it is not two whole hours, the first before the second.
    """
    match = _HOURS.match(text)
    start, end = (int(match.group(1)), int(match.group(2))) if match else (0, 0)
    if not 0 <= start < end <= 24:
        raise ValueError(f"peak_hours must be whole hours such as 07:00-23:00, not '{text}'")
    return start, end


@lru_cache(maxsize=128)
def nerc_holidays(year: int) -> frozenset[date]:
    """Return the six days that NERC counts as off-peak.

    One that falls on a Sunday moves to the Monday.  One on a Saturday stays there, so the Friday is still peak.
    """

    def first_weekday(month: int, weekday: int) -> date:
        first = date(year, month, 1)
        return first + timedelta(days=(weekday - first.weekday()) % 7)

    fixed = (date(year, 1, 1), date(year, 7, 4), date(year, 12, 25))
    return frozenset(
        {
            *(day + timedelta(days=1) if day.weekday() == 6 else day for day in fixed),
            first_weekday(6, 0) - timedelta(days=7),  # Memorial Day: the last Monday in May
            first_weekday(9, 0),  # Labor Day
            first_weekday(11, 3) + timedelta(days=21),  # Thanksgiving: the fourth Thursday
        }
    )


def delivery_hours(
    start: date, end: date, zone: str, load: str = "", peak_hours: str = "", holidays: str = ""
) -> float:
    """Return how many hours of delivery there are from the first day to the last, both included.

    A day on which the clocks change has an hour more or less.

    :param load: :data:`PEAK`, :data:`OFF_PEAK`, or empty for round the clock.
    :param holidays: :data:`NERC` if its holidays are off-peak all day; empty if holidays make no difference.
    """
    local = ZoneInfo(zone)

    def at(day: date, hour: int) -> datetime:
        return datetime.combine(day + timedelta(days=hour // 24), time(hour % 24), local).astimezone(timezone.utc)

    every_hour = (at(end, 24) - at(start, 0)) / _HOUR
    if not load:
        return every_hour
    first, last = parse_peak_hours(peak_hours)
    days = (start + timedelta(days=number) for number in range((end - start).days + 1))
    peak = sum(
        (at(day, last) - at(day, first)) / _HOUR
        for day in days
        if day.weekday() < 5 and not (holidays == NERC and day in nerc_holidays(day.year))
    )
    return peak if load == PEAK else every_hour - peak
