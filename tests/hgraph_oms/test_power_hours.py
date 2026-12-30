"""Tests for peak and off-peak power: its hours, value, position, booking and OpenLink request."""

import json
from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from hgraph_oms.endur import endur_gaps, endur_request, load_endur_mapping, parse_endur_mapping
from hgraph_oms.model import OrderFill, OrderSnapshot, OrderStatus
from hgraph_oms.positions import desk_positions
from hgraph_oms.power_hours import delivery_hours, nerc_holidays, parse_peak_hours
from hgraph_oms.products import DEFAULT_PRODUCTS, find_product, hours_delivered, priced_quantity, usable_units
from hgraph_oms.trades import ticket_to_trade_data
from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model
from tests.hgraph_oms.test_trades import DETAILS, TICKET

EXAMPLE = Path(__file__).parents[2] / "docs" / "endur-mapping.example.json"
BASE = find_product("PJM West")
PEAK = replace(
    BASE,
    name="PJM Western Hub Peak Power",
    aliases=("PJM West Peak",),
    load="peak",
    peak_hours="07:00-23:00",
    peak_holidays="NERC",
)
OFF_PEAK = replace(PEAK, name="PJM Western Hub Off-Peak Power", aliases=("PJM West Off-Peak",), load="off-peak")
PRODUCTS = (*DEFAULT_PRODUCTS, PEAK, OFF_PEAK)
GERMAN_PEAK = replace(PEAK, timezone="Europe/Berlin", peak_hours="08:00-20:00", peak_holidays="")


def _message(instrument: str) -> dict:
    ticket = replace(TICKET, instrument=instrument, quantity=50.0, unit="MW", price=60.0)
    (message,) = map_trade_to_model(
        ticket_to_trade_data(ticket, internal_party="OURCO", products=PRODUCTS), fail_fast=True
    )
    return message


@pytest.mark.parametrize(
    "year,expected",
    [
        # As PJM's 2027 calendar has them, with 4 July (a Sunday) on the Monday and Christmas left on its Saturday
        (2027, [(1, 1), (5, 31), (7, 5), (9, 6), (11, 25), (12, 25)]),
        (2026, [(1, 1), (5, 25), (7, 4), (9, 7), (11, 26), (12, 25)]),
        (2028, [(1, 1), (5, 29), (7, 4), (9, 4), (11, 23), (12, 25)]),
    ],
)
def test_nerc_holidays(year, expected):
    assert sorted(nerc_holidays(year)) == [date(year, month, day) for month, day in expected]


@pytest.mark.parametrize(
    "product,period,hours",
    [
        (PEAK, "January 2027", 20 * 16),  # 21 weekdays less New Year's Day
        (PEAK, "July 2027", 21 * 16),  # 22 weekdays less Monday the 5th
        (PEAK, "December 2027", 23 * 16),  # Christmas is a Saturday, so no weekday is lost
        (PEAK, "March 2027", 23 * 16),  # the clocks change on a Sunday
        (OFF_PEAK, "February 2027", 352),  # CME's own example of a 28-day month
        (OFF_PEAK, "March 2027", 743 - 23 * 16),
        (GERMAN_PEAK, "January 2027", 21 * 12),  # New Year's Day counts
        (BASE, "January 2027", 744),
    ],
)
def test_hours_of_a_month(product, period, hours):
    assert hours_delivered(period, product) == hours
    assert priced_quantity(50.0, "MW", period, product) == 50 * hours


@pytest.mark.parametrize("period", ["January 2027", "November 2027", "Q1 2027", "Cal 2028"])
def test_peak_and_off_peak_make_up_every_hour(period):
    assert hours_delivered(period, PEAK) + hours_delivered(period, OFF_PEAK) == hours_delivered(period, BASE)


def test_a_weekday_whose_clocks_change_during_peak_is_an_hour_short():
    day = date(2024, 10, 24)
    assert delivery_hours(day, day, "Africa/Cairo", "peak", "08:00-20:00") == 12
    day = date(2024, 4, 26)  # a Friday: Cairo's clocks go forward at midnight
    assert delivery_hours(day, day, "Africa/Cairo", "off-peak", "08:00-20:00") == 11


@pytest.mark.parametrize("text", ["", "7-23", "07:30-23:00", "23:00-07:00", "08:00-25:00", "08:00-08:00"])
def test_peak_hours_that_make_no_sense_are_refused(text):
    with pytest.raises(ValueError, match="whole hours such as"):
        parse_peak_hours(text)
    assert parse_peak_hours("00:00-24:00") == (0, 24)


def test_a_missing_openlink_name_is_listed_before_a_trade_finds_it():
    mapping = json.loads(EXAMPLE.read_text())
    del mapping["products"][f"{BASE.commodity_reference}/off-peak"]
    gaps = endur_gaps(parse_endur_mapping(mapping), counterparties=(), portfolios=(), products=PRODUCTS, traders=())
    assert gaps == {"products": (f"{BASE.commodity_reference}/off-peak",)}


def test_a_quantity_a_day_is_not_offered_or_accepted():
    assert usable_units(PEAK) == ("MWh", "MWh/month", "MW")
    with pytest.raises(ValueError, match="unit 'MWh/day' cannot be used"):
        priced_quantity(1.0, "MWh/day", "January 2027", PEAK)


@pytest.mark.parametrize(
    "instrument,load,hours", [("PJM West Peak", "Peak", 320), ("PJM West Off-Peak", "OffPeak", 424)]
)
def test_the_trade_and_openlink_say_which_hours(instrument, load, hours):
    message = _message(instrument)
    swap = message["tradeEconomics"]["commoditySwap"]
    periods = {
        "loadType": load,
        "peakHours": "07:00-23:00",
        "peakHolidays": "NERC",
        "timeZone": "America/New_York",
    }
    assert swap["settlementPeriods"] == periods
    assert swap["fixedLeg"]["totalNotionalQuantity"] == 50 * hours

    request = endur_request(message, load_endur_mapping(str(EXAMPLE)))
    assert request["settlementPeriods"] == periods
    assert request["template"] == f"OMS POWER {'PEAK' if load == 'Peak' else 'OFF-PEAK'} SWAP"
    assert (request["quantity"], request["quantityFrequency"], request["totalQuantity"]) == (50, "PerHour", 50 * hours)


def test_round_the_clock_power_is_sent_as_before():
    message = _message("PJM West")
    assert "settlementPeriods" not in message["tradeEconomics"]["commoditySwap"]
    assert "settlementPeriods" not in endur_request(message, load_endur_mapping(str(EXAMPLE)))


def test_peak_is_never_booked_on_the_round_the_clock_template():
    mapping = json.loads(EXAMPLE.read_text())
    mapping["products"] = {k: v for k, v in mapping["products"].items() if "/" not in k}
    with pytest.raises(ValueError, match="no product 'ELECTRICITY-PJM-WESTERN HUB-REAL TIME/peak'"):
        endur_request(_message("PJM West Peak"), parse_endur_mapping(mapping))


def test_a_total_is_spread_over_the_hours_it_is_delivered_in():
    details = replace(DETAILS, instrument=PEAK.name, quantity=1008.0, unit="MWh", delivery_period="Q1 2027")
    fills = (OrderFill(quantity=1008.0, price=60.0, fill_id="F1"),)
    order = OrderSnapshot(order_id="O1", details=details, status=OrderStatus.FILLED, fills=fills)
    positions, _ = desk_positions([order], PRODUCTS, now=datetime(2026, 12, 30, tzinfo=timezone.utc))
    assert [p.instrument for p in positions] == [PEAK.name] * 3
    assert [p.net for p in positions] == [320, 320, 368]  # 20, 20 and 23 peak days
