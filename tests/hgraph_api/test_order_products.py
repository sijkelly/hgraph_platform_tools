"""Tests for reading typed orders for options, strips that vary by month and physical deals, without AI."""

from dataclasses import replace
from datetime import date

import pytest

from hgraph_api.services.nlp_order_parser import read_order
from hgraph_api.services.order_rules import read_with_rules
from tests.hgraph_oms.test_options import LISTED, OTC
from tests.hgraph_oms.test_physical import FIXED, INDEX, OIL
from tests.hgraph_oms.test_power_hours import PRODUCTS as SWAPS

_NG_OPTION = replace(LISTED, tickers=("LN",))
_PRODUCTS = (*SWAPS, _NG_OPTION, OTC, FIXED, INDEX, OIL)
_GAS, _WTI, _POWER = "Henry Hub Natural Gas", "WTI Crude Oil", "PJM Western Hub Power"


def _read(text, products=_PRODUCTS):
    return read_with_rules(text, counterparties=("ACME", "GLOBEX"), products=products, today=date(2026, 12, 29))


def _values(reading, *names):
    return tuple(reading.fields.get(name, {}).get("value", "") for name in names)


@pytest.mark.parametrize(
    "text,expected",
    [
        (
            "buy 10 lots LNG27 4.00 calls @ 0.12",
            ("Buy", "10", _NG_OPTION.name, "Call", "4.00", "0.12", "February 2027"),
        ),
        ("buy 10 LNG27 4.00c @ .12", ("Buy", "10", _NG_OPTION.name, "Call", "4.00", ".12", "February 2027")),
        ("sell 5 lots HH Mar 27 $3 put at $0.08", ("Sell", "5", _NG_OPTION.name, "Put", "3", "0.08", "March 2027")),
        (
            "sell 5 lots HH Mar 27 put strike 3, premium 0.08",
            ("Sell", "5", _NG_OPTION.name, "Put", "3", "0.08", "March 2027"),
        ),
        (
            "sell 5 lots HH Mar 27 put with a 3.25 strike @ 0.08",
            ("Sell", "5", _NG_OPTION.name, "Put", "3.25", "0.08", "March 2027"),
        ),
        ("buy 10 calls struck at 4 HH Mar 27 @ 0.1", ("Buy", "10", _NG_OPTION.name, "Call", "4", "0.1", "March 2027")),
        (
            "buy 30,000 bbl WTI Q1 27 75 strike calls @ 2.10",
            ("Buy", "30000", OTC.name, "Call", "75", "2.10", "Q1 2027"),
        ),
        (
            "ACME wants to buy 10 lots LNG27 4.00 calls at market",
            ("Sell", "10", _NG_OPTION.name, "Call", "4.00", "", "February 2027"),
        ),
    ],
)
def test_options_are_read_without_doubt(text, expected):
    reading = _read(text)
    names = ("side", "quantity", "instrument", "option_type", "strike", "price", "delivery_period")
    assert (_values(reading, *names), reading.doubts) == (expected, [])


@pytest.mark.parametrize(
    "text",
    [
        "buy 10 lots LNG27 @ 0.12",  # no strike
        "buy 10 lots LNG27 calls @ 0.12",
        "buy 10 lots LNG27 3.50/4.00 call spread @ 0.12",
        "buy 10 lots LNG27 4.00 calls and 3.00 puts @ 0.12",
        "buy 10 lots LNG27 4.00 straddle @ 0.12",
        "buy 10 calls HH Mar 27 @ 0.12",
        "buy 10 lots LNG27 4.00 calls @ 12",  # dollars or cents?
        "buy 10 lots HH Mar 27 calls @ 0.12",  # 27 is the year
        "buy 10 lots HH Mar 2027 calls @ 0.12",
        "buy 30,000 bbl WTI Q1 27 puts @ 2.10",
        "buy 50k HH Feb 27 at 3.42 call me",
        "buy 50k HH Feb 27 3.42 call me",
        "buy 50k TTF Feb 27 30 calls @ 1.20",  # no such option
    ],
)
def test_unclear_options_are_doubted(text):
    assert _read(text).doubts


def test_an_option_that_could_be_one_of_two_is_doubted():
    american = replace(_NG_OPTION, name="Henry Hub American Option", contract_code="ON", tickers=("ON",))
    reading = _read("buy 10 lots HH Mar 27 4.00 calls @ 0.12", (*_PRODUCTS, american))
    assert any("could be any of Henry Hub Option, Henry Hub American Option" in doubt for doubt in reading.doubts)


_Q1 = ("2027-01", "2027-02", "2027-03")


@pytest.mark.parametrize(
    "text,volumes,prices,whole",
    [
        (
            "buy WTI Q1 27: Jan 10k, Feb 15k, Mar 25k bbl @ 70",
            ("10000", "15000", "25000"),
            ("",) * 3,
            ("", "bbl", "70"),
        ),
        (
            "buy WTI Jan 27 10,000 bbl, Feb 15,000 bbl and Mar 25,000 bbl at 70",
            ("10000", "15000", "25000"),
            ("",) * 3,
            ("", "bbl", "70"),
        ),
        ("sell WTI Q1 27 10k Jan, 15k Feb, 25k Mar @ 70", ("10000", "15000", "25000"), ("",) * 3, ("", "bbl", "70")),
        (
            "buy WTI\nJan 27  10,000 bbl  72.00\nFeb 27  15,000 bbl  71.00\nMar 27  25,000 bbl  70.50",
            ("10000", "15000", "25000"),
            ("72.00", "71.00", "70.50"),
            ("", "bbl", ""),
        ),
        (
            "buy WTI Jan 27 10k @ 72, Feb 27 15k @ 71, Mar 27 25k @ 70",
            ("10000", "15000", "25000"),
            ("72", "71", "70"),
            ("", "bbl", ""),
        ),
        (
            "buy 10k bbl/month WTI Q1 27, Jan @ 72, Feb @ 71, Mar @ 70",
            ("10000",) * 3,
            ("72", "71", "70"),
            ("", "bbl/month", ""),
        ),
        (
            "buy 50 MW PJM West Q1 27 Jan 60.50 Feb 58.25 Mar 45.00",
            ("50",) * 3,
            ("60.50", "58.25", "45.00"),
            ("", "MW", ""),
        ),
        ("buy PJM West Q1 27 Jan 50 MW, Feb 40 MW, Mar 30 MW @ 52", ("50", "40", "30"), ("",) * 3, ("", "MW", "52")),
    ],
)
def test_strips_are_read_month_by_month(text, volumes, prices, whole):
    reading = _read(text)
    assert reading.doubts == []
    assert reading.months == [
        {"month": month, "quantity": volume, "price": price} for month, volume, price in zip(_Q1, volumes, prices)
    ]
    assert _values(reading, "quantity", "unit", "price") == whole
    assert _values(reading, "delivery_period", "order_type") == ("Q1 2027", "Limit")


def test_a_calendar_year_is_read_month_by_month():
    names = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
    reading = _read("buy WTI Cal 27 @ 70\n" + "\n".join(f"{name} {i}k bbl" for i, name in enumerate(names, 1)))
    assert (reading.doubts, len(reading.months), reading.months[11]["quantity"]) == ([], 12, "12000")


@pytest.mark.parametrize(
    "text",
    [
        "buy WTI Q1 27: Jan 10k, Feb 15k bbl @ 70",  # a month is missing
        "buy WTI Jan 27 10k, Feb 27 15k @ 70",
        "buy WTI Feb 27 10k, Mar 15k, Apr 25k @ 70",  # not a quarter
        "buy WTI Q2 27: Jan 10k, Feb 15k, Mar 25k bbl @ 70",
        "buy WTI Q1 27: Jan 28 10k, Feb 28 15k, Mar 28 25k bbl @ 70",
        "buy 50k WTI Q1 27: Jan 10k, Feb 15k, Mar 25k bbl @ 70",
        "buy 30k bbl WTI Q1 27, Jan @ 72, Feb @ 71, Mar @ 70",  # 30k each, or in all?
        "buy WTI Q1 27: Jan 10k bbl, Feb 15 lots, Mar 25k bbl @ 70",
        "buy WTI Q1 27: Jan 10k @ 72, Feb 15k @ 71, Mar 25k @ 70, @ 71",
        "buy WTI Q1 27: Jan 10k, Feb 15k @ 71, Mar 25k @ 70",
        "buy WTI Q1 27: Jan 10, Feb 15, Mar 25 @ 70",  # days, years or thousands?
        "buy 50k HH Jan 27, Feb 27, Mar 27 @ 3.42",
    ],
)
def test_months_that_do_not_make_one_order_are_doubted(text):
    reading = _read(text)
    assert reading.doubts and reading.months == []


@pytest.mark.parametrize(
    "text,instrument,price",
    [
        ("buy 10k mmbtu/day Henry Hub Physical Feb 27 @ 3.42", FIXED.name, "3.42"),
        ("buy 10k mmbtu/day HH physical Feb 27 @ 3.42", FIXED.name, "3.42"),
        ("buy 10k bbl phys WTI at Cushing Feb 27 @ 70", OIL.name, "70"),
        ("sell 10k mmbtu a day HH physical at Henry Hub Feb 27 at index plus 0.05", INDEX.name, "0.05"),
        ("sell 10k mmbtu/day physical HH, Henry Hub, Feb 27 @ index - $0.05", INDEX.name, "-0.05"),
        ("sell 10k mmbtu/day HH phys delivered at Henry Hub Feb 27 0.02 under index", INDEX.name, "-0.02"),
        ("sell 10k mmbtu/day Henry Hub Physical Index Feb 27 flat", INDEX.name, "0"),
        ("sell 10k mmbtu/day Henry Hub Physical Index Feb 27 -0.03", INDEX.name, "-0.03"),
        ("sell 10k mmbtu/day Henry Hub Physical Index Feb 27 at index", INDEX.name, "0"),
        ("sell 10k mmbtu/day Henry Hub Physical Index Feb 27 index flat", INDEX.name, "0"),
    ],
)
def test_physical_deals_are_read_without_doubt(text, instrument, price):
    reading = _read(text)
    assert (_values(reading, "instrument", "price", "unit"), reading.doubts) == (
        (instrument, price, "bbl" if instrument == OIL.name else "MMBtu/day"),
        [],
    )


@pytest.mark.parametrize(
    "text",
    [
        "buy 10k mmbtu/day HH Feb 27 at index plus 0.05",  # a swap has no such price
        "buy 10k mmbtu/day Henry Hub Physical Index Feb 27 @ 3.42",  # surely not a differential
        "buy 10k mmbtu/day Henry Hub Physical Index Feb 27 index +0.05 @ 3.42",
        "buy 10k mmbtu/day Henry Hub Physical Index Feb 27 index +0.05/0.06",
        "buy 10k mmbtu/day Henry Hub Physical Index Feb 27 index plus 5c",
        "buy 5000 MWh TTF physical Feb 27 @ 31",  # no such product
        "buy 50 MW PJM West physical Mar 27 @ 52.75",
        "buy 10k mmbtu/day HH physical at Henry Hub Feb 27 5 over index",  # dollars or cents?
        "buy 10k bbl phys WTI at Midland Feb 27 @ 70",
    ],
)
def test_unclear_physical_deals_are_doubted(text):
    assert _read(text).doubts


def test_a_model_is_not_asked_about_what_it_would_lose(monkeypatch):
    """It gives neither a strike nor months, so what the rules found is shown with the doubt instead."""
    monkeypatch.setenv("AI_PROVIDER", "none-such")
    for text in ("buy 10 lots LNG27 4.00 calls @ 0.12 asap", "buy WTI Q1 27: Jan 10k, Feb 15k bbl @ 70 asap"):
        parsed = read_order(text, products=_PRODUCTS, today=date(2026, 12, 29))
        assert "Not understood: asap" in parsed["warnings"]
        assert not any("Read without AI" in warning for warning in parsed["warnings"])


def test_a_strip_by_month_is_not_said_to_lack_a_quantity_or_price():
    text = "buy WTI from ACME Jan 27 10k @ 72, Feb 27 15k @ 71, Mar 27 25k @ 70"
    parsed = read_order(text, products=_PRODUCTS, counterparties=("ACME",), today=date(2026, 12, 29))
    assert (parsed["warnings"], len(parsed["months"])) == ([], 3)


@pytest.mark.parametrize("text", ["buy 10 lots HH Mar 27 calls @ 0.12", "buy 30,000 bbl WTI Q1 27 puts @ 2.10"])
def test_a_year_is_never_read_as_a_strike(text):
    assert "strike" not in _read(text).fields
