"""Tests for reading orders with fixed rules, without AI."""

import os
from datetime import date

import pytest

from hgraph_api.services.order_rules import read_with_rules
from hgraph_api.services.parser_eval import grade_case, load_cases
from tests.hgraph_oms.test_power_hours import PRODUCTS

_CASES = load_cases(os.path.join(os.path.dirname(__file__), "..", "..", "evals", "order_parser", "cases.jsonl"))
_GAS, _OIL, _TTF, _POWER = "Henry Hub Natural Gas", "WTI Crude Oil", "TTF Natural Gas", "PJM Western Hub Power"
_PEAK, _OFF_PEAK = "PJM Western Hub Peak Power", "PJM Western Hub Off-Peak Power"


def _read(text):
    return read_with_rules(text, counterparties=("ACME", "GLOBEX", "BP"), products=PRODUCTS, today=date(2026, 12, 29))


def test_peak_is_doubted_when_the_desk_has_no_peak_product():
    reading = read_with_rules("buy 50 MW PJM West peak Mar 27 @ 52.75", today=date(2026, 12, 29))
    assert reading.fields["instrument"]["value"] == _POWER
    assert reading.doubts == ["Not understood: peak"]


@pytest.mark.parametrize("case", _CASES, ids=lambda case: case.id)
def test_labelled_messages(case):
    reading = read_with_rules(case.text, case.context, counterparties=case.counterparties, today=case.today)
    assert grade_case(case, reading.fields).passed


@pytest.mark.parametrize(
    "text,expected",
    [
        ("buy 50k HH Feb 27 @ 3.42 from ACME", ("Buy", "50000", "MMBtu", _GAS, "February 2027", "3.42", "ACME")),
        ("Buy 10 lots NGG7 at 3.45", ("Buy", "10", "lots", _GAS, "February 2027", "3.45", "")),
        ("sell 5000 bbl CLH27 @ 71.20 to GLOBEX", ("Sell", "5000", "bbl", _OIL, "March 2027", "71.20", "GLOBEX")),
        ("sell 50k HH Feb 27 @ -0.42", ("Sell", "50000", "MMBtu", _GAS, "February 2027", "-0.42", "")),
        ("sell 50k HH Feb 27 at -$1.05", ("Sell", "50000", "MMBtu", _GAS, "February 2027", "-1.05", "")),
        ("buy TTF 5000 MWh Jan 2027 at 31 eur", ("Buy", "5000", "MWh", _TTF, "January 2027", "31", "")),
        ("buy 50 MW PJM West peak Mar 27 @ 52.75", ("Buy", "50", "MW", _PEAK, "March 2027", "52.75", "")),
        ("buy 50 MW on-peak PJM West Mar 27 @ 52.75", ("Buy", "50", "MW", _PEAK, "March 2027", "52.75", "")),
        ("sell 50 MW PJM-W Mar 27 off peak @ 40", ("Sell", "50", "MW", _OFF_PEAK, "March 2027", "40", "")),
        ("buy 10 MW PJM West Q3 27 48/MWh", ("Buy", "10", "MW", _POWER, "Q3 2027", "48", "")),
        ("buy 50k HH may 27 at market", ("Buy", "50000", "MMBtu", _GAS, "May 2027", "", "")),
        (
            "[10:01] Joe (ACME): I'd like to buy 50k HH Feb 27 @ 3.42",
            ("Sell", "50000", "MMBtu", _GAS, "February 2027", "3.42", "ACME"),
        ),
        (
            "ACME wants to sell us 50k HH Feb 27 at 3.42",
            ("Buy", "50000", "MMBtu", _GAS, "February 2027", "3.42", "ACME"),
        ),
    ],
)
def test_plain_orders_are_read_without_doubt(text, expected):
    reading = _read(text)
    names = ("side", "quantity", "unit", "instrument", "delivery_period", "price", "counterparty")
    assert tuple(reading.fields.get(name, {}).get("value", "") for name in names) == expected
    assert reading.doubts == []


@pytest.mark.parametrize(
    "text",
    [
        # Words that change or cancel the order
        "don't buy 50k HH Feb 27 @ 3.42",
        "cancel buy 50k HH Feb 27 @ 3.42",
        "if it trades 3.40 buy 50k HH Feb 27 @ 3.42",
        "buy 50k HH Feb 27 stop 3.42",
        "buy 50k HH Feb 27 @ 3.42?",
        "ACME bought 50k HH Feb 27 @ 3.42",
        # A different product from the one it looks like
        "buy 50k WTI Midland Feb 27 @ 70",
        "buy 50k HH basis Feb 27 @ 0.42",
        "buy 50 MW PJM West 2x16 Mar 27 @ 52.75",
        "buy 50 MW PJM West peak and off-peak Mar 27 @ 52.75",
        "buy 5000 MWh TTF peak Mar 27 @ 31",
        "buy 50k HH Feb 27 call 3.50 strike",
        # Whose side it is
        "10:31:02 jsmith: buy 50k HH Feb 27 3.42",
        "[ACME] can you buy us 50k HH Feb 27 at 3.42",
        "[ACME] we want you to buy 50k HH Feb 27 at 3.42",
        "ACME wants us to sell 50k HH Feb 27 at 3.42",
        "buy 50k HH Feb 27 to ACME 3.42",
        # Figures that could be read two ways
        "buy 50 HH Feb 27 @ 3.42",
        "buy 1.5m HH Feb 27 @ 3.42",
        "buy 50.000 mmbtu HH Feb 27 @ 3.42",
        "buy 50k HH Feb 27 -0.42",  # a dash or a minus sign
        "buy 50k HH Feb 27 @ 3.42/3.45",
        "buy 50k HH Feb 27 around 3.42",
        "buy TTF 5000 MWh Jan 2027 at $31",
        "buy 2 x 10k HH Feb 27 @ 3.42",
        # Periods, companies and more than one order
        "sell 50k HH Feb/Mar 27 @ 3.42",
        "buy 50k HH Jan 26 @ 3.42",
        "buy 50k HH dec @ 3.42",
        "sell 50k HH Feb 27 at 3.42 to Acme Shipping Ltd",
        "buy 50k HH Feb 27 @ 3.42 and sell 50k HH Mar 27 @ 3.50",
        "buy 50k HH Feb 27 @ 3.42 " + "x" * 4_000,
    ],
)
def test_anything_unusual_is_doubted(text):
    reading = _read(text)
    assert reading.doubts
    assert all(found["confidence"] < 0.7 for found in reading.fields.values())


def test_conditions_the_order_cannot_carry_are_noted():
    assert "Not carried on the order: good till 5pm" in _read("buy 50k HH Feb 27 @ 3.42 good till 5pm").notes


def test_short_counterparty_symbols_must_be_in_capitals():
    assert _read("sell 50k HH Feb 27 @ 3.42 to BP").fields["counterparty"]["value"] == "BP"
    assert "counterparty" not in _read("sell 50k HH Feb 27 @ 3.42, 2 bp").fields
