"""Tests for options: what can be listed and ordered, how they book, what the ETRM is sent, credit and position."""

import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from hgraph_oms.etrm import deal_request, etrm_gaps, load_etrm_mapping, parse_etrm_mapping
from hgraph_oms.exposure import CreditRules, order_exposure, order_value
from hgraph_oms.model import OrderFill, OrderSnapshot, OrderStatus, StripMonth
from hgraph_oms.order_book import _reduces
from hgraph_oms.positions import desk_positions
from hgraph_oms.products import DEFAULT_PRODUCTS, ProductSpec, load_products, usable_units, product_row
from hgraph_oms.state_machine import validate_details
from hgraph_oms.strips import with_months
from hgraph_oms.trades import ticket_to_trade_data
from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model
from tests.hgraph_oms.test_futures import EXAMPLE, FUTURE
from tests.hgraph_oms.test_trades import DETAILS, TICKET

LISTED = replace(
    FUTURE, name="Henry Hub Option", pricing_instrument="option", contract_code="LN", exercise_style="European"
)
OTC = ProductSpec(
    name="WTI Average Option",
    pricing_instrument="option",
    commodity_reference="OIL-WTI-NYMEX",
    currency="USD",
    price_unit="bbl",
    pricing="average",
    exercise_style="European",
)
PEAK = replace(
    next(p for p in DEFAULT_PRODUCTS if p.price_unit == "MWh" and "PJM" in p.name),
    name="PJM Peak Option",
    pricing_instrument="option",
    exercise_style="American",
    load="peak",
    peak_hours="07:00-23:00",
    peak_holidays="NERC",
)
PRODUCTS = (*DEFAULT_PRODUCTS, FUTURE, LISTED, OTC, PEAK)
RULES = CreditRules(products=PRODUCTS)
CALL = replace(TICKET, instrument=LISTED.name, quantity=5.0, unit="lots", price=0.25, option_type="Call", strike=4.0)
OTC_PUT = replace(
    TICKET,
    instrument=OTC.name,
    side="Sell",
    quantity=30_000.0,
    unit="bbl",
    delivery_period="Q1 2027",
    price=2.0,
    option_type="Put",
    strike=60.0,
)
ORDERED = replace(
    DETAILS, instrument=LISTED.name, quantity=5.0, unit="lots", price=0.25, option_type="Call", strike=4.0
)


def _message(ticket) -> dict:
    (message,) = map_trade_to_model(ticket_to_trade_data(ticket, internal_party="OURCO", products=PRODUCTS))
    return message


def _request(ticket) -> dict:
    return deal_request(_message(ticket), load_etrm_mapping(str(EXAMPLE)))


@pytest.mark.parametrize("product,units", [(LISTED, ("lots",)), (OTC, usable_units(replace(OTC, load="")))])
def test_an_option_can_be_listed(tmp_path, product, units):
    path = tmp_path / "products.json"
    path.write_text(json.dumps([product_row(product)]))
    assert load_products(str(path)) == (product,)
    assert usable_units(product) == units


@pytest.mark.parametrize(
    "product,problem",
    [
        (replace(OTC, exercise_style=""), "needs an exercise_style: European or American"),
        (replace(OTC, exercise_style="Bermudan"), "needs an exercise_style"),
        (replace(LISTED, lot_size=0.0, lot_unit=""), "a listed option also needs"),
        (replace(LISTED, pricing="average"), "not for an exchange's contract"),
        (replace(FUTURE, exercise_style="European"), "only for an option"),
    ],
)
def test_a_product_list_with_an_unusable_option_is_refused(tmp_path, product, problem):
    path = tmp_path / "products.json"
    path.write_text(json.dumps([product_row(product)]))
    with pytest.raises(ValueError, match=problem):
        load_products(str(path))


@pytest.mark.parametrize(
    "changes,problem",
    [
        ({}, ""),
        ({"price": None}, ""),
        ({"option_type": "Straddle"}, "'Call' or a 'Put'"),
        ({"option_type": ""}, "'Call' or a 'Put'"),
        ({"strike": None}, "strike above zero"),
        ({"strike": -4.0}, "strike above zero"),
        ({"strike": float("nan")}, "strike above zero"),
        ({"price": 0.0}, "premium, which must be above zero"),
        ({"price": -0.25}, "premium, which must be above zero"),
    ],
)
def test_an_option_needs_its_terms(changes, problem):
    reason = validate_details(replace(ORDERED, **changes))
    assert problem in reason and bool(reason) == bool(problem)


@pytest.mark.parametrize(
    "ticket,problem",
    [
        (replace(CALL, option_type="", strike=None), "is an exchange option, so it must be a Call or a Put"),
        (replace(OTC_PUT, option_type="", strike=None), "is an option, so it must be a Call or a Put"),
        (replace(CALL, instrument=FUTURE.name), "is a future, so it cannot be a Call"),
        (replace(OTC_PUT, instrument="WTI Crude Oil"), "is a swap, so it cannot be a Put"),
        (replace(CALL, quantity=2.5), "whole lots"),
        (replace(CALL, delivery_period="Q1 2027"), "one contract month"),
    ],
)
def test_what_is_not_a_proper_option_does_not_book(ticket, problem):
    with pytest.raises(ValueError, match=problem):
        _message(ticket)


def test_a_listed_option_goes_to_the_etrm_in_lots_with_its_strike_and_premium():
    option = _message(CALL)["tradeEconomics"]["commodityOption"]
    assert (option["optionType"], option["strikePrice"], option["numberOfLots"]) == ("Call", 4.0, 5)
    request = _request(CALL)
    wanted = {
        "instrument": "NG EUROPEAN OPTION NYMEX",
        "contractMonth": "2027-01",
        "lots": 5,
        "optionType": "Call",
        "exerciseStyle": "European",
        "strike": 4.0,
        "buySell": "Buy",
        "premium": 0.25,
        "totalPremium": 12_500.0,
        "currency": "USD",
        "priceUnit": "MMBTU",
        "totalQuantity": 50_000.0,
    }
    assert {name: request[name] for name in wanted} == wanted
    assert "price" not in request and "fixedPrice" not in request and "template" not in request


def test_an_option_over_the_counter_goes_to_the_etrm_on_its_template():
    request = _request(OTC_PUT)
    wanted = {
        "template": "OMS OIL AVERAGE PRICE OPTION",
        "index": "WTI_NYMEX",
        "pricing": "average",
        "optionType": "Put",
        "strike": 60.0,
        "buySell": "Sell",
        "premium": 2.0,
        "totalPremium": 60_000.0,
        "startDate": "2027-01-01",
        "endDate": "2027-03-31",
        "quantity": 30_000.0,
        "quantityFrequency": "Term",
        "totalQuantity": 30_000.0,
    }
    assert {name: request[name] for name in wanted} == wanted
    assert "months" not in request and "fixedPrice" not in request


def test_an_option_strip_can_vary_by_month():
    amounts = ((10_000.0, 1.0), (0.0, 1.5), (20_000.0, 2.0))
    months = tuple(
        StripMonth(month=f"2027-0{i}", quantity=quantity, price=price)
        for i, (quantity, price) in enumerate(amounts, start=1)
    )
    order = replace(ORDERED, instrument=OTC.name, unit="bbl", delivery_period="Q1 2027")
    details = with_months(order, months, OTC)
    assert (details.quantity, details.price) == (30_000.0, pytest.approx(50_000 / 30_000))
    request = _request(replace(OTC_PUT, price=details.price, months=details.months))
    assert request["totalPremium"] == 50_000.0
    assert [(m["totalQuantity"], m["price"]) for m in request["months"]] == list(amounts)


def test_peak_power_options_keep_their_hours():
    message = _message(replace(OTC_PUT, instrument=PEAK.name, quantity=50.0, unit="MW", delivery_period="January 2027"))
    option = message["tradeEconomics"]["commodityOption"]
    assert option["settlementPeriods"]["loadType"] == "Peak"
    assert option["notionalQuantity"]["quantity"] == 50 * 320
    with pytest.raises(ValueError, match="/peak/option"):
        deal_request(message, load_etrm_mapping(str(EXAMPLE)))


def test_an_option_that_is_not_mapped_is_never_booked_as_something_else():
    """Its swap and future having names does not help it."""
    raw = json.loads(EXAMPLE.read_text())
    products = {key: value for key, value in raw["products"].items() if not key.endswith("/option")}
    mapping = parse_etrm_mapping({**raw, "products": products, "futures": {"NYMEX NG": "NG", "NYMEX LN": "LN"}})
    for ticket, name in ((CALL, "NYMEX LN/option"), (OTC_PUT, "OIL-WTI-NYMEX/average/option")):
        with pytest.raises(ValueError, match=name):
            deal_request(_message(ticket), mapping)
    gaps = etrm_gaps(mapping, counterparties=(), portfolios=(), products=(FUTURE, LISTED, OTC), traders=())
    assert gaps == {"futures": ("NYMEX LN/option",), "products": ("OIL-WTI-NYMEX/average/option",)}


@pytest.mark.parametrize("side", ["Buy", "Sell"])
@pytest.mark.parametrize("premium", [0.25, None])
def test_an_option_uses_credit_at_its_strike(side, premium):
    order = OrderSnapshot(order_id="O1", details=replace(ORDERED, side=side, price=premium), status=OrderStatus.PENDING)
    assert order_value(order, RULES) == (200_000.0, "USD")


def test_a_filled_option_still_counts_at_its_strike():
    fills = (OrderFill(quantity=5.0, price=0.25, fill_id="F1", at=datetime(2026, 12, 30, tzinfo=timezone.utc)),)
    order = OrderSnapshot(order_id="O1", details=ORDERED, status=OrderStatus.FILLED, filled_quantity=5.0, fills=fills)
    assert order_exposure(order, RULES, "USD") == 200_000.0


def test_a_lower_premium_does_not_make_room_for_more():
    """Quantity times premium is less, but the credit it uses is not, so it must be checked again."""
    order = OrderSnapshot(order_id="O1", details=ORDERED, status=OrderStatus.PENDING)
    assert not _reduces(order, replace(ORDERED, quantity=10.0, price=0.05), PRODUCTS)
    assert _reduces(order, replace(ORDERED, quantity=4.0), PRODUCTS)


def test_options_are_kept_apart_by_type_and_strike():
    def order(number, **changes):
        fills = (OrderFill(quantity=5.0, price=0.25, fill_id="F1"),)
        return OrderSnapshot(
            order_id=f"O{number}", details=replace(ORDERED, **changes), status=OrderStatus.FILLED, fills=fills
        )

    orders = [
        order(1),
        order(2, side="Sell", strike=4.5),
        order(3, option_type="Put"),
        order(4),
        order(5, instrument=FUTURE.name, option_type="", strike=None),
    ]
    positions, _ = desk_positions(orders, PRODUCTS, now=datetime(2026, 12, 30, tzinfo=timezone.utc))
    assert [(p.instrument, p.option_type, p.strike, p.net_lots) for p in positions] == [
        ("Henry Hub Future", "", None, 5),
        ("Henry Hub Option", "Call", 4.0, 10),
        ("Henry Hub Option", "Call", 4.5, -5),
        ("Henry Hub Option", "Put", 4.0, 5),
    ]
