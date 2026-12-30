"""Tests for physical deals: what can be listed, how they book, what the ETRM is sent, credit and position."""

import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from hgraph_oms.etrm import deal_request, etrm_gaps, load_etrm_mapping, parse_etrm_mapping
from hgraph_oms.exposure import CreditRules, order_exposure, order_value
from hgraph_oms.model import OrderFill, OrderSnapshot, OrderStatus, StripMonth
from hgraph_oms.order_book import _reduces
from hgraph_oms.positions import desk_positions
from hgraph_oms.products import DEFAULT_PRODUCTS, ProductSpec, load_products, product_row
from hgraph_oms.trades import ticket_to_trade_data
from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model
from tests.hgraph_oms.test_futures import EXAMPLE
from tests.hgraph_oms.test_trades import DETAILS, TICKET

FIXED = ProductSpec(
    name="Henry Hub Physical",
    pricing_instrument="physical",
    commodity_reference="NATURAL GAS-HENRY HUB-NYMEX",
    currency="USD",
    price_unit="MMBtu",
    asset="NaturalGas",
    delivery_point="Henry Hub",
    delivery_terms="Firm",
)
INDEX = replace(
    FIXED,
    name="Henry Hub Physical Index",
    pricing_instrument="physical_index",
    commodity_reference="NATURAL GAS-HENRY HUB-GAS DAILY",
    pricing="average",
)
POWER = ProductSpec(
    name="PJM West Physical Peak",
    pricing_instrument="physical",
    commodity_reference="ELECTRICITY-PJM-WESTERN HUB-REAL TIME",
    currency="USD",
    price_unit="MWh",
    asset="Electricity",
    timezone="America/New_York",
    load="peak",
    peak_hours="07:00-23:00",
    peak_holidays="NERC",
    delivery_point="PJM West",
)
OIL = replace(FIXED, name="WTI Cushing", price_unit="bbl", asset="Oil", delivery_point="Cushing", delivery_terms="FOB")
PRODUCTS = (*DEFAULT_PRODUCTS, FIXED, INDEX, POWER, OIL)
RULES = CreditRules(products=PRODUCTS, reference_prices=((INDEX.name, 4.0),))
BOUGHT = replace(TICKET, instrument=FIXED.name, quantity=10_000.0, unit="MMBtu/day", price=3.4)
AT_INDEX = replace(BOUGHT, instrument=INDEX.name, side="Sell", price=-0.05)
ORDERED = replace(DETAILS, instrument=INDEX.name, quantity=10_000.0, unit="MMBtu", price=0.1)


def _message(ticket) -> dict:
    (message,) = map_trade_to_model(ticket_to_trade_data(ticket, internal_party="OURCO", products=PRODUCTS))
    return message


def _request(ticket) -> dict:
    return deal_request(_message(ticket), load_etrm_mapping(str(EXAMPLE)))


@pytest.mark.parametrize("product", [FIXED, INDEX, POWER, OIL])
def test_a_physical_product_can_be_listed(tmp_path, product):
    path = tmp_path / "products.json"
    path.write_text(json.dumps([product_row(product)]))
    assert load_products(str(path)) == (product,)


@pytest.mark.parametrize(
    "product,problem",
    [
        (replace(FIXED, delivery_point=""), "needs a delivery_point"),
        (replace(FIXED, asset="Gas"), "needs an asset: NaturalGas, Oil"),
        (replace(FIXED, pricing="average"), "not for a physical product at a fixed price"),
        (replace(FIXED, contract_code="NG"), "contract_code is only for"),
        (replace(FIXED, pricing_instrument="outright"), "only for a physical product"),
    ],
)
def test_a_product_list_with_an_unusable_physical_product_is_refused(tmp_path, product, problem):
    path = tmp_path / "products.json"
    path.write_text(json.dumps([product_row(product)]))
    with pytest.raises(ValueError, match=problem):
        load_products(str(path))


def test_a_fixed_price_delivery_goes_to_the_etrm_with_its_delivery_point():
    wanted = {
        "template": "OMS NG PHYSICAL FIXED",
        "buySell": "Buy",
        "deliveryPoint": "HENRY HUB LA",
        "deliveryTerms": "Firm",
        "startDate": "2027-01-01",
        "endDate": "2027-01-31",
        "fixedPrice": 3.4,
        "currency": "USD",
        "priceUnit": "MMBTU",
        "quantity": 10_000.0,
        "quantityUnit": "MMBTU",
        "quantityFrequency": "PerCalendarDay",
        "totalQuantity": 310_000.0,
        "totalQuantityUnit": "MMBTU",
    }
    request = _request(BOUGHT)
    assert {name: request.get(name) for name in wanted} == wanted
    assert "index" not in request and "differential" not in request


def test_an_index_priced_delivery_goes_with_the_index_and_differential():
    request = _request(AT_INDEX)
    wanted = {
        "template": "OMS NG PHYSICAL INDEX",
        "buySell": "Sell",
        "index": "NG_HH_GD",
        "differential": -0.05,
        "currency": "USD",
        "pricing": "average",
    }
    assert {name: request.get(name) for name in wanted} == wanted
    assert "fixedPrice" not in request


def test_a_delivery_at_index_flat_keeps_its_zero():
    assert _request(replace(AT_INDEX, price=0.0))["differential"] == 0.0


@pytest.mark.parametrize("side,seller,buyer", [("Buy", "ACME", "OURCO"), ("Sell", "OURCO", "ACME")])
@pytest.mark.parametrize("ticket,money", [(BOUGHT, "fixedLeg"), (AT_INDEX, "floatingLeg")])
def test_the_seller_delivers_and_the_buyer_pays(side, seller, buyer, ticket, money):
    deal = _message(replace(ticket, side=side))["tradeEconomics"]["commoditySwap"]
    goods = deal["gasPhysicalLeg"]
    assert (goods["payerPartyReference"]["href"], goods["receiverPartyReference"]["href"]) == (seller, buyer)
    assert (deal[money]["payerPartyReference"]["href"], deal[money]["receiverPartyReference"]["href"]) == (
        buyer,
        seller,
    )


def test_peak_power_and_oil_book_as_their_own_kind():
    power = _message(replace(BOUGHT, instrument=POWER.name, quantity=50.0, unit="MW"))["tradeEconomics"]
    leg = power["commoditySwap"]["electricityPhysicalLeg"]
    assert (leg["loadType"], leg["deliveryPoint"]) == ("Peak", "PJM West")
    assert leg["deliveryQuantity"]["totalPhysicalQuantity"]["quantity"] == 50 * 320
    assert power["commoditySwap"]["settlementPeriods"]["peakHours"] == "07:00-23:00"
    oil = _message(replace(BOUGHT, instrument=OIL.name, unit="bbl"))["tradeEconomics"]["commoditySwap"]
    assert (oil["oilPhysicalLeg"]["deliveryLocation"], oil["oilPhysicalLeg"]["deliveryTerms"]) == ("Cushing", "FOB")


def test_a_delivery_can_vary_by_month():
    months = tuple(
        StripMonth(month=f"2027-0{i}", quantity=quantity, price=price)
        for i, quantity, price in ((1, 10_000.0, 3.5), (2, 20_000.0, 3.0), (3, 0.0, 2.5))
    )
    ticket = replace(BOUGHT, quantity=30_000.0, unit="MMBtu", delivery_period="Q1 2027", months=months)
    sent = _request(ticket)["months"]
    assert [(m["month"], m["totalQuantity"], m["price"]) for m in sent] == [
        (m.month, m.quantity, m.price) for m in months
    ]


def test_a_delivery_that_is_not_mapped_is_never_booked_as_a_swap():
    raw = json.loads(EXAMPLE.read_text())
    products = {key: value for key, value in raw["products"].items() if "/physical" not in key}
    unmapped = parse_etrm_mapping({**raw, "products": products})
    for ticket, name in ((BOUGHT, "NYMEX/physical"), (AT_INDEX, "GAS DAILY/average/physical-index")):
        with pytest.raises(ValueError, match=name):
            deal_request(_message(ticket), unmapped)
    nowhere = parse_etrm_mapping({**raw, "delivery_points": {}})
    with pytest.raises(ValueError, match="no delivery point 'Henry Hub'"):
        deal_request(_message(BOUGHT), nowhere)
    gaps = etrm_gaps(nowhere, counterparties=(), portfolios=(), products=(FIXED, INDEX), traders=())
    assert gaps == {"delivery_points": ("Henry Hub",)}


@pytest.mark.parametrize(
    "price,per_unit",
    [(0.1, 4.8 + 0.1), (0.0, 4.8), (None, 4.8), (-0.5, 4.8)],
)
def test_an_index_priced_order_uses_credit_at_the_index(price, per_unit):
    """The differential alone would make it nearly free."""
    order = OrderSnapshot(order_id="O1", details=replace(ORDERED, price=price), status=OrderStatus.PENDING)
    assert order_value(order, RULES) == (pytest.approx(10_000 * per_unit), "USD")


def test_a_fixed_price_order_uses_credit_like_a_swap():
    details = replace(ORDERED, instrument=FIXED.name, price=3.0)
    order = OrderSnapshot(order_id="O1", details=details, status=OrderStatus.PENDING)
    assert order_value(order, RULES) == (30_000.0, "USD")


def test_an_index_priced_fill_uses_credit_at_the_index():
    fills = (OrderFill(quantity=10_000.0, price=0.0, fill_id="F1", at=datetime(2026, 12, 30, tzinfo=timezone.utc)),)
    order = OrderSnapshot(
        order_id="O1", details=ORDERED, status=OrderStatus.FILLED, filled_quantity=10_000.0, fills=fills
    )
    assert order_exposure(order, RULES, "USD") == pytest.approx(48_000.0)
    # Once the credit system has it, it needs no product or price here, so neither can stop other orders
    reported = datetime(2026, 12, 31, tzinfo=timezone.utc)
    assert order_exposure(order, CreditRules(products=DEFAULT_PRODUCTS), "USD", reported_to=reported) == 0.0


def test_an_index_priced_order_without_a_reference_price_is_not_valued():
    order = OrderSnapshot(order_id="O1", details=ORDERED, status=OrderStatus.PENDING)
    with pytest.raises(ValueError, match="needs a reference price for Henry Hub Physical Index"):
        order_value(order, replace(RULES, reference_prices=()))


def test_a_smaller_differential_does_not_make_room_for_more():
    order = OrderSnapshot(order_id="O1", details=ORDERED, status=OrderStatus.PENDING)
    assert not _reduces(order, replace(ORDERED, quantity=100_000.0, price=0.001), PRODUCTS)
    assert _reduces(order, replace(ORDERED, quantity=5_000.0), PRODUCTS)


def test_deliveries_have_their_own_rows_in_the_position():
    fills = (OrderFill(quantity=10_000.0, price=0.1, fill_id="F1"),)
    order = OrderSnapshot(order_id="O1", details=ORDERED, status=OrderStatus.FILLED, fills=fills)
    swap = replace(order, order_id="O2", details=replace(ORDERED, instrument="Henry Hub Natural Gas"))
    positions, _ = desk_positions([order, swap], PRODUCTS, now=datetime(2026, 12, 30, tzinfo=timezone.utc))
    assert [(p.instrument, p.net) for p in positions] == [
        ("Henry Hub Natural Gas", 10_000.0),
        ("Henry Hub Physical Index", 10_000.0),
    ]
