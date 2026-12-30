"""Tests for exchange futures: what can be ordered, how they book, what OpenLink is sent, credit and position."""

import json
from dataclasses import asdict, replace
from datetime import datetime, timezone
from pathlib import Path

import pytest

from hgraph_oms.endur import endur_gaps, endur_request, load_endur_mapping, parse_endur_mapping
from hgraph_oms.exposure import CreditRules, order_value
from hgraph_oms.model import OrderFill, OrderSnapshot, OrderStatus
from hgraph_oms.positions import desk_positions
from hgraph_oms.products import DEFAULT_PRODUCTS, ProductSpec, check_contract, load_products, usable_units
from hgraph_oms.trades import AMEND, ticket_to_trade_data
from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model
from tests.hgraph_oms.test_trades import DETAILS, TICKET

EXAMPLE = Path(__file__).parents[2] / "docs" / "endur-mapping.example.json"
FUTURE = ProductSpec(
    name="Henry Hub Future",
    pricing_instrument="future",
    commodity_reference="NATURAL GAS-HENRY HUB-NYMEX",
    currency="USD",
    price_unit="MMBtu",
    exchange="NYMEX",
    contract_code="NG",
    lot_size=10_000.0,
    lot_unit="MMBtu/month",
)
TTF_FUTURE = replace(
    FUTURE,
    name="TTF Future",
    currency="EUR",
    price_unit="MWh",
    exchange="ICE Endex",
    contract_code="TFM",
    lot_size=1.0,
    lot_unit="MW",
    timezone="Europe/Amsterdam",
)
PRODUCTS = (*DEFAULT_PRODUCTS, FUTURE, TTF_FUTURE)
LOTS = replace(TICKET, instrument=FUTURE.name, quantity=5.0, unit="lots")


def _message(ticket) -> dict:
    data = ticket_to_trade_data(ticket, internal_party="OURCO", products=PRODUCTS)
    (message,) = map_trade_to_model(data, fail_fast=True)
    return message


def test_a_future_can_be_listed_and_is_ordered_in_lots_only(tmp_path):
    path = tmp_path / "products.json"
    path.write_text(json.dumps([asdict(FUTURE)]))
    assert load_products(str(path)) == (FUTURE,)
    assert usable_units(FUTURE) == ("lots",)


@pytest.mark.parametrize(
    "quantity,unit,period,problem",
    [
        (50_000.0, "MMBtu", "January 2027", "must be in lots, not 'MMBtu'"),
        (2.5, "lots", "January 2027", "whole lots, not 2.5"),
        (2.0, "lots", "Q1 2027", "one contract month, not 'Q1 2027'"),
        (2.0, "lots", "Cal 2027", "one contract month"),
        (2.0, "lots", "", "needs a contract month"),
        (2.0, "lots", "soon", "not understood"),
    ],
)
def test_what_the_exchange_does_not_list_is_refused_and_does_not_book(quantity, unit, period, problem):
    with pytest.raises(ValueError, match=problem):
        check_contract(quantity, unit, period, FUTURE)
    check_contract(quantity, unit, period, DEFAULT_PRODUCTS[0])  # a swap has no such rule
    with pytest.raises(ValueError):
        _message(replace(LOTS, quantity=quantity, unit=unit, delivery_period=period))


@pytest.mark.parametrize("unit", ["lots", "lot", "contracts"])
def test_a_future_books_as_a_future_in_lots(unit):
    message = _message(replace(LOTS, unit=unit, side="Sell"))
    future = message["tradeEconomics"]["commodityFuture"]
    assert future == {
        "buySell": "sell",
        "tradeDate": "2026-11-13",
        "contractCode": "NG",
        "contractMonth": "2027-01",
        "numberOfLots": 5,
        "expiryDate": "",
        "underlyer": "NATURAL GAS-HENRY HUB-NYMEX",
        "notionalQuantity": {"quantity": 50_000.0, "unit": "MMBtu"},
        "paymentCurrency": "USD",
        "priceUnit": "MMBtu",
        "contractPrice": 3.4,
        "exchange": "NYMEX",
        "deliveryLocation": "",
    }


def test_openlink_is_sent_the_holding_instrument_month_and_lots():
    request = endur_request(_message(replace(LOTS, version=2, trade_type=AMEND)), load_endur_mapping(str(EXAMPLE)))
    assert (request["action"], request["version"], request["reference"]) == ("amend", 2, "ORD-1-F1")
    assert "template" not in request and "index" not in request
    wanted = {
        "holdingInstrument": "NG FUTURE NYMEX",
        "contractMonth": "2027-01",
        "buySell": "Buy",
        "lots": 5,
        "price": 3.4,
        "currency": "USD",
        "priceUnit": "MMBTU",
        "totalQuantity": 50_000.0,
        "totalQuantityUnit": "MMBTU",
        "externalBusinessUnit": "ACME ENERGY BU",
    }
    assert {name: request[name] for name in wanted} == wanted


def test_a_future_that_is_not_mapped_is_never_guessed():
    mapping = parse_endur_mapping({**json.loads(EXAMPLE.read_text()), "futures": {}})
    with pytest.raises(ValueError, match="no future 'NYMEX NG'"):
        endur_request(_message(LOTS), mapping)
    gaps = endur_gaps(mapping, counterparties=(), portfolios=(), products=PRODUCTS, traders=())
    assert gaps == {"futures": ("ICE Endex TFM", "NYMEX NG")}


@pytest.mark.parametrize("product,total", [(FUTURE, 50_000.0), (TTF_FUTURE, 5 * 744.0)])
def test_a_future_counts_against_credit_at_its_full_value(product, total):
    details = replace(DETAILS, instrument=product.name, quantity=5.0, unit="lots", price=3.0)
    order = OrderSnapshot(order_id="O1", details=details, status=OrderStatus.PENDING)
    assert order_value(order, CreditRules(products=PRODUCTS)) == (pytest.approx(total * 3.0), product.currency)


def test_a_future_has_its_own_row_in_the_position():
    details = replace(DETAILS, instrument=FUTURE.name, quantity=5.0, unit="lots", side="Sell")
    fills = (OrderFill(quantity=5.0, price=3.4, fill_id="F1"),)
    future = OrderSnapshot(order_id="O1", details=details, status=OrderStatus.FILLED, fills=fills)
    swap = replace(future, order_id="O2", details=replace(details, instrument="Henry Hub Natural Gas", side="Buy"))
    now = datetime(2026, 12, 30, tzinfo=timezone.utc)
    positions, uncounted = desk_positions([future, swap], PRODUCTS, now=now)
    assert [(p.instrument, p.month, p.net_lots) for p in positions] == [
        ("Henry Hub Natural Gas", "2027-01", 5),
        ("Henry Hub Future", "2027-01", -5),
    ]
    assert uncounted == ()
