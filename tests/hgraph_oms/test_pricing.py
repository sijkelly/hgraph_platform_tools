"""Tests for average and bullet swaps: the product list, the booked trade and the ETRM request."""

import json
from dataclasses import replace
from pathlib import Path

import pytest

from hgraph_oms.etrm import deal_request, etrm_gaps, parse_etrm_mapping
from hgraph_oms.model import StripMonth
from hgraph_oms.products import find_product, load_products, product_row
from hgraph_oms.trades import ticket_to_trade_data
from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model
from tests.hgraph_oms.test_futures import FUTURE
from tests.hgraph_oms.test_trades import TICKET

GAS = find_product("Henry Hub")
AVERAGE = replace(GAS, name="Henry Hub Average", aliases=(), tickers=(), pricing="average")
LAST = replace(AVERAGE, name="Henry Hub Last Day", pricing="last-day")
PENULTIMATE = replace(AVERAGE, name="Henry Hub Penultimate", pricing="penultimate-day")
PRODUCTS = (GAS, AVERAGE, LAST, PENULTIMATE)


def _mapping(*pricings):
    data = json.loads((Path(__file__).parents[2] / "docs" / "etrm-mapping.example.json").read_text())
    for pricing in pricings:
        data["products"][f"{GAS.commodity_reference}/{pricing}"] = {"template": f"NG {pricing}", "index": "NG"}
    return parse_etrm_mapping(data)


def _request(instrument, mapping, **changes):
    ticket = replace(TICKET, instrument=instrument, **changes)
    data = ticket_to_trade_data(ticket, internal_party="OURCO", products=PRODUCTS)
    (message,) = map_trade_to_model(data, fail_fast=True)
    return deal_request(message, mapping)


@pytest.mark.parametrize("product", [AVERAGE, LAST, PENULTIMATE])
def test_the_etrm_is_told_how_each_month_settles(product):
    request = _request(product.name, _mapping("average", "last-day", "penultimate-day"))
    assert (request["pricing"], request["template"]) == (product.pricing, f"NG {product.pricing}")


def test_a_bullet_is_never_booked_on_another_template():
    with pytest.raises(ValueError, match="no product 'NATURAL GAS-HENRY HUB-NYMEX/last-day'"):
        _request(LAST.name, _mapping("average"))
    gaps = etrm_gaps(_mapping("average"), counterparties=(), portfolios=(), products=PRODUCTS, traders=())
    assert gaps["products"] == (f"{GAS.commodity_reference}/last-day", f"{GAS.commodity_reference}/penultimate-day")


def test_a_product_that_does_not_say_leaves_it_to_the_template():
    request = _request(GAS.name, _mapping())
    assert "pricing" not in request and request["template"] == "OMS NG FIXED FLOAT SWAP"


@pytest.mark.parametrize("product", [AVERAGE, LAST])
def test_either_kind_of_strip_can_vary_by_month(product):
    months = tuple(StripMonth(month=f"2027-0{n}", quantity=n * 1_000.0, price=3.0 + n) for n in (1, 2, 3))
    request = _request(
        product.name, _mapping(product.pricing), delivery_period="Q1 2027", quantity=6_000.0, months=months
    )
    assert request["pricing"] == product.pricing
    assert [(month["quantity"], month["price"]) for month in request["months"]] == [(1e3, 4), (2e3, 5), (3e3, 6)]


@pytest.mark.parametrize(
    "product,problem",
    [
        (replace(AVERAGE, pricing="bullet"), "pricing must be average, last-day"),
        (replace(FUTURE, pricing="average"), "not for an exchange's contract"),
    ],
)
def test_a_product_list_with_an_unusable_pricing_is_refused(tmp_path, product, problem):
    path = tmp_path / "products.json"
    path.write_text(json.dumps([product_row(product)]))
    with pytest.raises(ValueError, match=problem):
        load_products(str(path))
    path.write_text(json.dumps([product_row(LAST)]))
    assert load_products(str(path)) == (LAST,)
