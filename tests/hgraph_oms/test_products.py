"""Tests for the product list a deployment supplies."""

import json

import pytest

from hgraph_oms.products import (
    DEMO_PRODUCTS,
    find_product,
    load_products,
    products_from_settings,
    usable_units,
    product_row,
)

_BRENT = {
    "name": "Brent Crude Oil",
    "commodity_reference": "OIL-BRENT-IPE",
    "currency": "USD",
    "price_unit": "bbl",
    "aliases": ["Brent"],
    "tickers": ["B"],
    "lot_size": 1000,
    "lot_unit": "bbl/month",
    "timezone": "Europe/London",
}


@pytest.fixture
def write(tmp_path):
    def _write(content) -> str:
        path = tmp_path / "products.json"
        path.write_text(content if isinstance(content, str) else json.dumps(content))
        return str(path)

    return _write


def test_a_list_is_read_from_a_file(write, monkeypatch):
    monkeypatch.setenv("PRODUCTS_FILE", write([_BRENT]))
    products = products_from_settings()
    assert find_product("brent", products).name == "Brent Crude Oil"
    assert usable_units(products[0]) == ("bbl", "bbl/day", "bbl/month", "lots")
    with pytest.raises(ValueError, match="not in the product reference data"):
        find_product("Henry Hub Natural Gas", products)


def test_the_demo_list_is_used_without_a_file_and_is_itself_valid(write, monkeypatch):
    monkeypatch.delenv("PRODUCTS_FILE", raising=False)
    assert products_from_settings() is DEMO_PRODUCTS
    assert load_products(write([product_row(product) for product in DEMO_PRODUCTS])) == DEMO_PRODUCTS
    assert {product.kind for product in DEMO_PRODUCTS} == {"swap", "basis_swap", "future", "option", "physical"}


@pytest.mark.parametrize(
    "changes,expected",
    [
        ({"currency": ""}, "currency must be given"),
        ({"currency": "dollars"}, "currency must be a code"),
        ({"lotsize": 5}, "unknown field lotsize"),
        ({"lot_size": -1}, "lot_size must be a number"),
        ({"lot_size": "1000"}, "lot_size must be a number"),
        ({"lot_unit": ""}, "must be given together"),
        ({"lot_unit": "MWh"}, "unit 'MWh' cannot be used"),
        ({"lot_unit": "lots"}, "unit 'lots' cannot be used"),
        ({"timezone": "London"}, "timezone 'London' is not known"),
        ({"aliases": "Brent"}, "aliases must be a list"),
        ({"pricing_instrument": "option"}, "an option also needs an exercise_style"),
        (
            {"pricing_instrument": "future_spread"},
            "must be 'future', 'option', 'physical', 'physical_index', 'basis_swap' or a fixed-for-floating swap",
        ),
        ({"pricing_instrument": "future"}, "a future also needs exchange, contract_code"),
        ({"contract_code": "B"}, "contract_code is only for a future"),
        ({"load": "peak", "peak_hours": "07:00-23:00"}, "load is only for a product priced in MWh"),
        ({"peak_hours": "07:00-23:00"}, "need a load"),
        ({"price_unit": "MWh", "lot_unit": "MW", "load": "shoulder"}, "load must be 'peak' or 'off-peak'"),
        ({"price_unit": "MWh", "lot_unit": "MW", "load": "peak"}, "peak_hours must be whole hours"),
        (
            {"price_unit": "MWh", "lot_unit": "MW", "load": "peak", "peak_hours": "07:00-19:00", "peak_holidays": "UK"},
            "peak_holidays must be 'NERC'",
        ),
        ({"name": 5}, "name must be text"),
    ],
)
def test_a_mistake_in_the_list_is_refused_and_named(write, changes, expected):
    with pytest.raises(ValueError, match=expected):
        load_products(write([{**_BRENT, **changes}]))


@pytest.mark.parametrize(
    "content,expected",
    [
        ("{", "cannot be read"),
        ([], "at least one product"),
        ([5], "must be an object"),
        ([_BRENT, {**_BRENT, "name": "BRENT", "aliases": [], "tickers": []}], "name 'brent' is already used by Brent"),
        ([_BRENT, {**_BRENT, "name": "Other", "aliases": []}], "ticker 'b' is already used by Brent"),
    ],
)
def test_a_list_that_is_unreadable_or_ambiguous_is_refused(write, content, expected):
    with pytest.raises(ValueError, match=expected):
        load_products(write(content))


def test_a_missing_file_is_refused():
    with pytest.raises(ValueError, match="cannot be read"):
        load_products("/no/such/products.json")
