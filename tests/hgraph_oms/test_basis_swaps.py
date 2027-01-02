"""Tests for swapping one index for another: what is booked, what goes to the ETRM and what it takes from credit."""

import json
from dataclasses import replace
from pathlib import Path

import pytest

from hgraph_oms.etrm import deal_request, etrm_gaps, load_etrm_mapping
from hgraph_oms.exposure import CreditRules, assumed_price
from hgraph_oms.products import DEMO_PRODUCTS, find_product, load_products, product_row
from hgraph_oms.trades import ticket_to_trade_data
from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model
from tests.hgraph_oms.test_trades import DETAILS, TICKET

EXAMPLE = Path(__file__).parents[2] / "docs" / "etrm-mapping.example.json"
WAHA = find_product("Waha Basis", DEMO_PRODUCTS)
BOUGHT = replace(
    TICKET, instrument=WAHA.name, quantity=10.0, unit="lots", price=-0.45, delivery_period="Feb 2027 to Mar 2027"
)


def _message(ticket):
    (message,) = map_trade_to_model(ticket_to_trade_data(ticket, internal_party="OURCO", products=DEMO_PRODUCTS))
    return message


@pytest.mark.parametrize("side,buyer,seller", [("Buy", "OURCO", "ACME"), ("Sell", "ACME", "OURCO")])
def test_the_buyer_receives_the_index_and_pays_the_other_plus_the_differential(side, buyer, seller):
    swap = _message(replace(BOUGHT, side=side))["tradeEconomics"]["commoditySwap"]
    received, paid = swap["floatLeg1"], swap["floatLeg2"]
    assert received["commodity"]["instrumentId"] == "NATURAL GAS-WAHA-INSIDE FERC"
    assert (received["payerPartyReference"]["href"], received["receiverPartyReference"]["href"]) == (seller, buyer)
    assert paid["commodity"]["instrumentId"] == "NATURAL GAS-HENRY HUB-NYMEX"
    assert (paid["payerPartyReference"]["href"], paid["receiverPartyReference"]["href"]) == (buyer, seller)
    assert paid["calculation"]["spread"] == {"currency": "USD", "amount": -0.45}
    assert received["totalNotionalQuantity"] == paid["totalNotionalQuantity"] == 200_000.0
    assert "fixedLeg" not in swap


def test_it_goes_to_the_etrm_with_both_indexes():
    request = deal_request(_message(BOUGHT), load_etrm_mapping(str(EXAMPLE)))
    wanted = {
        "template": "OMS NG BASIS SWAP",
        "buySell": "Buy",
        "startDate": "2027-02-01",
        "endDate": "2027-03-31",
        "index": "NG_WAHA_IF",
        "basisIndex": "NG_NYMEX",
        "differential": -0.45,
        "currency": "USD",
        "priceUnit": "MMBTU",
        "totalQuantity": 200_000.0,
    }
    assert {name: request.get(name) for name in wanted} == wanted
    assert "fixedPrice" not in request


def test_it_is_not_sent_without_a_name_for_the_other_index(tmp_path):
    mapping = json.loads(EXAMPLE.read_text())
    del mapping["products"]["NATURAL GAS-WAHA-INSIDE FERC/basis"]["basis_index"]
    path = tmp_path / "mapping.json"
    path.write_text(json.dumps(mapping))
    with pytest.raises(ValueError, match="no basis_index"):
        deal_request(_message(BOUGHT), load_etrm_mapping(str(path)))


def test_a_missing_name_is_listed_before_a_trade_finds_it():
    mapping = replace(load_etrm_mapping(str(EXAMPLE)), products={})
    gaps = etrm_gaps(mapping, counterparties=(), portfolios=(), products=(WAHA,), traders=())
    assert gaps == {"products": ("NATURAL GAS-WAHA-INSIDE FERC/basis",)}


def test_credit_counts_the_index_and_not_only_the_differential():
    details = replace(DETAILS, instrument=WAHA.name, price=-0.45)
    rules = CreditRules(products=DEMO_PRODUCTS, reference_prices=((WAHA.name, 2.5),), market_order_buffer=0.2)
    assert assumed_price(details, rules) == pytest.approx(3.0)
    with pytest.raises(ValueError, match="needs a reference price"):
        assumed_price(details, replace(rules, reference_prices=()))


@pytest.mark.parametrize(
    "changes,problem",
    [
        ({"basis_reference": ""}, "needs a basis_reference"),
        ({"basis_reference": WAHA.commodity_reference}, "another index"),
        ({"pricing_instrument": "outright"}, "only for a basis_swap"),
    ],
)
def test_an_unusable_basis_swap_is_refused(tmp_path, changes, problem):
    path = tmp_path / "products.json"
    path.write_text(json.dumps([product_row(WAHA) | changes]))
    with pytest.raises(ValueError, match=problem):
        load_products(str(path))
