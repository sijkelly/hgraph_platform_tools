"""Tests for ordering a physical delivery through the API, up to the booked trade."""

import json
from dataclasses import asdict
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from hgraph_api.services.nlp_order_parser import review_parsed_order
from hgraph_oms.products import DEFAULT_PRODUCTS
from tests.credit_lines import grant_credit
from tests.hgraph_oms.test_physical import FIXED, INDEX

ORDER = {
    "instrument": INDEX.name,
    "side": "Sell",
    "quantity": "10000",
    "unit": "MMBtu",
    "price": "-0.05",
    "counterparty": "ACME",
    "delivery_period": "February 2090",
    "portfolio": "GAS",
    "book": "B1",
}


@pytest.fixture
def client(tmp_path, monkeypatch):
    products = tmp_path / "products.json"
    products.write_text(json.dumps([asdict(product) for product in (*DEFAULT_PRODUCTS, FIXED, INDEX)]))
    monkeypatch.setenv("PRODUCTS_FILE", str(products))
    monkeypatch.setenv("CREDIT_REFERENCE_PRICES", f"{INDEX.name}=4.0")
    grant_credit(str(tmp_path / "credit_data.db"), amount=100_000.0)
    app = create_app()
    app.state.db_dir = str(tmp_path)
    with TestClient(app, headers={"X-User-Id": "test-user"}) as c:
        yield c


@pytest.mark.parametrize("name,price", [(INDEX.name, "-0.05"), (INDEX.name, "0"), (FIXED.name, "3.4")])
def test_a_delivery_is_entered_filled_and_booked(client, name, price):
    entered = client.post("/api/v1/orders", json={**ORDER, "instrument": name, "price": price}).json()
    assert entered["price"] == price
    order = f"/api/v1/orders/{entered['order_id']}"
    client.patch(order, json={"status": "Working"})
    assert client.patch(order, json={"status": "Filled"}).json()["status"] == "Filled"
    (trade,) = client.get("/api/v1/trades").json()
    assert trade["status"] == "Booked"
    (deal,) = json.loads(Path(trade["detail"]).read_text())["tradeEconomics"].values()
    assert deal["gasPhysicalLeg"]["deliveryPoint"] == "Henry Hub"


def test_an_index_priced_order_is_checked_against_credit_at_the_index(client):
    """30,000 MMBtu at 4.80 is $144,000, over the $100,000 limit, though its differential is next to nothing."""
    refused = client.post("/api/v1/orders", json={**ORDER, "quantity": "30000"})
    assert refused.status_code == 422


def test_the_screens_are_told_what_the_price_means(client):
    products = {p["instrument"]: p for p in client.get("/api/v1/products").json()}
    shown = {name: (p["kind"], p["index_priced"], p["delivery_point"]) for name, p in products.items()}
    assert shown[INDEX.name] == ("physical", True, "Henry Hub")
    assert shown[FIXED.name] == ("physical", False, "Henry Hub")
    assert shown["Henry Hub Natural Gas"] == ("swap", False, "")


def test_whoever_reads_a_parsed_order_is_told_its_price_is_a_differential():
    fields = ("instrument", "side", "quantity", "unit", "price")
    parsed = {name: {"value": ORDER[name], "confidence": 1.0} for name in fields}
    assert any("differential" in warning for warning in review_parsed_order(parsed, (INDEX,)))
