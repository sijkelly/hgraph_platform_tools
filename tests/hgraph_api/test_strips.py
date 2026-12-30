"""Tests for ordering a strip that varies by month through the API, up to the booked trade."""

import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from tests.credit_lines import grant_credit

MONTHS = [
    {"month": "2027-01", "quantity": "10000", "price": "72"},
    {"month": "2027-02", "quantity": "15000", "price": "71"},
    {"month": "2027-03", "quantity": "25000", "price": "70"},
]
ORDER: dict[str, Any] = {
    "instrument": "WTI",
    "side": "Buy",
    "unit": "bbl",
    "counterparty": "ACME",
    "delivery_period": "Q1 2027",
    "portfolio": "OIL",
    "book": "B1",
    "months": MONTHS,
}
VOLUMES_ONLY = [{**month, "price": ""} for month in MONTHS]


@pytest.fixture
def client(tmp_path):
    grant_credit(str(tmp_path / "credit_data.db"), amount=5_000_000.0)
    app = create_app()
    app.state.db_dir = str(tmp_path)
    with TestClient(app, headers={"X-User-Id": "test-user"}) as c:
        yield c


def test_a_strip_is_entered_filled_and_booked(client):
    entered = client.post("/api/v1/orders", json=ORDER).json()
    assert (entered["quantity"], entered["price"], entered["months"]) == ("50000", "70.7", MONTHS)
    order = f"/api/v1/orders/{entered['order_id']}"
    client.patch(order, json={"status": "Working"})
    assert client.patch(order, json={"status": "Filled"}).json()["status"] == "Filled"
    (trade,) = client.get("/api/v1/trades").json()
    assert trade["status"] == "Booked"
    (swap,) = json.loads(Path(trade["detail"]).read_text())["tradeEconomics"].values()
    assert [month["price"] for month in swap["deliveryMonths"]] == [72, 71, 70]


@pytest.mark.parametrize(
    "changes,problem",
    [
        ({"quantity": "50000"}, "quantity by month or for the whole order"),
        ({"price": "70"}, "price by month or for the whole order"),
        ({"order_type": "Market", "months": VOLUMES_ONLY, "price": "70"}, "Market order must not have a price"),
        ({"months": VOLUMES_ONLY}, "needs a price"),
        ({"months": MONTHS[:2]}, "Give every month"),
        ({"months": [{"month": "2027-01", "quantity": "lots"}]}, "The quantity for 2027-01 must be a number"),
        ({"instrument": "Unobtainium"}, "not in the product reference data"),
        ({"months": [], "price": "70"}, "Quantity"),
    ],
)
def test_a_strip_that_does_not_add_up_is_refused(client, changes, problem):
    refused = client.post("/api/v1/orders", json={**ORDER, **changes})
    assert refused.status_code == 400 and problem in refused.json()["detail"]
    assert client.get("/api/v1/orders").json() == []


def test_a_strip_beyond_the_limit_is_refused(client):
    big = [{**month, "quantity": f"{month['quantity']}0"} for month in MONTHS]
    assert client.post("/api/v1/orders", json={**ORDER, "months": big}).status_code == 422


def test_volumes_can_vary_at_one_price(client):
    entered = client.post("/api/v1/orders", json={**ORDER, "months": VOLUMES_ONLY, "price": "70"}).json()
    assert (entered["quantity"], entered["price"], entered["months"]) == ("50000", "70", VOLUMES_ONLY)


def test_an_agent_cannot_draft_a_strip_yet(client):
    """The person confirming it is not shown the months."""
    assert client.post("/api/v1/proposals", json=ORDER).status_code == 422
    assert client.post("/api/v1/proposals", json={**ORDER, "quantity": "1", "price": "1"}).status_code == 422
