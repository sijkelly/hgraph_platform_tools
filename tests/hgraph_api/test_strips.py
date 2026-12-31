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


@pytest.mark.parametrize("terms,price", [({}, "70.7"), ({"months": VOLUMES_ONLY, "price": "70"}, "70")])
def test_a_strip_can_be_drafted_and_confirmed_with_its_months(client, terms, price):
    draft = client.post("/api/v1/proposals", json={**ORDER, **terms}).json()
    assert client.get(f"/api/v1/proposals/{draft['proposal_id']}").json() == draft
    order = client.post(f"/api/v1/proposals/{draft['proposal_id']}/confirm", headers={"X-User-Id": "trader1"}).json()
    # Whoever confirms sees what the order then is
    for shown in (draft["order"], order):
        assert (shown["quantity"], shown["price"]) == ("50000", price)
        assert shown["months"] == terms.get("months", MONTHS)


def test_a_month_of_a_drafted_strip_can_be_changed_as_it_is_confirmed(client):
    draft = client.post("/api/v1/proposals", json={**ORDER, "months": VOLUMES_ONLY, "price": "70"}).json()
    months = [{**VOLUMES_ONLY[0], "quantity": "0"}, *VOLUMES_ONLY[1:]]
    terms = {**draft["order"], "months": months, "quantity": ""}
    path = f"/api/v1/proposals/{draft['proposal_id']}"
    order = client.post(f"{path}/confirm", json={"order": terms}, headers={"X-User-Id": "trader1"}).json()
    assert order["months"] == months
    decided = client.get(path).json()
    assert decided["order"] == draft["order"]
    assert (decided["confirmed_order"]["months"], decided["confirmed_order"]["quantity"]) == (months, order["quantity"])


def test_a_draft_of_a_strip_that_could_not_be_ordered_is_refused(client):
    for changes in ({"quantity": "1"}, {"price": "1"}, {"months": MONTHS[:2]}):
        assert client.post("/api/v1/proposals", json={**ORDER, **changes}).status_code == 400


def test_a_strip_can_be_priced_and_ordered_at_one_price_for_every_month(tmp_path, users):
    users(sales1="Sales")
    grant_credit(str(tmp_path / "credit_data.db"))
    app = create_app()
    app.state.db_dir = str(tmp_path)
    sales, trader = {"X-User-Id": "sales1"}, {"X-User-Id": "trader1"}
    months = [{"month": f"2090-0{n}", "quantity": str(n * 10_000)} for n in (1, 2, 3)]
    terms = {
        "instrument": "WTI Crude Oil",
        "side": "Buy",
        "unit": "bbl/month",
        "counterparty": "ACME",
        "delivery_period": "Q1 2090",
        "months": months,
    }
    url = "/api/v1/price-requests"
    with TestClient(app) as api:
        priced = [{**month, "price": "72"} for month in months]
        for refused in ({"months": priced}, {"quantity": "10000"}, {"months": months[:2]}):
            assert api.post(url, json={**terms, **refused}, headers=sales).status_code == 400

        asked = api.post(url, json=terms, headers=sales).json()
        assert asked["terms"]["quantity"] == "20000"
        assert [month["quantity"] for month in asked["terms"]["months"]] == ["10000", "20000", "30000"]
        quoted = f"{url}/{asked['request_id']}"
        assert api.post(f"{quoted}/quote", json={"price": "71.5", "valid_minutes": 5}, headers=trader).is_success
        order = api.post(f"{quoted}/order", json={"price": "71.5"}, headers=sales).json()
        assert (order["quantity"], order["price"]) == ("20000", "71.5")
        assert order["months"] == [{**month, "price": ""} for month in months]


@pytest.mark.parametrize("prices", [("", "", ""), ("70", "71", "75")])
def test_the_credit_a_strip_would_take_is_known_beforehand(tmp_path, prices):
    grant_credit(str(tmp_path / "credit_data.db"))
    app = create_app()
    app.state.db_dir = str(tmp_path)
    months = [
        {"month": f"2090-0{n}", "quantity": str(n * 10_000), "price": price} for n, price in zip((1, 2, 3), prices)
    ]
    terms = {
        "instrument": "WTI Crude Oil",
        "side": "Buy",
        "unit": "bbl/month",
        "counterparty": "ACME",
        "delivery_period": "Q1 2090",
        "price": "" if prices[0] else "72",
    }
    query = {**terms, "months": [f"{m['month']}:{m['quantity']}:{m['price']}".rstrip(":") for m in months]}
    with TestClient(app, headers={"X-User-Id": "test-user"}) as api:
        before = api.get("/api/v1/credit/check", params=query, headers={"X-User-Id": "sales1"}).json()
        value = sum(float(m["quantity"]) * float(m["price"] or 72) for m in months)
        assert before["order_value"] == pytest.approx(value, abs=0.01) and before["problem"] == ""
        order = api.post("/api/v1/orders", json={**terms, "months": months}).json()
        assert api.get(f"/api/v1/credit/orders/{order['order_id']}", headers={"X-User-Id": "sales1"}).json() == before
        assert (
            api.get(
                "/api/v1/credit/check", params={**query, "months": ["2090-01"]}, headers={"X-User-Id": "sales1"}
            ).status_code
            == 400
        )
