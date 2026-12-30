"""Tests for ordering an option through the API, up to the booked trade, the position and a restart."""

import json
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from hgraph_oms.products import DEFAULT_PRODUCTS, product_row
from tests.credit_lines import grant_credit
from tests.hgraph_oms.test_options import LISTED as UNLIMITED
from tests.hgraph_oms.test_options import OTC

LISTED = replace(UNLIMITED, position_limits=(("all_months", 100.0),))

ORDER = {
    "instrument": LISTED.name,
    "side": "Buy",
    "quantity": "5",
    "unit": "lots",
    "price": "0.25",
    "counterparty": "ACME",
    "delivery_period": "February 2090",
    "portfolio": "GAS",
    "book": "B1",
    "option_type": "Call",
    "strike": "4",
}


def _client(path) -> TestClient:
    app = create_app()
    app.state.db_dir = str(path)
    return TestClient(app, headers={"X-User-Id": "test-user"})


@pytest.fixture
def client(tmp_path, monkeypatch):
    products = tmp_path / "products.json"
    products.write_text(json.dumps([product_row(product) for product in (*DEFAULT_PRODUCTS, LISTED, OTC)]))
    monkeypatch.setenv("PRODUCTS_FILE", str(products))
    grant_credit(str(tmp_path / "credit_data.db"), amount=300_000.0)
    with _client(tmp_path) as c:
        yield c


def test_an_option_is_entered_filled_booked_and_kept(client, tmp_path):
    entered = client.post("/api/v1/orders", json=ORDER).json()
    assert (entered["option_type"], entered["strike"], entered["price"]) == ("Call", "4", "0.25")
    order = f"/api/v1/orders/{entered['order_id']}"
    client.patch(order, json={"status": "Working"})
    for price in ("0", "-1"):
        refused = client.post(f"{order}/fills", json={"quantity": "5", "price": price})
        assert refused.status_code >= 400 and "premium" in refused.json()["detail"]
    assert client.post(f"{order}/fills", json={"quantity": "5", "price": "0.24"}).status_code < 300
    (trade,) = client.get("/api/v1/trades").json()
    assert trade["status"] == "Booked"
    (option,) = json.loads(Path(trade["detail"]).read_text())["tradeEconomics"].values()
    assert (option["optionType"], option["strikePrice"], option["premium"]["premiumPerUnit"]) == ("Call", 4, 0.24)
    position = client.get("/api/v1/positions").json()
    assert position["positions"] == []
    assert [(p["option_type"], p["strike"], p["net_lots"]) for p in position["options"]] == [("Call", 4.0, 5.0)]


def test_an_option_survives_a_restart(client, tmp_path):
    order_id = client.post("/api/v1/orders", json=ORDER).json()["order_id"]
    client.__exit__(None, None, None)
    with _client(tmp_path) as again:
        order = again.get(f"/api/v1/orders/{order_id}").json()
        assert (order["option_type"], order["strike"]) == ("Call", "4")


@pytest.mark.parametrize(
    "changes,problem",
    [
        ({"option_type": "", "strike": ""}, "must be a Call or a Put with a strike"),
        ({"strike": ""}, "needs a strike"),
        ({"strike": "four"}, "Strike must be a number"),
        ({"price": "-1"}, "premium, which must be above zero"),
        ({"quantity": "0.5"}, "whole lots"),
        ({"instrument": "Henry Hub Natural Gas"}, "is a swap, so it cannot be a Call"),
    ],
)
def test_an_option_without_proper_terms_is_refused(client, changes, problem):
    refused = client.post("/api/v1/orders", json={**ORDER, **changes})
    assert refused.status_code == 400 and problem in refused.json()["detail"]


def test_an_option_is_checked_against_credit_at_its_strike(client):
    """6,000 bbl at a strike of 60 is $360,000, over the $300,000 limit, though the premium is only $1,500."""
    over_the_counter = {**ORDER, "instrument": OTC.name, "unit": "bbl", "strike": "60", "quantity": "6000"}
    refused = client.post("/api/v1/orders", json=over_the_counter)
    assert refused.status_code == 422 and "would breach credit limit" in refused.json()["detail"]
    # A listed option is checked against the position limit instead
    assert client.post("/api/v1/orders", json={**ORDER, "quantity": "10"}).status_code == 201


def test_an_option_can_be_drafted_and_confirmed_with_its_strike(client):
    draft = client.post("/api/v1/proposals", json=ORDER).json()
    assert (draft["order"]["option_type"], draft["order"]["strike"], draft["order"]["price"]) == ("Call", "4", "0.25")
    assert client.get("/api/v1/orders").json() == []
    confirm = f"/api/v1/proposals/{draft['proposal_id']}/confirm"
    order = client.post(confirm, headers={"X-User-Id": "trader1"}).json()
    assert (order["option_type"], order["strike"], order["price"]) == ("Call", "4", "0.25")


def test_a_draft_of_an_option_without_its_terms_is_refused(client):
    drafted = client.post("/api/v1/proposals", json={**ORDER, "option_type": "", "strike": ""})
    assert drafted.status_code == 400


def test_an_option_over_the_counter_uses_the_units_of_a_swap(client):
    order = {**ORDER, "instrument": OTC.name, "quantity": "3000", "unit": "bbl", "price": "2", "strike": "60"}
    assert client.post("/api/v1/orders", json={**order, "delivery_period": "Q1 2090"}).status_code == 201


def test_an_option_strip_keeps_its_strike(client):
    months = [
        {"month": f"2090-0{i}", "quantity": "1000", "price": premium} for i, premium in ((1, "2"), (2, "3"), (3, "4"))
    ]
    changes = {"instrument": OTC.name, "unit": "bbl", "strike": "60", "delivery_period": "Q1 2090"}
    entered = client.post(
        "/api/v1/orders", json={**ORDER, **changes, "months": months, "quantity": "", "price": ""}
    ).json()
    assert (entered["strike"], entered["price"], entered["months"]) == ("60", "3", months)


def test_the_screens_are_told_which_products_are_options(client):
    products = {p["instrument"]: p for p in client.get("/api/v1/products").json()}
    assert (products[OTC.name]["kind"], products[OTC.name]["exercise_style"]) == ("option", "European")
    assert (products["WTI Crude Oil"]["kind"], products["WTI Crude Oil"]["exercise_style"]) == ("swap", "")


def test_an_option_can_be_priced_and_ordered_at_its_premium(client):
    url = "/api/v1/price-requests"
    terms = {name: value for name, value in ORDER.items() if name not in ("price", "order_type")}
    assert client.post(url, json={**terms, "strike": ""}).status_code == 400
    asked = client.post(url, json=terms).json()
    assert (asked["terms"]["option_type"], asked["terms"]["strike"]) == ("Call", "4")
    quoted, trader = f"{url}/{asked['request_id']}", {"X-User-Id": "trader1"}
    free = client.post(f"{quoted}/quote", json={"price": "0", "valid_minutes": 5}, headers=trader)
    assert free.status_code == 400 and "premium" in free.json()["detail"]
    client.post(f"{quoted}/quote", json={"price": "0.26", "valid_minutes": 5}, headers=trader)
    order = client.post(f"{quoted}/order", json={"price": "0.26"}).json()
    assert (order["option_type"], order["strike"], order["price"]) == ("Call", "4", "0.26")


@pytest.mark.parametrize(
    "text",
    [
        "buy 5 lots HH Feb 2090 4.00 calls @ 0.25",
        "buy WTI Q1 2090: Jan 0.5k @ 72, Feb 1k @ 71, Mar 1.5k @ 70",
    ],
)
def test_a_typed_order_can_be_sent_as_it_was_read(client, text):
    read = client.post("/api/v1/orders/parse-nlp", json={"text": f"{text} from ACME"}).json()
    assert read["warnings"] == []
    fields = {name: field["value"] for name, field in read.items() if isinstance(field, dict)}
    order = {**fields, "months": read["months"], "portfolio": "GAS", "book": "B1"}
    r = client.post("/api/v1/orders", json=order)
    assert r.status_code in (200, 201), r.text
    assert (r.json()["strike"] or None) == ("4" if "calls" in text else None)
    assert len(r.json()["months"]) == (0 if "calls" in text else 3)
