"""Tests for ordering an exchange future through the API, from typed message to booked and corrected trade."""

import json
from dataclasses import replace
from datetime import date

import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from hgraph_api.services.nlp_order_parser import review_parsed_order
from hgraph_api.services.order_rules import read_with_rules
from hgraph_oms.products import product_row
from tests.credit_lines import grant_credit
from tests.hgraph_oms.test_futures import FUTURE

LISTED = {**product_row(FUTURE), "tickers": ["NG"], "position_limits": {"all_months": 10}}
ORDER = {
    "instrument": FUTURE.name,
    "side": "Buy",
    "quantity": "5",
    "unit": "lots",
    "price": "3.45",
    "counterparty": "ACME",
    "delivery_period": "February 2090",
    "order_type": "Limit",
    "portfolio": "GAS-TRADING",
    "book": "GAS-BOOK-1",
}


@pytest.fixture
def client(tmp_path, monkeypatch):
    (tmp_path / "products.json").write_text(json.dumps([LISTED]))
    monkeypatch.setenv("PRODUCTS_FILE", str(tmp_path / "products.json"))
    grant_credit(str(tmp_path / "credit_data.db"), amount=200_000.0)
    app = create_app()
    app.state.db_dir = str(tmp_path)
    with TestClient(app, headers={"X-User-Id": "test-user"}) as c:
        yield c


def test_the_product_list_says_it_is_a_future(client):
    (listed,) = client.get("/api/v1/products").json()
    wanted = {"kind": "future", "exchange": "NYMEX", "contract_code": "NG", "units": ["lots"]}
    assert {name: listed[name] for name in wanted} == wanted


@pytest.mark.parametrize(
    "changes,problem",
    [
        ({"quantity": "50000", "unit": "MMBtu"}, "must be in lots"),
        ({"quantity": "2.5"}, "whole lots"),
        ({"delivery_period": "Q1 2090"}, "one contract month"),
        ({"delivery_period": ""}, "needs a contract month"),
    ],
)
def test_an_order_the_exchange_could_not_take_is_refused(client, changes, problem):
    for path in ("orders", "proposals"):
        refused = client.post(f"/api/v1/{path}", json={**ORDER, **changes})
        assert refused.status_code == 400 and problem in refused.json()["detail"]
    assert client.get("/api/v1/orders").json() == []


def test_part_of_a_lot_is_refused_when_amending_filling_and_correcting(client):
    order = f"/api/v1/orders/{client.post('/api/v1/orders', json=ORDER).json()['order_id']}"
    client.patch(order, json={"status": "Working"})
    refused = [
        client.patch(order, json={"quantity": "4.5"}),
        client.patch(order, json={"status": "Partially Filled", "filled_quantity": "1.5"}),
        client.post(f"{order}/fills", json={"quantity": "0.5"}),
    ]
    assert client.post(f"{order}/fills", json={"quantity": "2"}).status_code == 200
    (trade,) = client.get("/api/v1/trades").json()
    assert trade["status"] == "Booked"
    correct = f"/api/v1/trades/{trade['trade_id']}/correct"
    refused.append(client.post(correct, json={"quantity": "1.5", "reason": "Typo"}))
    assert [(r.status_code, "whole lots" in r.json()["detail"]) for r in refused] == [(400, True)] * 4

    corrected = client.post(correct, json={"quantity": "3", "reason": "Typo"})
    assert corrected.status_code == 200
    with open(corrected.json()["detail"]) as file:
        assert json.load(file)["tradeEconomics"]["commodityFuture"]["numberOfLots"] == 3


def test_a_future_is_checked_against_the_position_limit_and_not_credit(client):
    assert client.post("/api/v1/orders", json={**ORDER, "quantity": "10"}).status_code == 201  # over 200,000 USD
    refused = client.post("/api/v1/orders", json={**ORDER, "quantity": "1"})
    assert refused.status_code == 422 and "up to 11 lots long in all months" in refused.json()["detail"]
    assert client.post("/api/v1/orders", json={**ORDER, "side": "Sell", "quantity": "10"}).status_code == 201
    unknown = client.post("/api/v1/orders", json={**ORDER, "side": "Sell", "counterparty": "NOBODY"})
    assert unknown.status_code == 422

    room = client.get("/api/v1/credit/check", params={**ORDER, "quantity": "1"}, headers={"X-User-Id": "sales1"}).json()
    assert (room["checked"], room["limit"], room["problem"], room["order_value"]) == (False, None, "", 34_500.0)
    assert client.get("/api/v1/products").json()[0]["position_limits"] == {"all_months": 10}


def test_a_clearing_broker_limit_is_used_at_full_value_if_switched_on(tmp_path, monkeypatch):
    monkeypatch.setenv("CLEARING_BROKER_CREDIT_CHECK", "true")
    (tmp_path / "products.json").write_text(json.dumps([LISTED]))
    monkeypatch.setenv("PRODUCTS_FILE", str(tmp_path / "products.json"))
    grant_credit(str(tmp_path / "credit_data.db"), amount=200_000.0)
    app = create_app()
    app.state.db_dir = str(tmp_path)
    with TestClient(app, headers={"X-User-Id": "test-user"}) as client:
        assert client.post("/api/v1/orders", json=ORDER).status_code == 201  # 5 lots: 172,500 of 200,000
        refused = client.post("/api/v1/orders", json={**ORDER, "quantity": "1"})
        assert refused.status_code == 422 and "credit" in refused.json()["detail"].lower()


def test_a_clearing_setting_that_is_not_understood_stops_the_api(monkeypatch):
    monkeypatch.setenv("CLEARING_BROKER_CREDIT_CHECK", "sometimes")
    with pytest.raises(RuntimeError, match="CLEARING_BROKER_CREDIT_CHECK must be true or false"):
        create_app()


@pytest.mark.parametrize(
    "text", ["buy 5 NGG27 @ 3.45", "buy 5 lots NGG7 at 3.45", "buy 5 Henry Hub Future Feb 27 @ 3.45"]
)
def test_a_typed_future_is_read_in_lots(text):
    reading = read_with_rules(text, products=(replace(FUTURE, tickers=("NG",)),), today=date(2026, 12, 30))
    values = {name: field["value"] for name, field in reading.fields.items()}
    assert (values["instrument"], values["quantity"], values["unit"]) == (FUTURE.name, "5", "lots")
    assert (values["delivery_period"], reading.doubts) == ("February 2027", [])


def test_the_reviewer_is_warned_of_a_strip_or_part_of_a_lot():
    fields = {**ORDER, "delivery_period": "Q1 2090"}
    parsed = {name: {"value": value, "confidence": 1.0} for name, value in fields.items()}
    (warning,) = review_parsed_order(parsed, (FUTURE,))
    assert "one contract month" in warning
    parsed |= {"delivery_period": {"value": "February 2090"}, "quantity": {"value": "2.5"}}
    (warning,) = review_parsed_order(parsed, (FUTURE,))
    assert "whole lots" in warning


def test_an_expired_contract_is_refused_and_the_reviewer_is_warned(client):
    refused = client.post("/api/v1/orders", json={**ORDER, "delivery_period": "February 2020"})
    assert refused.status_code == 400 and "has expired" in refused.json()["detail"]
    fields = {**ORDER, "delivery_period": "February 2020"}
    parsed = {name: {"value": value, "confidence": 1.0} for name, value in fields.items()}
    assert any("has expired" in warning for warning in review_parsed_order(parsed, (FUTURE,)))
