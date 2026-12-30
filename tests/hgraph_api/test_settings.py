"""Tests for the settings endpoints."""

import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from hgraph_api.services.order_engine import MARKET_RATES_DB
from hgraph_oms.db import close_databases
from hgraph_oms.market_rates import FX, PRICE, MarketRateStore


@pytest.fixture
def make_client(tmp_path, monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("API_DB_DIR", str(tmp_path))
    for name in ("AI_PROVIDER", "AI_MODEL", "PRODUCTS_FILE", "CREDIT_REFERENCE_PRICES", "CREDIT_FX_RATES"):
        monkeypatch.setenv(name, "")
    yield lambda: TestClient(create_app(), headers={"X-User-Id": "trader1"})
    close_databases()


def _by_name(rates: list[dict]) -> dict[str, dict]:
    return {rate["name"]: rate for rate in rates}


def test_a_price_says_where_it_came_from(make_client, monkeypatch, tmp_path):
    monkeypatch.setenv("CREDIT_REFERENCE_PRICES", "Henry Hub=3.5;WTI=70")
    monkeypatch.setenv("CREDIT_FX_RATES", "EUR/USD=1.1;GBP/USD=1.3")
    store = MarketRateStore(str(tmp_path / MARKET_RATES_DB))
    store.set(PRICE, "Henry Hub Natural Gas", 4.06, set_by="Rae")
    store.set(PRICE, "A product no longer traded", 9, set_by="Rae")  # must not get in the way
    store.set(FX, "USD/EUR", 0.9, set_by="Rae")

    found = make_client().get("/api/v1/settings").json()

    prices = _by_name(found["reference_prices"])
    gas = prices["Henry Hub Natural Gas"]
    assert (gas["value"], gas["unit"], gas["source"], gas["set_by"]) == (4.06, "USD per MMBtu", "set", "Rae")
    assert gas["updated_at"]
    assert (prices["WTI Crude Oil"]["value"], prices["WTI Crude Oil"]["source"]) == (70, "settings")
    assert (prices["TTF Natural Gas"]["value"], prices["TTF Natural Gas"]["source"]) == (None, "none")
    # The newer USD/EUR replaces EUR/USD, as it does in the credit check
    rates = _by_name(found["fx_rates"])
    assert {name: rate["source"] for name, rate in rates.items()} == {"GBP/USD": "settings", "USD/EUR": "set"}


def test_the_rules_in_force(make_client, monkeypatch):
    monkeypatch.setenv("ORDER_ALLOW_SELF_FILL", "false")
    rules = make_client().get("/api/v1/settings").json()["rules"]
    assert rules == {
        "override_approvals": [],
        "limit_extensions": False,
        "market_order_buffer": 0.2,
        "self_fill_allowed": False,
        "entitlements_enforced": True,
        "ai_reading": False,
    }


def test_ai_reading_never_shows_the_key(make_client, monkeypatch):
    monkeypatch.setenv("AI_PROVIDER", "openai-compatible")
    monkeypatch.setenv("AI_MODEL", "some-model")
    monkeypatch.setenv("AI_BASE_URL", "http://localhost:9")
    monkeypatch.setenv("AI_API_KEY", "very-secret")
    response = make_client().get("/api/v1/settings")
    assert response.json()["rules"]["ai_reading"] is True
    assert "very-secret" not in response.text


def test_an_administrator_sees_everyone_and_their_role(make_client, users):
    users(admin="Super User")
    people = make_client().get("/api/v1/settings/people", headers={"X-User-Id": "admin"}).json()
    roles = {person["user_id"]: person["role"] for person in people}
    assert (roles["admin"], roles["trader1"], roles["ai-agent"]) == ("Super User", "Trader", "AI Agent")
    trader = next(person for person in people if person["user_id"] == "trader1")
    assert "execute_trade" in trader["allowed_actions"]


@pytest.mark.parametrize("path", ["/api/v1/settings/people", "/api/v1/settings/people/"])
@pytest.mark.parametrize("user", ["trader1", "ai-agent", "stranger"])
def test_nobody_else_sees_who_has_which_role(make_client, user, path):
    response = make_client().get(path, headers={"X-User-Id": user})
    assert response.status_code == 403
    assert "manage_settings" in response.text


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_nothing_can_be_changed(make_client, users, method):
    users(admin="Super User")
    assert make_client().request(method, "/api/v1/settings", headers={"X-User-Id": "admin"}).status_code == 403
