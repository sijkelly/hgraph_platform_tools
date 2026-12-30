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
        "trade_correct_allowed": True,
        "trade_cancel_allowed": True,
        "trade_resend_allowed": False,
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


ADMIN = {"X-User-Id": "admin"}


@pytest.fixture(params=["sqlite", "postgres"])
def admin_client(request, make_client, monkeypatch, users):
    """A client on either database, with an administrator."""
    if request.param == "postgres":
        url, schemas = request.getfixturevalue("postgres_schemas")
        monkeypatch.setenv("DATABASE_URL", url)
        monkeypatch.setenv("DATABASE_SCHEMA", schemas[0])
        users(trader1="Trader", ai_agent="AI Agent")  # entitlements are in the same database
    users(admin="Super User")
    client = make_client()
    client.headers.update(ADMIN)
    return client


def _changes(client) -> list[tuple[str, ...]]:
    found = client.get("/api/v1/settings/changes").json()
    assert all(change["changed_at"] for change in found)
    return [tuple(c[k] for k in ("setting", "name", "old_value", "new_value", "changed_by")) for c in found]


def test_a_price_and_a_rate_are_changed_and_recorded(admin_client):
    for value in (4.0, 4.1):
        response = admin_client.post("/api/v1/settings/prices", json={"name": "HH", "value": value})
        assert response.status_code == 200, response.text
    gas = _by_name(response.json()["reference_prices"])["Henry Hub Natural Gas"]
    assert (gas["value"], gas["set_by"]) == (4.1, "admin")
    rates = admin_client.post("/api/v1/settings/fx-rates", json={"name": "eur/usd", "value": 1.1}).json()["fx_rates"]
    assert _by_name(rates)["EUR/USD"]["value"] == 1.1
    assert _changes(admin_client) == [
        ("exchange rate", "EUR/USD", "", "1.1", "admin"),
        ("reference price", "Henry Hub Natural Gas", "4", "4.1", "admin"),
        ("reference price", "Henry Hub Natural Gas", "", "4", "admin"),
    ]


@pytest.mark.parametrize(
    "path,name,value",
    [("prices", "Coal", 9), ("prices", "WTI", 0), ("prices", "WTI", -1), ("fx-rates", "EURUSD", 1.1)],
)
def test_a_value_that_makes_no_sense_is_refused_and_not_recorded(admin_client, path, name, value):
    response = admin_client.post(f"/api/v1/settings/{path}", json={"name": name, "value": value})
    assert response.status_code == 400
    assert response.json()["detail"]
    assert _changes(admin_client) == []


def test_a_role_is_given_changed_and_taken_away(admin_client):
    for role in ("Sales", "Trader", "Trader", ""):
        response = admin_client.post("/api/v1/settings/people", json={"user_id": " new@example.com ", "role": role})
        assert response.status_code == 200, response.text
        roles = {person["user_id"]: person["role"] for person in response.json()}
        assert roles.get("new@example.com", "") == role
    # Giving the role someone already has changes nothing
    assert [change[2:4] for change in _changes(admin_client)] == [("Trader", ""), ("Sales", "Trader"), ("", "Sales")]


def test_a_new_role_applies_to_the_next_request(admin_client):
    reader = {"X-User-Id": "new@example.com"}
    assert admin_client.get("/api/v1/orders", headers=reader).status_code == 403
    admin_client.post("/api/v1/settings/people", json={"user_id": "new@example.com", "role": "Read_only"})
    assert admin_client.get("/api/v1/orders", headers=reader).status_code == 200


@pytest.mark.parametrize(
    "user_id,role,status",
    [
        ("admin", "Trader", 403),  # their own
        (" admin ", "", 403),
        ("ai-agent", "Trader", 403),
        ("ai-agent", "", 403),  # or it could then be given another
        ("trader1", "King", 400),
        ("  ", "Trader", 400),
    ],
)
def test_role_changes_that_are_refused(admin_client, user_id, role, status):
    before = admin_client.get("/api/v1/settings/people").json()
    response = admin_client.post("/api/v1/settings/people", json={"user_id": user_id, "role": role})
    assert response.status_code == status
    assert admin_client.get("/api/v1/settings/people").json() == before
    assert _changes(admin_client) == []


def test_a_change_that_cannot_be_recorded_is_not_made(admin_client, monkeypatch):
    def fail(*_args):
        raise RuntimeError("disk full")

    monkeypatch.setattr("hgraph_api.routers.settings.SettingsLog.recording", fail)
    with pytest.raises(RuntimeError, match="disk full"):
        admin_client.post("/api/v1/settings/people", json={"user_id": "trader1", "role": "Super User"})
    roles = {person["user_id"]: person["role"] for person in admin_client.get("/api/v1/settings/people").json()}
    assert roles["trader1"] == "Trader"


@pytest.mark.parametrize("enforce", ["true", "false"])
def test_an_ai_agent_changes_nothing_even_with_role_checks_off(make_client, monkeypatch, enforce):
    monkeypatch.setenv("API_ENFORCE_ENTITLEMENTS", enforce)
    for path, body in (("prices", {"name": "WTI", "value": 1}), ("people", {"user_id": "x", "role": "Trader"})):
        response = make_client().post(f"/api/v1/settings/{path}", json=body, headers={"X-User-Id": "ai-agent"})
        assert response.status_code == 403


@pytest.mark.parametrize("path", ["prices", "fx-rates", "people"])
def test_a_trader_changes_nothing(make_client, path):
    assert make_client().post(f"/api/v1/settings/{path}", json={}).status_code == 403


def test_a_trader_does_not_see_the_changes(make_client):
    assert make_client().get("/api/v1/settings/changes").status_code == 403


@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
def test_the_rules_cannot_be_changed(make_client, users, method):
    users(admin="Super User")
    assert make_client().request(method, "/api/v1/settings", headers=ADMIN).status_code == 403


def test_a_price_for_one_month_is_set_and_taken_away(admin_client):
    for month, value in (("January 2090", 4.0), ("2090-01", 4.5)):
        response = admin_client.post(
            "/api/v1/settings/month-prices", json={"name": "HH", "month": month, "value": value}
        )
        assert response.status_code == 200, response.text
    (price,) = response.json()["month_prices"]
    assert price.pop("updated_at")
    assert price == {
        "name": "Henry Hub Natural Gas",
        "month": "2090-01",
        "value": 4.5,
        "unit": "USD per MMBtu",
        "set_by": "admin",
    }
    # The price the credit check uses is another one
    assert _by_name(response.json()["reference_prices"])["Henry Hub Natural Gas"]["value"] is None

    for _ in range(2):  # the second time there is nothing to take away, and nothing to record
        response = admin_client.post(
            "/api/v1/settings/month-prices", json={"name": "HH", "month": "2090-01", "value": None}
        )
        assert response.json()["month_prices"] == []
    name = "Henry Hub Natural Gas 2090-01"
    assert _changes(admin_client) == [
        ("month price", name, "4.5", "", "admin"),
        ("month price", name, "4", "4.5", "admin"),
        ("month price", name, "", "4", "admin"),
    ]


@pytest.mark.parametrize(
    "name,month,value", [("HH", "Q1 2090", 4), ("HH", "soon", 4), ("Coal", "2090-01", 4), ("HH", "2090-01", 0)]
)
def test_a_month_price_that_makes_no_sense_is_refused(admin_client, name, month, value):
    response = admin_client.post("/api/v1/settings/month-prices", json={"name": name, "month": month, "value": value})
    assert response.status_code == 400
    assert _changes(admin_client) == []


@pytest.mark.parametrize("user", ["trader1", "ai-agent"])
def test_only_an_administrator_sets_a_month_price(make_client, user):
    body = {"name": "HH", "month": "2090-01", "value": 4}
    assert (
        make_client().post("/api/v1/settings/month-prices", json=body, headers={"X-User-Id": user}).status_code == 403
    )
