"""Traders are not shown credit, whichever way they ask the API."""

import json

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from hgraph_api.app import create_app
from hgraph_api.services.credit_visibility import CREDIT_IS_HIDDEN, hides_credit, without_credit_figures
from hgraph_entitlements.example_code import STATIC_ROLES
from hgraph_sign_in import TokenVerifier
from tests.credit_lines import grant_credit

_ROLES = {
    "sales1": "Sales",
    "trader1": "Trader",
    "trader2": "Trader",
    "admin": "Super User",
    "credit1": "Credit Manager",
}
_LIMIT = "123,456,789"
_ORDER = {
    "instrument": "Henry Hub Natural Gas",
    "side": "Buy",
    "quantity": "10000",
    "unit": "MMBtu",
    "price": "3.5",
    "counterparty": "ACME",
    "delivery_period": "January 2027",
    "order_type": "Limit",
}
_TOO_LARGE = {**_ORDER, "quantity": "90000000"}


@pytest.fixture
def api(tmp_path, monkeypatch):
    """The API as people sign in to it; the token is the user ID."""
    for module in ("example_code", "checker"):
        monkeypatch.setattr(f"hgraph_entitlements.{module}.get_user_role", lambda conn, user_id: _ROLES.get(user_id))
    settings = {
        "AUTH_MODE": "oidc",
        "OIDC_ISSUER": "https://idp.example.test",
        "OIDC_AUDIENCE": "oms-api",
        "API_DB_DIR": str(tmp_path),
        "ENTITLEMENTS_DB_PATH": str(tmp_path / "entitlements.db"),
        "CREDIT_LIMIT_EXTENSIONS": "true",
        "CREDIT_SYSTEM_KAFKA_TOPIC": "credit",
    }
    for name, value in settings.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(TokenVerifier, "verify", lambda self, token: token)
    grant_credit(str(tmp_path / "credit_data.db"), amount=123_456_789.0)
    app = create_app()
    app.state.credit_sender = lambda *message: None
    with TestClient(app) as client:
        yield client


def _as(user):
    return {"Authorization": f"Bearer {user}"}


def _orders(api, user):
    with api.websocket_connect("/ws/orders", subprotocols=["bearer", user]) as ws:
        live = ws.receive_json()["data"]
    assert live == api.get("/api/v1/orders", headers=_as(user)).json()
    return live


@pytest.mark.parametrize("path", ["limits", "limits/ACME/Bilateral", "utilizations", "utilizations/ACME", "check"])
def test_a_trader_cannot_read_credit(api, path):
    refused = api.get(f"/api/v1/credit/{path}", headers=_as("trader1"))
    assert (refused.status_code, refused.json()["detail"]) == (403, CREDIT_IS_HIDDEN)
    assert api.get(f"/api/v1/credit/{path}", headers=_as("sales1")).status_code != 403


def test_a_trader_cannot_follow_credit(api):
    with pytest.raises(WebSocketDisconnect):
        with api.websocket_connect("/ws/credit", subprotocols=["bearer", "trader1"]):
            pass
    with api.websocket_connect("/ws/credit", subprotocols=["bearer", "credit1"]) as ws:
        assert ws.receive_json()["data"][0]["limit_amount"] == 123_456_789.0


def test_a_trader_is_told_an_order_waits_for_credit_but_not_the_figures(api):
    held = api.post("/api/v1/orders", json=_TOO_LARGE, headers=_as("sales1")).json()
    assert _LIMIT in held["credit_hold"]
    order_id = held["order_id"]
    asked = {"reason": "A good customer"}
    answer = api.post(f"/api/v1/overrides/{order_id}/request-extension", json=asked, headers=_as("sales1"))
    assert answer.status_code == 200, answer.text

    (theirs,), (sales,) = _orders(api, "trader1"), _orders(api, "sales1")
    assert theirs["credit_hold"] and _LIMIT not in json.dumps(theirs)
    assert sales["credit_extension"]["current_limit"] == 123_456_789.0
    extension = theirs["credit_extension"]
    assert (extension["status"], extension["current_limit"], extension["requested_limit"]) == ("Requested", None, None)
    assert "123456789" not in json.dumps(theirs)
    assert api.get(f"/api/v1/orders/{order_id}", headers=_as("trader1")).json() == theirs
    assert api.get("/api/v1/overrides", headers=_as("trader1")).json()["messages"] == []
    assert api.get("/api/v1/overrides", headers=_as("sales1")).json()["messages"]

    refused = api.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"}, headers=_as("trader1"))
    assert refused.status_code == 422
    assert "credit" in refused.text and _LIMIT not in refused.text


def test_whoever_enters_an_order_is_told_why_it_is_held(api):
    api.post("/api/v1/orders", json=_TOO_LARGE, headers=_as("trader1"))
    assert _LIMIT in _orders(api, "trader1")[0]["credit_hold"]
    assert _LIMIT not in _orders(api, "trader2")[0]["credit_hold"]
    assert _LIMIT in _orders(api, "admin")[0]["credit_hold"]


@pytest.mark.parametrize(
    "reason,shown",
    [
        (
            "Order exposure 1,500 USD would breach credit limit for BANK2: 900 of 1,000.5 USD already committed",
            "Order exposure [hidden] USD would breach credit limit for BANK2: [hidden] of [hidden] USD already committed",
        ),
        ("The credit limit for ACME-1 expired on 2026-12-01", "The credit limit for ACME-1 expired on 2026-12-01"),
        ("Price 3.5 is off the market", "Price 3.5 is off the market"),
    ],
)
def test_only_figures_about_credit_are_hidden(reason, shown):
    assert without_credit_figures(reason) == shown


def test_which_roles_are_not_shown_credit():
    assert {role for role, actions in STATIC_ROLES.items() if hides_credit(actions)} == {"Trader", "Trading Manager"}
