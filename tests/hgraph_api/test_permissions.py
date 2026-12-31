"""Who may do what through the API: roles, AI agents, and one person entering and filling an order."""

import pytest
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from hgraph_api.app import create_app
from hgraph_api.mcp_server import OmsApiError, OmsApiTools
from hgraph_api.middleware.auth import _WRITE_RULES, _required_actions
from hgraph_api.services.tokens import OIDC
from hgraph_entitlements.example_code import STATIC_ROLES
from tests.credit_lines import grant_credit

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


@pytest.fixture()
def start(tmp_path, monkeypatch, users):
    """Returns a function that starts the API with its default settings, or those given."""
    users(sales1="Sales", sales2="Sales", boss="Super User", viewer="Read_only", dev="Dev", agent2="AI Agent")
    monkeypatch.delenv("ORDER_ALLOW_SELF_FILL")
    grant_credit(str(tmp_path / "credit_data.db"))

    def _start(**env: str) -> TestClient:
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        app = create_app()
        app.state.db_dir = str(tmp_path)
        return TestClient(app)

    return _start


def _as(user):
    return {"X-User-Id": user}


def _enter(api, user="sales1", **overrides) -> str:
    response = api.post("/api/v1/orders", json={**_ORDER, **overrides}, headers=_as(user))
    assert response.status_code == 201, response.text
    return response.json()["order_id"]


def _accept(api, order_id, user="trader1"):
    return api.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"}, headers=_as(user))


def _amend(api, order_id, user, **changes):
    return api.patch(f"/api/v1/orders/{order_id}", json=changes, headers=_as(user))


def _fill(api, order_id, user="trader1", quantity="1000", price="3.5"):
    return api.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": quantity, "price": price}, headers=_as(user))


def _cancel(api, order_id, user):
    return api.post(f"/api/v1/orders/{order_id}/cancel", headers=_as(user))


def _propose(api, user="ai-agent") -> str:
    response = api.post("/api/v1/proposals", json={**_ORDER, "rationale": "as asked"}, headers=_as(user))
    assert response.status_code == 201, response.text
    return response.json()["proposal_id"]


def _refused(response, detail, status=403):
    assert (response.status_code, detail in response.json()["detail"]) == (status, True), response.text


# ---------- AI agents ----------


@pytest.mark.parametrize("enforce", ["true", "false"])
def test_an_agent_can_only_read_and_draft_whatever_the_settings(start, enforce):
    with start(API_ENFORCE_ENTITLEMENTS=enforce, ORDER_ALLOW_SELF_FILL="true") as api:
        pending, working = _enter(api), _enter(api)
        assert _accept(api, working).status_code == 200
        proposal = _propose(api)

        attempts = [
            api.post("/api/v1/orders", json=_ORDER, headers=_as("ai-agent")),
            _accept(api, pending, "ai-agent"),
            _amend(api, pending, "ai-agent", quantity="5"),
            _amend(api, pending, "ai-agent", status="Rejected"),
            _amend(api, working, "ai-agent", status="Filled"),
            _fill(api, working, "ai-agent"),
            _cancel(api, pending, "ai-agent"),
            # Another agent confirming it is still not a person
            api.post(f"/api/v1/proposals/{proposal}/confirm", headers=_as("agent2")),
            api.post(f"/api/v1/proposals/{proposal}/dismiss", headers=_as("agent2")),
            api.post(f"/api/v1/overrides/{pending}/approve", json={}, headers=_as("ai-agent")),
            api.post(f"/api/v1/overrides/{pending}/decline", json={}, headers=_as("ai-agent")),
            api.post(f"/api/v1/overrides/{pending}/request-extension", json={}, headers=_as("ai-agent")),
            api.post(f"/api/v1/overrides/{pending}/approve-extension", json={}, headers=_as("ai-agent")),
            api.post(f"/api/v1/overrides/{pending}/decline-extension", json={}, headers=_as("ai-agent")),
        ]
        for response in attempts:
            _refused(response, "is an AI agent")

        assert len(api.get("/api/v1/orders", headers=_as("ai-agent")).json()) == 2
        assert api.get(f"/api/v1/proposals/{proposal}", headers=_as("ai-agent")).json()["status"] == "Proposed"


@pytest.mark.parametrize("enforce", ["true", "false"])
def test_the_engine_refuses_an_agent_that_gets_past_the_middleware(start, monkeypatch, enforce):
    monkeypatch.setattr("hgraph_api.middleware.auth._refusal", lambda *args, **kwargs: "")
    with start(API_ENFORCE_ENTITLEMENTS=enforce) as api:
        _refused(api.post("/api/v1/orders", json=_ORDER, headers=_as("ai-agent")), "is an AI agent")
        _refused(_cancel(api, _enter(api), "ai-agent"), "is an AI agent")


def test_an_agent_stays_an_agent_whatever_else_its_role_allows(start, monkeypatch):
    monkeypatch.setitem(STATIC_ROLES, "AI Agent", STATIC_ROLES["AI Agent"] | {"place_order", "execute_trade"})
    with start() as api:
        _refused(api.post("/api/v1/orders", json=_ORDER, headers=_as("ai-agent")), "is an AI agent")


def test_mcp_tools_need_the_agent_role(start):
    with start(API_ENFORCE_ENTITLEMENTS="false") as api:
        api.headers.update(_as("trader1"))
        with pytest.raises(OmsApiError, match='hgraph-tools entitlements update trader1 "AI Agent"'):
            OmsApiTools(api).list_orders()
        api.headers.update(_as("ai-agent"))
        assert OmsApiTools(api).list_orders() == []


# ---------- roles ----------


def test_sales_enters_and_a_trader_fills(start):
    with start() as api:
        order_id = _enter(api, "sales1")
        _refused(_accept(api, order_id, "sales1"), "lacks permission 'execute_trade'")
        assert _accept(api, order_id, "trader1").status_code == 200
        _refused(_fill(api, order_id, "sales1"), "lacks permission 'execute_trade'")
        assert _fill(api, order_id, "trader1").json()["status"] == "Partially Filled"


def test_sales_can_confirm_a_proposal(start):
    with start() as api:
        confirmed = api.post(f"/api/v1/proposals/{_propose(api)}/confirm", headers=_as("sales1"))
        assert (confirmed.status_code, confirmed.json()["created_by"]) == (201, "sales1")


def test_sales_can_only_change_the_orders_they_entered(start):
    with start() as api:
        order_id = _enter(api, "sales1")
        _refused(_amend(api, order_id, "sales2", quantity="5000"), "Only a trader or whoever entered")
        _refused(_cancel(api, order_id, "sales2"), "Only a trader or whoever entered")
        assert _amend(api, order_id, "sales1", quantity="5000").status_code == 200
        assert _amend(api, order_id, "trader1", quantity="4000").status_code == 200
        assert _cancel(api, order_id, "sales1").json()["status"] == "Cancelled"
        assert _cancel(api, _enter(api, "sales1"), "trader1").json()["status"] == "Cancelled"


@pytest.mark.parametrize("user", ["viewer", "dev", "stranger"])
def test_other_users_cannot_enter_or_decide(start, user):
    with start() as api:
        order_id, proposal = _enter(api), _propose(api)
        _refused(api.post("/api/v1/orders", json=_ORDER, headers=_as(user)), "lacks permission 'place_order'")
        _refused(_accept(api, order_id, user), "lacks permission")
        _refused(_cancel(api, order_id, user), "lacks permission")
        _refused(api.post(f"/api/v1/proposals/{proposal}/confirm", headers=_as(user)), "lacks permission")
        _refused(api.post("/api/v1/proposals", json=_ORDER, headers=_as(user)), "lacks permission")


_DATA = ("orders", "trades", "proposals", "credit/limits", "credit/utilizations", "parties/entities", "portfolios")


def test_reading_needs_a_role_that_may_view_data(start):
    with start() as api:
        for path in _DATA:
            assert api.get(f"/api/v1/{path}", headers=_as("viewer")).status_code == 200, path
            _refused(api.get(f"/api/v1/{path}", headers=_as("dev")), "'view_data'")
            _refused(api.get(f"/api/v1/{path}", headers=_as("stranger")), "have not been given a role")
            assert api.get(f"/api/v1/{path}").status_code == 401
        # Anyone can find out who the API takes them to be
        me = api.get("/api/v1/me", headers=_as("stranger")).json()
        assert (me["role"], me["allowed_actions"], me["self_fill_allowed"]) == (None, [], False)


@pytest.mark.parametrize("path", ["/ws/orders", "/ws/credit"])
def test_live_feeds_need_a_role_that_may_view_data(start, path):
    class _TokenIsTheUser:
        def verify(self, token):
            return token

    with start() as api:
        api.app.state.auth_mode, api.app.state.token_verifier = OIDC, _TokenIsTheUser()
        for user in ("dev", "stranger"):
            with pytest.raises(WebSocketDisconnect):
                with api.websocket_connect(path, headers={"Authorization": f"Bearer {user}"}):
                    pass
        if path == "/ws/orders":
            with api.websocket_connect(path, headers={"Authorization": "Bearer viewer"}) as ws:
                assert ws.receive_json()["type"] == "orders.snapshot"
                ws.send_text("close")


def test_the_request_is_denied_if_roles_cannot_be_read(start, monkeypatch):
    def _boom(user_id):
        raise RuntimeError("entitlements db unavailable")

    monkeypatch.setattr("hgraph_entitlements.checker.get_user_actions", _boom)
    with start() as api:
        _refused(api.post("/api/v1/orders", json=_ORDER, headers=_as("trader1")), "request denied", 503)
        _refused(api.get("/api/v1/orders", headers=_as("trader1")), "request denied", 503)
    # Even with entitlements off, a caller who might be an agent must not get through
    with start(API_ENFORCE_ENTITLEMENTS="false") as api:
        _refused(api.post("/api/v1/orders", json=_ORDER, headers=_as("trader1")), "request denied", 503)


def test_the_engine_checks_roles_behind_the_middleware(start, monkeypatch):
    monkeypatch.setattr("hgraph_api.middleware.auth._refusal", lambda *args, **kwargs: "")
    with start() as api:
        _refused(api.post("/api/v1/orders", json=_ORDER, headers=_as("stranger")), "lacks permission")


def test_every_write_endpoint_has_a_rule():
    def routes(router):
        for route in router.routes:
            nested = getattr(route, "original_router", None)
            if nested is not None:
                yield from routes(nested)
            elif isinstance(route, APIRoute):
                yield route

    writes = {(m, r.path.replace("{", "").replace("}", "")) for r in routes(create_app()) for m in r.methods - {"GET"}}
    assert len(writes) >= len(_WRITE_RULES)
    assert [w for w in writes if _required_actions("anybody", *w) is None] == []
    assert _required_actions("anybody", "DELETE", "/api/v1/orders/O1") is None


# ---------- entering and filling ----------


@pytest.mark.parametrize("enforce", ["true", "false"])
def test_whoever_entered_or_amended_an_order_cannot_fill_it(start, enforce):
    detail = "must be filled by someone other than whoever entered or amended it"
    with start(API_ENFORCE_ENTITLEMENTS=enforce) as api:
        entered = _enter(api, "boss")
        assert _accept(api, entered, "boss").status_code == 200
        _refused(_fill(api, entered, "boss"), detail)
        _refused(_amend(api, entered, "boss", status="Filled"), detail)

        # Amending someone else's order would otherwise be a way round it
        assert _amend(api, entered, "trader1", quantity="9000").json()["entered_by"] == ["boss", "trader1"]
        _refused(_fill(api, entered, "trader1"), detail)
        assert _fill(api, entered, "trader2").status_code == 200


def test_a_restart_remembers_who_amended_an_order(start):
    with start() as api:
        order_id = _enter(api, "sales1")
        _accept(api, order_id)
        _amend(api, order_id, "trader1", quantity="9000")
    with start() as api:
        _refused(_fill(api, order_id, "trader1"), "someone other than")


def test_a_small_desk_can_allow_one_person_to_do_both(start):
    with start(ORDER_ALLOW_SELF_FILL="true") as api:
        order_id = _enter(api, "trader1")
        _accept(api, order_id, "trader1")
        assert _fill(api, order_id, "trader1").status_code == 200
        assert api.get("/api/v1/me", headers=_as("trader1")).json()["self_fill_allowed"] is True


# ---------- fill price ----------


@pytest.mark.parametrize("side,better,worse", [("Buy", "3.4", "3.51"), ("Sell", "3.6", "3.49")])
def test_a_fill_worse_than_the_limit_is_refused(start, side, better, worse):
    with start() as api:
        order_id = _enter(api, side=side)
        _accept(api, order_id)
        _refused(_fill(api, order_id, price=worse), "worse than the order's limit", 422)
        assert _fill(api, order_id, price="3.5").status_code == 200
        assert _fill(api, order_id, price=better).status_code == 200
        # If the desk agreed to the worse price, amending the limit first puts that on record
        assert _amend(api, order_id, "trader2", price=worse).status_code == 200
        assert _fill(api, order_id, price=worse).status_code == 200


# ---------- settings ----------


@pytest.mark.parametrize("value,expected", [("", True), ("true", True), ("OFF", False), ("0", False)])
def test_entitlements_are_on_unless_switched_off(monkeypatch, value, expected):
    monkeypatch.setenv("API_ENFORCE_ENTITLEMENTS", value)
    assert create_app().state.enforce_entitlements is expected


def test_a_setting_that_makes_no_sense_stops_the_start(monkeypatch):
    monkeypatch.setenv("API_ENFORCE_ENTITLEMENTS", "flase")
    with pytest.raises(RuntimeError, match="must be true or false"):
        create_app()


# ---------- correcting and cancelling trades ----------


def _trade(api, user="sales1", filler="trader1") -> str:
    order_id = _enter(api, user, book="B1")
    assert _accept(api, order_id, filler).status_code == 200
    assert _fill(api, order_id, filler).status_code == 200
    return api.get(f"/api/v1/orders/{order_id}/trades", headers=_as("viewer")).json()[0]["trade_id"]


def _change(api, trade_id, action, user, **body):
    return api.post(f"/api/v1/trades/{trade_id}/{action}", json={"reason": "typo", **body}, headers=_as(user))


def test_a_trader_corrects_then_cancels_a_trade(start):
    with start() as api:
        trade_id = _trade(api)
        corrected = _change(api, trade_id, "correct", "trader1", quantity="600", price="3.4", book=" B2 ")
        assert corrected.status_code == 200, corrected.text
        seen = {k: corrected.json()[k] for k in ("quantity", "price", "version", "cancelled", "changed_by", "status")}
        assert seen == {
            "quantity": "600",
            "price": "3.4",
            "version": 2,
            "cancelled": False,
            "changed_by": "trader1",
            "status": "Booked",
        }
        order = api.get(f"/api/v1/orders/{corrected.json()['order_id']}", headers=_as("viewer")).json()
        assert (order["status"], order["filled_quantity"]) == ("Partially Filled", "600")

        assert _change(api, trade_id, "cancel", "trader2").json()["cancelled"] is True
        _refused(_change(api, trade_id, "cancel", "trader2"), "it has been cancelled", 409)
        history = api.get(f"/api/v1/trades/{trade_id}/history", headers=_as("viewer")).json()
        assert [(t["version"], t["book"], t["changed_by"]) for t in history] == [
            (1, "B1", ""),
            (2, "B2", "trader1"),
            (3, "B2", "trader2"),
        ]
        assert len(api.get("/api/v1/trades", headers=_as("viewer")).json()) == 1


@pytest.mark.parametrize("action,body", [("correct", {"price": "3.4"}), ("cancel", {})])
def test_who_cannot_change_a_trade(start, action, body):
    with start() as api:
        trade_id = _trade(api)
        for user in ("sales2", "viewer", "dev"):
            _refused(_change(api, trade_id, action, user, **body), "lacks permission 'correct_trade'")
        _refused(_change(api, "ORD-0-F1", action, "trader1", **body), "not found", 404)
        _refused(_change(api, trade_id, action, "trader1", **body, reason=" "), "A reason is required", 422)
        _refused(_change(api, _trade(api, "boss"), action, "boss", **body), "someone other than whoever entered")


@pytest.mark.parametrize("enforce", ["true", "false"])
@pytest.mark.parametrize("action,body", [("correct", {"price": "3.4"}), ("cancel", {})])
def test_an_agent_can_never_change_a_trade(start, monkeypatch, enforce, action, body):
    monkeypatch.setitem(STATIC_ROLES, "AI Agent", STATIC_ROLES["AI Agent"] | {"correct_trade"})
    with start(API_ENFORCE_ENTITLEMENTS=enforce, ORDER_ALLOW_SELF_FILL="true") as api:
        trade_id = _trade(api)
        _refused(_change(api, trade_id, action, "agent2", **body), "is an AI agent")
        monkeypatch.setattr("hgraph_api.middleware.auth._refusal", lambda *_, **__: "")  # and the engine refuses it too
        _refused(_change(api, trade_id, action, "agent2", **body), "is an AI agent")


def test_who_can_send_a_refused_trade_again(start, users):
    users(support="Production Support", middle="Middle Office Manager")
    with start(TRADE_RESEND_ALLOWED="true") as api:
        trade_id = _trade(api)
        for user in ("sales1", "trader1", "viewer", "dev"):
            _refused(_change(api, trade_id, "resend", user, not_in_etrm=True), "lacks permission 'resend_trade'")
        for user in ("support", "middle", "boss"):  # allowed to ask, but nothing here is sent anywhere
            _refused(_change(api, trade_id, "resend", user, not_in_etrm=True), "not being sent anywhere", 409)

        for path in ("", f"/{trade_id}/history", f"/{trade_id}/resends"):
            assert api.get(f"/api/v1/trades{path}", headers=_as("support")).status_code == 200
        for path in ("orders", "positions", "credit/limits"):
            _refused(api.get(f"/api/v1/{path}", headers=_as("support")), "lacks permission")


@pytest.mark.parametrize("enforce", ["true", "false"])
def test_an_agent_can_never_send_a_trade_again(start, monkeypatch, enforce):
    monkeypatch.setitem(STATIC_ROLES, "AI Agent", STATIC_ROLES["AI Agent"] | {"resend_trade"})
    with start(API_ENFORCE_ENTITLEMENTS=enforce, TRADE_RESEND_ALLOWED="true") as api:
        _refused(_change(api, _trade(api), "resend", "agent2", not_in_etrm=True), "is an AI agent")


def test_a_corrected_price_worse_than_the_limit_is_refused(start):
    with start() as api:
        _refused(_change(api, _trade(api), "correct", "trader1", price="3.6"), "worse than the order's limit", 422)
