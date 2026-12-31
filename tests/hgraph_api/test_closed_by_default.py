"""Nothing is reached without signing in, and without sign-in nothing but this computer is answered.

These tests find the endpoints themselves, so a new one is checked without anybody having to remember.
"""

import re

import pytest
from fastapi.routing import APIRoute, APIWebSocketRoute, iter_route_contexts
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

import cli
from hgraph_api.app import create_app
from hgraph_api.middleware.local_only import check_exposure
from hgraph_sign_in import TokenVerifier

# Adding to this opens the platform to anyone: only for something that says nothing about the business
OPEN = {"/api/v1/health", "/api/v1/health/live"}
OWN_CHECK = {"/metrics"}  # needs a token of its own, and is off without one
NEEDS_NO_ROLE = {"/api/v1/me", "/api/v1/entitlements/"}


@pytest.fixture
def signed_in_api(tmp_path, monkeypatch):
    for name in ("API_DB_DIR", "ENTITLEMENTS_DB_PATH"):
        monkeypatch.setenv(name, str(tmp_path / ("entitlements.db" if "ENT" in name else "")))
    monkeypatch.setenv("AUTH_MODE", "oidc")
    monkeypatch.setenv("OIDC_ISSUER", "https://idp.example.test")
    monkeypatch.setenv("OIDC_AUDIENCE", "oms-api")
    monkeypatch.setenv("METRICS_TOKEN", "a-token")
    monkeypatch.setattr(TokenVerifier, "verify", lambda self, token: token)  # the token is the user ID
    return TestClient(create_app(), raise_server_exceptions=False)


def _routes(client, kind):
    routes = list(iter_route_contexts(client.app.routes))
    known = (APIRoute, APIWebSocketRoute)
    assert [route for route in routes if not isinstance(route.original_route, known)] == [], "This cannot check those"
    return [route for route in routes if isinstance(route.original_route, kind)]


def _endpoints(client):
    """Every method and path the API answers, with an address for it."""
    found = [
        (method, re.sub(r"{[^}]+}", "x", route.path), route.path)
        for route in _routes(client, APIRoute)
        for method in route.methods
    ]
    assert len(found) > 40
    return found


def test_every_endpoint_needs_sign_in(signed_in_api):
    answered = {
        path
        for method, address, path in _endpoints(signed_in_api)
        if signed_in_api.request(method, address, headers={"X-User-Id": "admin"}).status_code != 401
    }
    assert answered == OPEN


def test_metrics_are_not_open_to_people(signed_in_api):
    paths = {path for _method, _address, path in _endpoints(signed_in_api)}
    assert OWN_CHECK <= paths
    for path in OWN_CHECK:
        assert signed_in_api.get(path, headers={"Authorization": "Bearer somebody"}).status_code == 401


def test_every_endpoint_needs_a_role(signed_in_api):
    """Being one of the company's people is not enough."""
    somebody = {"Authorization": "Bearer somebody"}
    allowed = {
        path
        for method, address, path in _endpoints(signed_in_api)
        if path not in OPEN | OWN_CHECK and signed_in_api.request(method, address, headers=somebody).status_code != 403
    }
    # The engine checks a decision on an override against the approvals this deployment needs: see test_overrides.py
    decisions = {path for path in allowed if path.startswith("/api/v1/overrides/{") and "request" not in path}
    assert allowed - decisions == NEEDS_NO_ROLE


def test_every_websocket_needs_sign_in(signed_in_api):
    paths = [route.path for route in _routes(signed_in_api, APIWebSocketRoute)]
    assert paths
    for path in paths:
        for protocols in (None, ["bearer", "somebody"]):  # nobody, and somebody without a role
            with pytest.raises(WebSocketDisconnect):
                with signed_in_api.websocket_connect(path, subprotocols=protocols):
                    pass


def test_nobody_reads_another_persons_role(signed_in_api):
    somebody = {"Authorization": "Bearer somebody"}
    assert signed_in_api.get("/api/v1/entitlements/somebody", headers=somebody).status_code == 404  # has none
    assert signed_in_api.get("/api/v1/entitlements/admin", headers=somebody).status_code == 403
    assert signed_in_api.get("/api/v1/entitlements/admin/check/execute_trade", headers=somebody).status_code == 403


def test_the_api_does_not_describe_itself_to_strangers(signed_in_api):
    for path in ("/docs", "/redoc", "/openapi.json"):
        assert signed_in_api.get(path).status_code == 404


def test_roles_cannot_be_switched_off_where_people_sign_in(signed_in_api, monkeypatch):
    monkeypatch.setenv("API_ENFORCE_ENTITLEMENTS", "false")
    with pytest.raises(RuntimeError, match="only for local demos"):
        create_app()


@pytest.fixture
def open_api(tmp_path, monkeypatch):
    """Without sign-in, called from a given computer."""
    monkeypatch.setenv("API_DB_DIR", str(tmp_path))
    monkeypatch.setenv("AUTH_MODE", "header")
    monkeypatch.delenv("LOCAL_DEMO", raising=False)

    def call_from(computer, address="http://localhost:8000"):
        return TestClient(create_app(), base_url=address, client=(computer, 50000))

    return call_from


@pytest.mark.parametrize("computer,status", [("127.0.0.1", 200), ("::1", 200), ("192.168.1.20", 403), ("8.8.8.8", 403)])
def test_without_sign_in_only_this_computer_is_answered(open_api, computer, status):
    assert open_api(computer).get("/api/v1/health/live").status_code == status


def test_a_local_demo_in_a_container_is_answered(open_api, monkeypatch):
    monkeypatch.setenv("LOCAL_DEMO", "true")
    assert open_api("172.17.0.1").get("/api/v1/health/live").status_code == 200
    assert open_api("172.17.0.1", "http://api:8000").get("/api/v1/health/live").status_code == 200


@pytest.mark.parametrize("demo", ["", "true"])
def test_a_web_site_open_in_the_same_browser_is_refused(open_api, monkeypatch, demo):
    monkeypatch.setenv("LOCAL_DEMO", demo)
    assert open_api("127.0.0.1", "http://evil.example:8000").get("/api/v1/health/live").status_code == 403
    here = open_api("127.0.0.1")
    assert here.get("/api/v1/health/live", headers={"Origin": "https://evil.example"}).status_code == 403
    assert here.get("/api/v1/health/live", headers={"Origin": "http://localhost:5173"}).status_code == 200
    with pytest.raises(WebSocketDisconnect):
        with here.websocket_connect("/ws/credit", headers={"Origin": "https://evil.example"}):
            pass


@pytest.mark.parametrize(
    "mode,demo,host,allowed",
    [
        ("", "", "127.0.0.1", True),
        ("", "", "localhost", True),
        ("", "", "0.0.0.0", False),
        ("header", "", "0.0.0.0", False),
        ("header", "", "192.168.1.20", False),
        ("header", "true", "0.0.0.0", True),
        ("oidc", "", "0.0.0.0", True),
    ],
)
def test_it_does_not_listen_to_others_without_sign_in(signed_in_api, monkeypatch, mode, demo, host, allowed):
    monkeypatch.setenv("AUTH_MODE", mode)
    monkeypatch.setenv("LOCAL_DEMO", demo)
    if allowed:
        check_exposure(host)
    else:
        with pytest.raises(RuntimeError, match="AUTH_MODE=oidc"):
            check_exposure(host)


def test_serve_refuses_to_start_open_to_others(monkeypatch, capsys):
    monkeypatch.setenv("AUTH_MODE", "")
    monkeypatch.setenv("LOCAL_DEMO", "")
    monkeypatch.setattr("hgraph_api.config.api_config", {"API_HOST": "0.0.0.0", "API_PORT": "0", "API_DB_DIR": "."})
    monkeypatch.setattr("uvicorn.run", lambda *args, **kwargs: pytest.fail("It started"))
    assert cli._run_serve(type("Options", (), {"host": None, "port": None, "db_dir": None, "reload": False})) == 1
    assert "docs/sign-in.md" in capsys.readouterr().err
