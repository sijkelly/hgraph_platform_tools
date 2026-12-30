"""Tests for the health, status and metrics endpoints."""

import json
import queue
import threading
import time
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from hgraph_api import app as app_module
from hgraph_api.app import create_app
from hgraph_api.services import monitoring
from hgraph_api.services.monitoring import Check, Figures, attention, health_monitor, render_metrics
from hgraph_oms.db import close_databases
from tests.credit_lines import grant_credit

HEADERS = {"X-User-Id": "trader1"}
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


@pytest.fixture(params=["sqlite", "postgres"])
def database(request, monkeypatch, users):
    """Which database the API runs on. Returns the PostgreSQL URL, or an empty string."""
    monkeypatch.delenv("DATABASE_URL", raising=False)
    if request.param == "sqlite":
        return ""
    url, schemas = request.getfixturevalue("postgres_schemas")
    monkeypatch.setenv("DATABASE_URL", url)
    monkeypatch.setenv("DATABASE_SCHEMA", schemas[0])
    users(trader1="Trader")  # entitlements are in the same database
    return url


@pytest.fixture
def make_client(tmp_path, monkeypatch):
    monkeypatch.setenv("API_DB_DIR", str(tmp_path))
    monkeypatch.setattr(monitoring, "_REUSE", 0.0)
    monkeypatch.setattr(app_module, "_ENGINE_CHECK_INTERVAL", 60.0)

    def make(**state) -> TestClient:
        app = create_app()
        for name, value in state.items():
            setattr(app.state, name, value)
        return TestClient(app)

    yield make
    close_databases()


def _filled_order(client) -> None:
    app = client.app
    grant_credit(monitoring.order_db_target(app, app.state.db_dir, "credit_data.db"))
    order_id = client.post("/api/v1/orders", json=_ORDER, headers=HEADERS).json()["order_id"]
    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"}, headers=HEADERS)
    fill = {"quantity": "10000", "price": "3.5"}
    assert client.post(f"/api/v1/orders/{order_id}/fills", json=fill, headers=HEADERS).status_code == 200


# ---------------------------------------------------------------------------
# Is it working?
# ---------------------------------------------------------------------------


def test_healthy(database, make_client):
    with make_client() as client:
        response = client.get("/api/v1/health")
        assert (response.status_code, response.json()["status"]) == (200, "ok")
        assert client.get("/api/v1/status", headers=HEADERS).json()["status"] == "ok"


def test_a_stopped_engine_fails(database, make_client):
    with make_client() as client:
        client.app.state.order_engine.stop()
        response = client.get("/api/v1/health")
        assert response.status_code == 503
        assert response.json()["checks"] == {"order_engine": "failing", "database": "ok"}
        assert client.get("/api/v1/health/live").status_code == 200


def test_an_engine_that_does_not_answer_fails(make_client):
    with make_client() as client:
        release = threading.Event()
        engine = client.app.state.order_engine
        grant_credit(monitoring.order_db_target(client.app, client.app.state.db_dir, "credit_data.db"))
        engine.add_listener(lambda _orders: release.wait(10))  # holds up the graph thread
        entering = threading.Thread(
            target=client.post, args=("/api/v1/orders",), kwargs={"json": _ORDER, "headers": HEADERS}
        )
        entering.start()
        try:
            deadline = time.monotonic() + 5
            while engine.ping(timeout=0.2) and time.monotonic() < deadline:
                pass
            checks = {check.name: check for check in health_monitor(client.app).checks()}
            assert checks["order_engine"].detail == "It is running but not answering"
        finally:
            release.set()
            entering.join()


@pytest.mark.parametrize("damage", ["missing", "empty", "locked"])
def test_an_unusable_database_fails(tmp_path, make_client, damage):
    import sqlite3

    with make_client() as client:
        path = tmp_path / "order_events.db"
        if damage == "locked":
            other = sqlite3.connect(path, isolation_level=None)
            other.execute("BEGIN IMMEDIATE")
        else:
            for file in tmp_path.glob("order_events.db*"):
                file.unlink()
            if damage == "empty":
                sqlite3.connect(path).close()
                path.touch()
        response = client.get("/api/v1/health")
        assert response.status_code == 503
        assert response.json()["checks"] == {"order_engine": "ok", "database": "failing"}
        if damage == "locked":
            other.close()
        assert damage != "missing" or not path.exists()  # looking must not create it


def test_a_check_that_hangs_does_not_hang_the_answer(make_client, monkeypatch):
    release = threading.Event()
    monkeypatch.setattr(monitoring, "_CHECK_TIMEOUT", 0.2)

    def hangs(_app) -> Check:
        release.wait(10)
        return Check("database", True)

    client = make_client()
    monitor = health_monitor(client.app)
    monitor._CHECKS = (("order_engine", lambda _app: Check("order_engine", True)), ("database", hangs))
    try:
        started = time.monotonic()
        for _ in range(3):  # later callers wait for the same run rather than starting more
            assert [check.ok for check in monitor.checks()] == [True, False]
        assert time.monotonic() - started < 2
    finally:
        release.set()
        monitor.close()


def test_the_engine_is_restarted_if_postgres_drops_its_lock(database, make_client, monkeypatch):
    if not database:
        pytest.skip("SQLite has no lock to lose")
    import psycopg

    monkeypatch.setattr(app_module, "_ENGINE_CHECK_INTERVAL", 0.5)
    with make_client() as client:
        _filled_order(client)
        before = client.app.state.order_engine
        pid = next(iter(before._db._locks.values())).info.backend_pid
        with psycopg.connect(database, autocommit=True) as admin:
            admin.execute("SELECT pg_terminate_backend(%s)", (pid,))
        assert not before.holds_lock()
        deadline = time.monotonic() + 10
        while client.app.state.order_engine is before and time.monotonic() < deadline:
            time.sleep(0.05)
        after = client.app.state.order_engine
        assert after is not before and after.holds_lock()
        assert [order.status.value for order in after.orders()] == ["Filled"]


# ---------------------------------------------------------------------------
# Who may see what
# ---------------------------------------------------------------------------


def test_health_does_not_say_why_to_just_anyone(make_client):
    with make_client() as client:
        client.app.state.order_engine.stop()
        assert "running" not in client.get("/api/v1/health").text
        checks = client.get("/api/v1/status", headers=HEADERS).json()["checks"]
        assert "not running" in checks[0]["detail"]


@pytest.mark.parametrize("role,expected", [("Production Support", 200), ("Read_only", 200), ("Dev", 403)])
def test_status_needs_a_role(make_client, users, role, expected):
    users(someone=role)
    with make_client() as client:
        assert client.get("/api/v1/status", headers={"X-User-Id": "someone"}).status_code == expected
        assert client.get("/api/v1/status").status_code == 401


@pytest.mark.parametrize(
    "configured,sent,expected",
    [
        ("", "", 404),
        ("", "Bearer ", 404),
        ("s3cret", "", 401),
        ("s3cret", "Bearer wrong", 401),
        ("s3cret", "Bearer s3cret", 200),
    ],
)
def test_metrics_need_their_token(make_client, monkeypatch, configured, sent, expected):
    monkeypatch.setenv("METRICS_TOKEN", configured)
    with make_client() as client:
        assert client.get("/metrics", headers={"Authorization": sent}).status_code == expected


# ---------------------------------------------------------------------------
# Is anything stuck?
# ---------------------------------------------------------------------------


def test_a_trade_the_etrm_does_not_take_shows_up(database, make_client, monkeypatch):
    def broker_is_down(_topic, _key, _message) -> None:
        raise ConnectionError("no broker")

    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "trades")
    monkeypatch.setenv("METRICS_TOKEN", "s3cret")
    monkeypatch.setattr(monitoring, "_WAITING_TOO_LONG", 0)
    with make_client(trade_sender=broker_is_down) as client:
        _filled_order(client)
        status = client.get("/api/v1/status", headers=HEADERS).json()
        assert status["orders"]["Filled"] == 1
        assert status["needs_attention"] == [
            "1 trade(s) are waiting to reach the ETRM, the oldest for less than a minute"
        ]
        text = client.get("/metrics", headers={"Authorization": "Bearer s3cret"}).text
    assert "\noms_trades_waiting 1\n" in text
    assert 'oms_orders{status="Filled"} 1\n' in text
    assert 'oms_check_ok{check="order_engine"} 1\n' in text
    assert 'oms_http_responses_total{code="2xx"}' in text


class _AnswerTopic:
    """Stands in for the topic the ETRM answers on."""

    def __init__(self):
        self.waiting: queue.Queue[bytes] = queue.Queue()

    def poll(self, timeout_ms=0):
        try:
            return [{"value": self.waiting.get(timeout=0.02)}]
        except queue.Empty:
            return []

    def commit(self):
        pass

    def close(self):
        pass


def _once(read, wanted):
    deadline = time.monotonic() + 5
    while (found := read()) != wanted and time.monotonic() < deadline:
        time.sleep(0.02)
    return found


def test_what_the_etrm_answers_shows_on_the_trade_and_in_the_alerts(database, make_client, monkeypatch):
    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "trades")
    monkeypatch.setenv("TRADE_REPLY_KAFKA_TOPIC", "answers")
    monkeypatch.setenv("METRICS_TOKEN", "s3cret")
    monkeypatch.setattr(monitoring, "_WAITING_TOO_LONG", 0)
    monkeypatch.setattr(monitoring, "_DISK_LOW", 0)
    topic = _AnswerTopic()
    with make_client(trade_sender=lambda *_args: None, trade_reply_receiver=lambda: topic) as client:
        _filled_order(client)

        def unconfirmed():
            trades = client.get("/api/v1/trades", params={"unconfirmed": True}, headers=HEADERS).json()
            return [(trade["reply_status"], trade["reply_detail"]) for trade in trades]

        def attention_needed():
            return client.get("/api/v1/status", headers=HEADERS).json()["needs_attention"]

        assert _once(unconfirmed, [("Waiting", "")]) == [("Waiting", "")]
        assert attention_needed() == ["The ETRM has not answered for 1 trade(s), the oldest for less than a minute"]

        (trade,) = client.get("/api/v1/trades", headers=HEADERS).json()
        answer = {"reference": trade["trade_id"], "version": 1}
        topic.waiting.put(json.dumps(answer | {"status": "rejected", "error": "No template"}).encode())
        assert _once(unconfirmed, [("Rejected", "No template")]) == [("Rejected", "No template")]
        assert attention_needed()[0].startswith("The ETRM rejected 1 trade(s)")
        text = client.get("/metrics", headers={"Authorization": "Bearer s3cret"}).text
        assert "\noms_trades_rejected 1\n" in text and "\noms_trades_unanswered 0\n" in text

        topic.waiting.put(json.dumps(answer | {"status": "acknowledged", "dealNumber": "100001"}).encode())
        assert _once(unconfirmed, []) == []
        assert attention_needed() == []
        (trade,) = client.get("/api/v1/trades", headers=HEADERS).json()
        assert (trade["reply_status"], trade["deal_number"]) == ("Acknowledged", "100001")


def test_nothing_is_waiting_when_trades_are_not_sent_anywhere(make_client, monkeypatch):
    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "")
    monkeypatch.setattr(monitoring, "_DISK_LOW", 0)
    with make_client() as client:
        _filled_order(client)
        assert client.get("/api/v1/status", headers=HEADERS).json()["needs_attention"] == []


_FINE = Figures(disk_free=10 * 1024**3)


@pytest.mark.parametrize(
    "change,expected",
    [
        ({}, ""),
        ({"trades_not_booked": 2}, "2 trade(s) could not be booked"),
        ({"trades_stuck": 1}, "until someone puts them right"),
        ({"trades_waiting": 1, "oldest_trade_waiting": 60.0}, ""),
        ({"trades_waiting": 3, "oldest_trade_waiting": 7300.0}, "the oldest for 2 hours"),
        ({"trades_rejected": 1}, "The ETRM rejected 1 trade(s)"),
        ({"trades_unanswered": 1, "oldest_trade_unanswered": 60.0}, ""),
        ({"trades_unanswered": 2, "oldest_trade_unanswered": 600.0}, "has not answered for 2 trade(s)"),
        ({"credit_messages_waiting": 1, "oldest_credit_message_waiting": 360.0}, "the oldest for 6 minutes"),
        ({"credit_report_age": 3600.0}, ""),
        ({"credit_report_age": 90000.0}, "last reported 1 day ago"),
        ({"disk_free": 50 * 1024**2}, "Only 50 MB of disk space"),
    ],
)
def test_what_needs_attention(change, expected):
    found = attention(replace(_FINE, **change))
    assert expected in found[0] if expected else found == ()


def test_metrics_without_figures_still_say_what_failed():
    text = render_metrics([Check("database", False, "down")], None)
    assert text.splitlines()[-1] == 'oms_check_ok{check="database"} 0'
