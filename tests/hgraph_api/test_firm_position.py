"""Tests for the firm's position arriving from the ETRM while orders are traded."""

import json
import queue
import time
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from hgraph_api.services.monitoring import Figures, attention
from hgraph_api.services.trade_delivery import firm_limits_topic, firm_position_topic
from tests.credit_lines import grant_credit
from tests.hgraph_api.test_futures import LISTED, ORDER

SETTINGS = {
    "TRADE_KAFKA_TOPIC": "trades",
    "TRADE_REPLY_KAFKA_TOPIC": "answers",
    "FIRM_POSITION_KAFKA_TOPIC": "position",
}


class _Topic:
    def __init__(self):
        self.waiting: queue.Queue[dict] = queue.Queue()

    def send(self, **message):
        self.waiting.put({"value": json.dumps(message).encode()})

    def poll(self, timeout_ms=0):
        try:
            return [self.waiting.get(timeout=0.02)]
        except queue.Empty:
            return []

    def commit(self):
        self.waiting.task_done()

    def close(self):
        pass


@pytest.fixture
def topics():
    return _Topic(), _Topic()


@pytest.fixture
def start(tmp_path, monkeypatch, topics):
    grant_credit(str(tmp_path / "credit_data.db"), amount=1.0)  # futures do not use it
    (tmp_path / "products.json").write_text(json.dumps([LISTED]))
    monkeypatch.setenv("PRODUCTS_FILE", str(tmp_path / "products.json"))
    for name, value in SETTINGS.items():
        monkeypatch.setenv(name, value)

    def make():
        app = create_app()
        app.state.db_dir = str(tmp_path)
        app.state.trade_sender = lambda *_args: None
        app.state.trade_reply_receiver, app.state.firm_position_receiver = (lambda: topics[0]), (lambda: topics[1])
        return TestClient(app, headers={"X-User-Id": "test-user"})

    return make


def _report(topic, lots, at=None):
    at = at or datetime.now(timezone.utc)
    row = {"instrument": "NYMEX NG", "contractMonth": "2090-02", "lots": lots}
    topic.send(asOf=at.isoformat(), positions=[row])
    topic.waiting.join()


def _order(client, lots, side="Buy"):
    return client.post("/api/v1/orders", json={**ORDER, "quantity": str(lots), "side": side})


def test_a_trade_counts_once_before_and_after_it_is_in_the_firms_position(start, topics):
    answers, positions = topics
    with start() as client:
        refused = _order(client, 1)
        assert refused.status_code == 422 and "has not arrived" in refused.json()["detail"]

        _report(positions, 4)  # the limit is 10
        order = _order(client, 3)
        assert order.status_code == 201, order.text
        url = f"/api/v1/orders/{order.json()['order_id']}"
        trader = {"X-User-Id": "trader1"}
        for body in ({"status": "Working"}, {"status": "Filled", "filled_quantity": "3", "fill_price": "3.45"}):
            done = client.patch(url, json=body, headers=trader)
            assert done.status_code == 200, done.text

        def room_for_three_only():
            assert "11 lots long" in _order(client, 4).json()["detail"]
            fits = _order(client, 3)
            assert fits.status_code == 201
            client.patch(f"/api/v1/orders/{fits.json()['order_id']}", json={"status": "Cancelled"})

        room_for_three_only()
        _report(positions, 4)  # not booked there yet
        room_for_three_only()

        (trade,) = client.get("/api/v1/trades").json()
        answers.send(reference=trade["trade_id"], version=1, status="acknowledged", dealNumber="1")
        answers.waiting.join()
        _report(positions, 7)  # now it is
        room_for_three_only()
        _report(positions, 0, at=datetime(2026, 1, 1, tzinfo=timezone.utc))  # older, so passed over
        positions.send(positions="?")
        positions.waiting.join()
        room_for_three_only()

    with start() as client:  # the position is still known after a restart
        room_for_three_only()


def test_the_firms_limits_replace_those_in_the_product_list(start, topics, monkeypatch):
    monkeypatch.setenv("FIRM_LIMITS_KAFKA_TOPIC", "limits")
    monkeypatch.setenv("FIRM_POSITION_KAFKA_TOPIC", "")
    limits = _Topic()

    def in_force(client):
        return client.get("/api/v1/products").json()[0]["position_limits"]

    def running():
        client = start()
        client.app.state.firm_limits_receiver = lambda: limits
        return client

    with running() as client:
        assert in_force(client) == {}
        assert "limits have not arrived" in _order(client, 1).json()["detail"]
        now = datetime.now(timezone.utc).isoformat()
        limits.send(asOf=now, limits=[{"instrument": "NYMEX NG", "allMonths": 3}])
        limits.send(asOf="2026-01-01T00:00:00Z", limits=[])  # older, so passed over
        limits.send(limits="?")
        limits.waiting.join()
        assert in_force(client) == {"all_months": 3}
        assert "the limit is 3" in _order(client, 4).json()["detail"]
    with running() as client:  # still known after a restart
        assert in_force(client) == {"all_months": 3}
        assert _order(client, 3).status_code == 201

    monkeypatch.setenv("FIRM_LIMITS_KAFKA_TOPIC", "answers")
    with pytest.raises(RuntimeError, match="a topic of its own"):
        firm_limits_topic()


def test_the_position_is_shown_against_its_limits(start, topics, monkeypatch):
    monkeypatch.setenv("FIRM_LIMITS_KAFKA_TOPIC", "limits")
    limits = _Topic()
    at = datetime(2026, 6, 1, 9, tzinfo=timezone.utc)

    def shown():
        return client.get("/api/v1/positions/limits").json()

    client = start()
    client.app.state.firm_limits_receiver = lambda: limits
    with client:
        assert "limits have not arrived" in shown()["missing"]
        limits.send(asOf=at.isoformat(), limits=[{"instrument": "NYMEX NG", "singleMonth": 8, "allMonths": 9}])
        limits.waiting.join()
        found = shown()
        assert "position has not arrived" in found["missing"] and found["contracts"] == []

        _report(topics[1], -4, at=at)
        assert _order(client, 2, "Sell").status_code == 201
        found = shown()
        assert (found["missing"], found["whole_firm"]) == ("", True)
        assert datetime.fromisoformat(found["position_as_of"]) == datetime.fromisoformat(found["limits_as_of"]) == at
        (contract,) = found["contracts"]
        month = {"net": -4, "most_long": -4, "most_short": 6, "is_spot": False}
        assert contract == {
            "instrument": ORDER["instrument"],
            "months": [{**month, "month": "2090-02", "limit": 8}],
            "all_months": {**month, "month": "", "limit": 9},
        }


def test_without_the_firms_reports_it_is_this_platforms_trades(start, monkeypatch):
    for name in SETTINGS:
        monkeypatch.setenv(name, "")
    with start() as client:
        found = client.get("/api/v1/positions/limits").json()
    assert (found["whole_firm"], found["missing"], found["position_as_of"]) == (False, "", None)
    assert found["contracts"][0]["all_months"]["limit"] == 10


@pytest.mark.parametrize(
    "changes,problem",
    [
        ({"TRADE_REPLY_KAFKA_TOPIC": ""}, "could be counted twice"),
        ({"FIRM_POSITION_KAFKA_TOPIC": "trades"}, "a topic of its own"),
        ({"FIRM_POSITION_KAFKA_TOPIC": "answers"}, "a topic of its own"),
    ],
)
def test_settings_that_could_not_work_are_refused(monkeypatch, changes, problem):
    for name, value in {**SETTINGS, **changes}.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(RuntimeError, match=problem):
        firm_position_topic()


@pytest.mark.parametrize(
    "figures,wanted",
    [
        ({"firm_position_missing": True}, "has never arrived"),
        ({"firm_limits_missing": True}, "limits never arrived"),
        ({"firm_position_age": 90000.0}, "is 1 day old"),
        ({"firm_position_age": 60.0}, ""),
    ],
)
def test_someone_is_told_when_the_position_stops_arriving(figures, wanted):
    found = attention(Figures(disk_free=10**12, **figures))
    assert (wanted in found[0]) if wanted else not found
