"""The demo's story, run against the real API: what is drafted, blocked, confirmed and booked."""

import json
from datetime import date

import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from scripts.demo.seed import seed
from scripts.demo.stage import AGENT, Stage
from scripts.demo.story import PREPARED_NOTE, client_messages


@pytest.fixture
def api(tmp_path, monkeypatch):
    for name in ("DATABASE_URL", "TENANT_ID", "TRADE_KAFKA_TOPIC", "TRADE_OUTPUT_DIR", "API_ENFORCE_ENTITLEMENTS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv("ORDER_ALLOW_SELF_FILL", raising=False)
    monkeypatch.setenv("API_DB_DIR", str(tmp_path))
    monkeypatch.setenv("ENTITLEMENTS_DB_PATH", str(tmp_path / "entitlements.db"))
    assert seed(str(tmp_path), date.today())
    with TestClient(create_app()) as client:
        yield client


def _stage(api, **options) -> Stage:
    api.headers["X-User-Id"] = AGENT
    return Stage(api, client_messages(date.today()), **options)


def _send(stage: Stage, key: str) -> tuple[str, list[str]]:
    stage.send(key)
    entry = stage.state()["inbox"][-1]
    return entry["status"], entry["detail"]


def _as(user: str) -> dict[str, str]:
    return {"X-User-Id": user}


def test_large_power_order_is_drafted_then_blocked_by_credit(api):
    status, (proposal,) = _send(_stage(api), "power")
    assert status == "drafted"
    response = api.post(f"/api/v1/proposals/{proposal}/confirm", headers=_as("sales1"))
    assert response.status_code == 422
    assert "would breach credit limit for TARNWICK" in response.json()["detail"]


def test_gas_order_goes_from_message_to_trade(api, tmp_path):
    stage = _stage(api)
    _, (proposal,) = _send(stage, "gas")
    # The agent that drafted it cannot place it
    assert api.post(f"/api/v1/proposals/{proposal}/confirm").status_code == 403

    order = api.post(f"/api/v1/proposals/{proposal}/confirm", headers=_as("sales1")).json()
    url = f"/api/v1/orders/{order['order_id']}"
    assert api.patch(url, json={"status": "Working"}, headers=_as("demo")).status_code == 200
    fill = {"quantity": "50000", "price": "3.85", "fill_id": "F1"}
    assert api.post(f"{url}/fills", json=fill, headers=_as("demo")).json()["status"] == "Filled"

    (trade,) = api.get(f"{url}/trades", headers=_as("demo")).json()
    assert trade["status"] == "Booked"
    with open(tmp_path / "booked_trades" / f"{trade['trade_id']}.json") as file:
        message = json.load(file)
    stage.receive_trade(message)
    stage.receive_trade(message)  # the platform may send a trade twice
    (received,) = stage.state()["trades"]
    assert (received["buyer"], received["quantity"], received["price"]) == ("LARKMOOR", 50000, 3.85)

    change = {"price": "3.90", "reason": "Price misheard"}
    assert api.post(f"/api/v1/trades/{trade['trade_id']}/correct", json=change, headers=_as("demo")).status_code == 200
    with open(tmp_path / "booked_trades" / f"{trade['trade_id']}~v2.json") as file:
        stage.receive_trade(json.load(file))
    stage.receive_trade(message)  # a late repeat of the first version changes nothing
    (received,) = stage.state()["trades"]
    assert (received["price"], received["version"], received["cancelled"]) == (3.90, 2, False)


def test_unclear_message_goes_to_a_person_and_drafts_nothing(api):
    status, reasons = _send(_stage(api), "unclear")
    assert status == "handed_over"
    assert any("no price" in reason for reason in reasons)
    assert api.get("/api/v1/proposals").json() == []


def test_prepared_reading_is_labelled_on_the_draft(api):
    _, (proposal,) = _send(_stage(api), "gas")
    assert api.get(f"/api/v1/proposals/{proposal}").json()["rationale"].startswith(PREPARED_NOTE)


def test_live_reading_comes_from_the_parser_and_is_not_labelled_prepared(api, monkeypatch):
    message = next(m for m in client_messages(date.today()) if m.key == "gas")

    def parse(text, **_):
        assert text == message.source_text
        fields = {**message.reading, "quantity": "40000"}
        return {**{k: {"value": v, "confidence": 0.9} for k, v in fields.items()}, "warnings": [], "raw_text": text}

    monkeypatch.setenv("AI_PROVIDER", "openai-compatible")
    monkeypatch.setattr("hgraph_api.services.nlp_order_parser.parse_order_text", parse)
    status, (proposal,) = _send(_stage(api, live=True), "gas")
    assert status == "drafted"
    drafted = api.get(f"/api/v1/proposals/{proposal}").json()
    assert drafted["order"]["quantity"] == "40000"
    assert PREPARED_NOTE not in drafted["rationale"]


def test_failed_live_reading_does_not_fall_back_to_the_prepared_one(api, monkeypatch):
    def parse(*_, **__):
        raise RuntimeError("Order parsing is unavailable")

    monkeypatch.setenv("AI_PROVIDER", "openai-compatible")
    monkeypatch.setattr("hgraph_api.services.nlp_order_parser.parse_order_text", parse)
    status, reasons = _send(_stage(api, live=True), "gas")
    assert status == "handed_over" and "Read without AI: Order parsing is unavailable" in reasons
    assert api.get("/api/v1/proposals").json() == []


def test_seeding_again_changes_nothing(api, tmp_path):
    before = api.get("/api/v1/orders", headers=_as("demo")).json()
    assert [order["status"] for order in before] == ["Working", "Working"]
    assert not seed(str(tmp_path), date.today())
    assert api.get("/api/v1/orders", headers=_as("demo")).json() == before


@pytest.mark.parametrize("today", [date(2026, 12, 29), date(2027, 1, 31), date(2028, 2, 29), date(2027, 10, 1)])
def test_messages_match_their_readings_whatever_the_date(today):
    messages = {m.key: m for m in client_messages(today)}
    for key in ("gas", "unclear"):
        month, year = messages[key].reading["delivery_period"].split()
        assert f"for {month[:3]}" in messages[key].text
        assert int(year) in (today.year, today.year + 1)
    assert messages["power"].reading["delivery_period"] == f"Cal {today.year + 2}"
    assert f"Cal {(today.year + 2) % 100}" in messages["power"].text
