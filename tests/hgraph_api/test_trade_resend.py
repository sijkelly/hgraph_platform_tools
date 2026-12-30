"""Sending a refused trade to the ETRM again through the API."""

import json
import queue
import time

import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from hgraph_oms.trade_replies import TradeReply
from tests.credit_lines import grant_credit
from tests.hgraph_api.test_permissions import _as, _refused, _trade

BODY = {"reason": "Template added", "not_in_etrm": True}


@pytest.fixture
def start(tmp_path, monkeypatch, users):
    users(sales1="Sales", viewer="Read_only", support="Production Support")
    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "trades")
    grant_credit(str(tmp_path / "credit_data.db"))
    sent: queue.Queue = queue.Queue()

    def _start(allowed: str):
        monkeypatch.setenv("TRADE_RESEND_ALLOWED", allowed)
        app = create_app()
        app.state.db_dir = str(tmp_path)
        app.state.trade_sender = lambda _topic, trade_id, message: sent.put((trade_id, json.dumps(message)))
        return TestClient(app), sent

    return _start


def _refuse(api, trade_id):
    api.app.state.trade_booker.record_reply(
        TradeReply(trade_id=trade_id, version=1, accepted=False, reason="No template")
    )


def _until_sent(api, trade_id, attempts):
    for _ in range(500):
        (trade,) = api.get(f"/api/v1/trades/{trade_id}/history", headers=_as("support")).json()
        if (trade["delivery_status"], trade["delivery_attempts"]) == ("Sent", attempts):
            return trade
        time.sleep(0.01)
    raise AssertionError(trade)


def test_support_sends_a_refused_trade_again(start):
    client, sent = start("true")
    with client as api:
        trade_id = _trade(api)
        first = sent.get(timeout=5)
        _until_sent(api, trade_id, 1)
        url = f"/api/v1/trades/{trade_id}/resend"
        _refused(api.post(url, json=BODY, headers=_as("support")), "has not refused it", 409)

        _refuse(api, trade_id)
        for body in ({"reason": "x"}, {"reason": "x", "not_in_etrm": False}, {"not_in_etrm": True}):
            assert api.post(url, json=body, headers=_as("support")).status_code == 422
        _refused(api.post(url, json={**BODY, "reason": " "}, headers=_as("support")), "A reason is required", 422)

        answer = api.post(url, json=BODY, headers=_as("support"))
        assert answer.status_code == 200, answer.text
        (resend,) = answer.json()
        assert (resend["resent_by"], resend["refusal"]) == ("support", "No template")
        assert sent.get(timeout=5) == first
        _until_sent(api, trade_id, 2)
        assert api.get(f"/api/v1/trades/{trade_id}/resends", headers=_as("viewer")).json() == [resend]
        assert sent.empty()


def test_it_is_off_until_a_customer_switches_it_on(start):
    client, sent = start("")
    with client as api:
        trade_id = _trade(api)
        sent.get(timeout=5)
        _until_sent(api, trade_id, 1)
        _refuse(api, trade_id)
        answer = api.post(f"/api/v1/trades/{trade_id}/resend", json=BODY, headers=_as("support"))
        _refused(answer, "processed again in the ETRM here", 409)
        assert sent.empty()
