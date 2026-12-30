"""Tests for where the settings send booked trades."""

import json
from pathlib import Path

import pytest

from hgraph_api.app import create_app
from hgraph_api.services.trade_delivery import trade_destination
from hgraph_oms.booking import TradeBooker
from tests.hgraph_oms.test_trades import TICKET

EXAMPLE = str(Path(__file__).parents[2] / "docs" / "etrm-mapping.example.json")
SETTINGS = ("TRADE_KAFKA_TOPIC", "TRADE_REPLY_KAFKA_TOPIC", "ETRM_URL", "ETRM_MAPPING_FILE")


@pytest.fixture
def settings(monkeypatch):
    def _set(**values: str) -> None:
        for name in SETTINGS:
            monkeypatch.setenv(name, values.get(name, ""))

    return _set


def test_trades_stay_here_unless_there_is_somewhere_to_send_them(settings):
    settings()
    assert trade_destination() is None


def test_kafka_alone_gets_the_trade_message(settings):
    settings(TRADE_KAFKA_TOPIC="trades")
    sent = []
    name, send = trade_destination(lambda *args: sent.append(args))
    send(name, "ORD-1-F1", {"as": "booked"})
    assert sent == [("trades", "ORD-1-F1", {"as": "booked"})]


def test_kafka_with_an_etrm_mapping_gets_deal_requests(settings, tmp_path):
    settings(TRADE_KAFKA_TOPIC="etrm.deals", ETRM_MAPPING_FILE=EXAMPLE)
    (booking,) = TradeBooker(str(tmp_path / "b.db"), str(tmp_path), internal_party="OURCO").book([TICKET])
    sent = []
    name, send = trade_destination(lambda *args: sent.append(args))
    send(name, "ORD-1-F1", json.loads(Path(booking.detail).read_text()))
    ((topic, key, request),) = sent
    assert (topic, key, request["counterparty"]) == ("etrm.deals", "ORD-1-F1", "ACME ENERGY BU")


def test_an_address_with_a_mapping_sends_to_etrm(settings):
    settings(ETRM_URL="https://etrm.example/deals", ETRM_MAPPING_FILE=EXAMPLE)
    destination = trade_destination()
    assert destination is not None and destination[0] == "ETRM"


@pytest.mark.parametrize(
    "values,problem",
    [
        ({"ETRM_URL": "https://etrm.example"}, "ETRM_URL needs ETRM_MAPPING_FILE"),
        ({"ETRM_MAPPING_FILE": EXAMPLE}, "needs ETRM_URL or TRADE_KAFKA_TOPIC"),
        (
            {"ETRM_URL": "https://etrm.example", "ETRM_MAPPING_FILE": EXAMPLE, "TRADE_KAFKA_TOPIC": "trades"},
            "not both",
        ),
        ({"ETRM_URL": "etrm.example", "ETRM_MAPPING_FILE": EXAMPLE}, "not an http or https address"),
        ({"TRADE_REPLY_KAFKA_TOPIC": "answers"}, "needs TRADE_KAFKA_TOPIC"),
        ({"TRADE_KAFKA_TOPIC": "trades", "TRADE_REPLY_KAFKA_TOPIC": "trades"}, "must not be the topic"),
        ({"TRADE_KAFKA_TOPIC": "trades", "ETRM_MAPPING_FILE": "missing.json"}, "missing.json cannot be used"),
    ],
)
def test_settings_that_make_no_sense_stop_the_start(settings, values, problem):
    settings(**values)
    with pytest.raises(RuntimeError, match=problem):
        create_app()
