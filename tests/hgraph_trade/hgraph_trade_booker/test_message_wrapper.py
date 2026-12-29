"""Tests for message_wrapper — header, footer, checksum, and wrapping."""

import hashlib
import json
import re
from datetime import datetime, timedelta

import pytest
from hgraph_trade.hgraph_trade_booker.message_wrapper import (
    add_checksum,
    calculate_checksum,
    create_message_footer,
    create_message_header,
    message_checksum,
    wrap_message_with_headers_and_footers,
)

# ---------- create_message_header ----------


def test_header_returns_dict():
    result = create_message_header("newTrade", "SenderA", "TargetB")
    assert isinstance(result, dict)


@pytest.mark.parametrize(
    "key,expected",
    [
        ("messageType", "newTrade"),
        ("senderCompID", "SenderA"),
        ("targetCompID", "TargetB"),
        ("messageVersion", "1.0"),
    ],
)
def test_header_fields(key, expected):
    result = create_message_header("newTrade", "SenderA", "TargetB")
    assert result[key] == expected


def test_header_has_sending_time():
    result = create_message_header("newTrade", "SenderA", "TargetB")
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z", result["sendingTime"])  # one time zone, UTC
    assert datetime.fromisoformat(result["sendingTime"]).utcoffset() == timedelta(0)


# ---------- create_message_footer ----------


def test_footer_returns_dict():
    result = create_message_footer()
    assert isinstance(result, dict)
    assert "checksum" in result


# ---------- calculate_checksum ----------


def test_checksum_returns_string():
    assert isinstance(calculate_checksum('{"key": "value"}'), str)


def test_checksum_deterministic():
    message = '{"key": "value", "number": 42}'
    assert calculate_checksum(message) == calculate_checksum(message)


def test_checksum_different_messages():
    assert calculate_checksum('{"key": "value1"}') != calculate_checksum('{"key": "value2"}')


def test_message_checksum_is_what_the_readme_describes():
    message = {"b": {"z": 1.5, "a": "Müller"}, "a": [1, 2], "messageFooter": {"checksum": None}}
    add_checksum(message)
    assert (
        message["messageFooter"]["checksum"]
        == hashlib.sha256('{"a":[1,2],"b":{"a":"Müller","z":1.5}}'.encode()).hexdigest()
    )


def test_message_checksum_survives_the_trip_and_catches_a_change():
    message = {"b": {"price": 3.42}, "a": 1, "messageFooter": {}}
    add_checksum(message)
    received = json.loads(json.dumps(message, indent=4))
    assert message_checksum(received) == received["messageFooter"]["checksum"]
    received["b"]["price"] = 3.43
    assert message_checksum(received) != received["messageFooter"]["checksum"]


# ---------- wrap_message_with_headers_and_footers ----------


def test_wrap_returns_dict():
    trade_data = {"tradeHeader": {}, "tradeEconomics": {}, "tradeFooter": {}}
    result = wrap_message_with_headers_and_footers(trade_data, "newTrade", "Sender", "Target")
    assert isinstance(result, dict)


@pytest.mark.parametrize("key", ["messageHeader", "messageFooter"])
def test_wrap_contains_envelope(key):
    trade_data = {"tradeHeader": {}, "tradeEconomics": {}, "tradeFooter": {}}
    result = wrap_message_with_headers_and_footers(trade_data, "newTrade", "Sender", "Target")
    assert key in result


def test_wrap_adds_the_checksum():
    result = wrap_message_with_headers_and_footers({"tradeHeader": {"id": 1}}, "newTrade", "Sender", "Target")
    assert result["messageFooter"]["checksum"] == message_checksum(result)
