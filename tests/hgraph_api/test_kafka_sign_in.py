"""The API does not start with a broker that anybody could write to."""

import re
from pathlib import Path

import pytest

import hgraph_api
from hgraph_api.app import create_app
from hgraph_api.services.trade_delivery import check_kafka_settings

# Read from the code, so that a new topic is checked without anybody having to remember
_CODE = "".join(path.read_text(encoding="utf-8") for path in Path(hgraph_api.__file__).parent.rglob("*.py"))
TOPICS = sorted(set(re.findall(r"\b[A-Z_]+_KAFKA_TOPIC\b", _CODE)))


@pytest.fixture
def open_broker(tmp_path, monkeypatch):
    monkeypatch.setenv("LOCAL_DEMO", "")
    monkeypatch.setenv("API_DB_DIR", str(tmp_path))
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker.example:9092")


@pytest.mark.parametrize("topic", TOPICS)
def test_no_topic_is_used_on_an_open_broker(open_broker, monkeypatch, topic):
    check_kafka_settings()  # nothing to refuse while no topic is used
    monkeypatch.setenv(topic, "a-topic")
    with pytest.raises(RuntimeError, match="could send false messages"):
        check_kafka_settings()


def test_the_api_does_not_start(open_broker, monkeypatch):
    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "trades")
    with pytest.raises(RuntimeError, match="could send false messages"):
        create_app()


def test_the_topics_are_found():
    assert len(TOPICS) >= 5
