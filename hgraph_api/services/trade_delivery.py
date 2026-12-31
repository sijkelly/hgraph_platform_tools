"""
Where booked trades are sent, from the deployment's settings.

* ``TRADE_KAFKA_TOPIC`` alone: this platform's own trade message, to Kafka.
* ``ETRM_MAPPING_FILE`` and ``ETRM_URL``: a deal request for the ETRM, over HTTP.
* ``ETRM_MAPPING_FILE`` and ``TRADE_KAFKA_TOPIC``: the same deal request, to Kafka.

``TRADE_REPLY_KAFKA_TOPIC`` is where the ETRM side answers trades sent to Kafka.  Over HTTP the reply is the answer.
``FIRM_POSITION_KAFKA_TOPIC`` is where it reports what the whole firm holds in exchange contracts,
and ``FIRM_LIMITS_KAFKA_TOPIC`` where the firm sends its limits on that position.
"""

import os

from hgraph_api.config import api_config
from hgraph_oms.delivery import TradeSender, kafka_trade_sender
from hgraph_oms.etrm import load_etrm_mapping
from hgraph_oms.etrm_sender import etrm_http_sender, etrm_messages
from hgraph_trade.hgraph_trade_booker.kafka_security import kafka_connection

__all__ = ("check_kafka_settings", "trade_destination", "trade_reply_topic", "firm_position_topic", "firm_limits_topic")

_TOPICS = (
    "TRADE_KAFKA_TOPIC",
    "TRADE_REPLY_KAFKA_TOPIC",
    "FIRM_POSITION_KAFKA_TOPIC",
    "FIRM_LIMITS_KAFKA_TOPIC",
    "CREDIT_SYSTEM_KAFKA_TOPIC",
)


def _setting(name: str) -> str:
    return (os.getenv(name) or api_config.get(name) or "").strip()


def trade_destination(kafka_sender: TradeSender | None = None) -> tuple[str, TradeSender] | None:
    """Return the name of where booked trades go and what sends them, or ``None`` if they are not sent.

    :param kafka_sender: Used instead of a connection to Kafka, e.g. in tests.
    :raises RuntimeError: If the settings contradict each other or the ETRM mapping cannot be used.
    """
    topic, url, mapping_file = _setting("TRADE_KAFKA_TOPIC"), _setting("ETRM_URL"), _setting("ETRM_MAPPING_FILE")
    if url and not mapping_file:
        raise RuntimeError("ETRM_URL needs ETRM_MAPPING_FILE: the customer's ETRM names")
    if url and topic:
        raise RuntimeError("Set ETRM_URL or TRADE_KAFKA_TOPIC, not both: a trade is sent to one place")
    if mapping_file and not (url or topic):
        raise RuntimeError("ETRM_MAPPING_FILE needs ETRM_URL or TRADE_KAFKA_TOPIC: where to send the trades")
    if not (topic or url):
        return None

    try:
        if mapping_file:
            load_etrm_mapping(mapping_file)
        if url:
            return "ETRM", etrm_messages(mapping_file, etrm_http_sender(url, _setting("ETRM_TOKEN")))
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    sender = kafka_sender or kafka_trade_sender(_setting("KAFKA_BOOTSTRAP_SERVERS") or None)
    return topic, etrm_messages(mapping_file, sender) if mapping_file else sender


def check_kafka_settings() -> None:
    """Check that the broker knows who writes to it, if any topic is used.

    :raises RuntimeError: If anybody could write to it, or the settings to sign in are incomplete.
    """
    if any(map(_setting, _TOPICS)):
        kafka_connection(_setting("KAFKA_BOOTSTRAP_SERVERS") or None)


def trade_reply_topic() -> str:
    """Return the topic the ETRM side answers on, or an empty string if it does not answer on one.

    :raises RuntimeError: If no trade could be answered there.
    """
    replies, topic = _setting("TRADE_REPLY_KAFKA_TOPIC"), _setting("TRADE_KAFKA_TOPIC")
    if replies and not topic:
        raise RuntimeError("TRADE_REPLY_KAFKA_TOPIC needs TRADE_KAFKA_TOPIC: it answers the trades sent there")
    if replies and replies == topic:
        raise RuntimeError("TRADE_REPLY_KAFKA_TOPIC must not be the topic the trades are sent to")
    return replies


def firm_position_topic() -> str:
    """Return the topic the firm's position arrives on, or an empty string if it is not reported.

    :raises RuntimeError: If it could not be told which of our own trades are in that position.
    """
    topic = _setting("FIRM_POSITION_KAFKA_TOPIC")
    if topic and not (_setting("ETRM_URL") or trade_reply_topic()):
        raise RuntimeError(
            "FIRM_POSITION_KAFKA_TOPIC needs ETRM_URL or TRADE_REPLY_KAFKA_TOPIC: without the ETRM's answers, "
            "trades made here could be counted twice"
        )
    if topic and topic in (_setting("TRADE_KAFKA_TOPIC"), trade_reply_topic()):
        raise RuntimeError("FIRM_POSITION_KAFKA_TOPIC must be a topic of its own")
    return topic


def firm_limits_topic() -> str:
    """Return the topic the firm's position limits arrive on, or an empty string if the product list has them.

    :raises RuntimeError: If it is used for something else too.
    """
    topic = _setting("FIRM_LIMITS_KAFKA_TOPIC")
    if topic and topic in (_setting("TRADE_KAFKA_TOPIC"), trade_reply_topic(), firm_position_topic()):
        raise RuntimeError("FIRM_LIMITS_KAFKA_TOPIC must be a topic of its own")
    return topic
