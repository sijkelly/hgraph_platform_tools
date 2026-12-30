"""
Where booked trades are sent, from the deployment's settings.

* ``TRADE_KAFKA_TOPIC`` alone: this platform's own trade message, to Kafka.
* ``ENDUR_MAPPING_FILE`` and ``ENDUR_URL``: a deal request for Openlink Endur, over HTTP.
* ``ENDUR_MAPPING_FILE`` and ``TRADE_KAFKA_TOPIC``: the same deal request, to Kafka.

``TRADE_REPLY_KAFKA_TOPIC`` is where the ETRM side answers trades sent to Kafka.  Over HTTP the reply is the answer.
"""

import os

from hgraph_api.config import api_config
from hgraph_oms.delivery import TradeSender, kafka_trade_sender
from hgraph_oms.endur import load_endur_mapping
from hgraph_oms.endur_sender import endur_http_sender, endur_messages

__all__ = ("trade_destination", "trade_reply_topic")


def _setting(name: str) -> str:
    return (os.getenv(name) or api_config.get(name) or "").strip()


def trade_destination(kafka_sender: TradeSender | None = None) -> tuple[str, TradeSender] | None:
    """Return the name of where booked trades go and what sends them, or ``None`` if they are not sent.

    :param kafka_sender: Used instead of a connection to Kafka, e.g. in tests.
    :raises RuntimeError: If the settings contradict each other or the Endur mapping cannot be used.
    """
    topic, url, mapping_file = _setting("TRADE_KAFKA_TOPIC"), _setting("ENDUR_URL"), _setting("ENDUR_MAPPING_FILE")
    if url and not mapping_file:
        raise RuntimeError("ENDUR_URL needs ENDUR_MAPPING_FILE: the customer's Endur names")
    if url and topic:
        raise RuntimeError("Set ENDUR_URL or TRADE_KAFKA_TOPIC, not both: a trade is sent to one place")
    if mapping_file and not (url or topic):
        raise RuntimeError("ENDUR_MAPPING_FILE needs ENDUR_URL or TRADE_KAFKA_TOPIC: where to send the trades")
    if not (topic or url):
        return None

    try:
        if mapping_file:
            load_endur_mapping(mapping_file)
        if url:
            return "Endur", endur_messages(mapping_file, endur_http_sender(url, _setting("ENDUR_TOKEN")))
    except ValueError as exc:
        raise RuntimeError(str(exc)) from exc
    sender = kafka_sender or kafka_trade_sender(_setting("KAFKA_BOOTSTRAP_SERVERS") or None)
    return topic, endur_messages(mapping_file, sender) if mapping_file else sender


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
