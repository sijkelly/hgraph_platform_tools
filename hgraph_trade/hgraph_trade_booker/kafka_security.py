"""How this platform connects to Kafka: the one place that decides it, for reading and for sending."""

from typing import Any

from hgraph_sign_in.kafka import kafka_sign_in
from secure_config import config

__all__ = ("kafka_connection",)


def kafka_connection(bootstrap_servers: str | None = None) -> dict[str, Any]:
    """Return where the broker is and how to sign in to it, for a ``KafkaConsumer`` or ``KafkaProducer``.

    :param bootstrap_servers: Comma-separated brokers; defaults to ``KAFKA_BOOTSTRAP_SERVERS``.
    :raises RuntimeError: If anybody could write to that broker, or the settings are incomplete.
    """
    brokers = bootstrap_servers or config["KAFKA_BOOTSTRAP_SERVERS"]
    return {"bootstrap_servers": brokers, **kafka_sign_in(brokers)}
