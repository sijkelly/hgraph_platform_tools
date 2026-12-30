"""Reads what another system sends on a Kafka topic, on a background thread."""

import logging
import threading
from typing import Any, Callable, Protocol

__all__ = ("Receiver", "TopicListener", "kafka_topic_receiver")

logger = logging.getLogger(__name__)


class Receiver(Protocol):
    def poll(self, timeout_ms: int = ...) -> list[dict[str, Any]]: ...

    def commit(self) -> None: ...

    def close(self) -> None: ...


class TopicListener:
    """Hands every message on a topic to ``handle``.

    :param what: What is read, for the log.
    :param handle: Deals with one message.  If it raises, the message is read again later.
    :param connect: Opens the topic.  Called again after a failure, when reading resumes from the last message
        that was safely dealt with.
    :param retry_backoff: Seconds to wait after a failure; doubled after each further one.
    :param max_backoff: Upper limit for that delay.
    """

    def __init__(
        self,
        what: str,
        handle: Callable[[bytes | str | None], None],
        connect: Callable[[], Receiver],
        *,
        retry_backoff: float = 1.0,
        max_backoff: float = 60.0,
    ):
        self._what = what
        self._handle = handle
        self._connect = connect
        self._retry_backoff = retry_backoff
        self._max_backoff = max_backoff
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("Listener already started")
        self._stopping.clear()
        self._thread = threading.Thread(target=self._run, name=f"listener: {self._what}", daemon=True)
        self._thread.start()

    def stop(self, *, timeout: float = 10.0) -> None:
        thread, self._thread = self._thread, None
        if thread is not None:
            self._stopping.set()
            thread.join(timeout)

    def _run(self) -> None:
        backoff = self._retry_backoff
        while not self._stopping.is_set():
            receiver = None
            try:
                receiver = self._connect()
                while not self._stopping.is_set():
                    records = receiver.poll(timeout_ms=500)
                    for record in records:
                        self._handle(record["value"])
                    if records:
                        receiver.commit()  # only once they are all dealt with
                    backoff = self._retry_backoff
            except Exception as exc:
                logger.error("%s cannot be read; trying again in %gs: %s", self._what, backoff, exc)
                self._stopping.wait(backoff)
                backoff = min(backoff * 2, self._max_backoff)
            finally:
                if receiver is not None:
                    try:
                        receiver.close()
                    except Exception as exc:
                        logger.warning("%s: the connection did not close cleanly: %s", self._what, exc)


def kafka_topic_receiver(topic: str, group_id: str, bootstrap_servers: str | None = None) -> Receiver:
    """Open ``topic``, from its start the first time this ``group_id`` reads it."""
    from hgraph_trade.hgraph_trade_booker.kafka_consumer import KafkaReceiver

    # Left as bytes: a message that is not JSON would otherwise fail inside poll, and again on every retry
    return KafkaReceiver(
        [topic], bootstrap_servers=bootstrap_servers, group_id=group_id, value_deserializer=lambda raw: raw
    )
