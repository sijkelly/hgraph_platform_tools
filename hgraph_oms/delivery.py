"""
Delivers booked trades to the ETRM, and credit messages to the credit system and officer, at least once.

The stored records are the outbox: a booked trade stays undelivered until the
downstream system acknowledges it, and so does a message about credit.  A publisher
works through the undelivered records on a background thread, oldest first, so a slow or
unavailable broker never holds up the order engine.  A failed send is retried
with a growing delay, and because the outbox is on disk, records still pending
when the process stops are delivered after the next start.

A failure that would stop any message, such as an unavailable broker, stops the round so that
everything stays in order.  A record that cannot be sent itself, because its file is missing or the
broker will not take it, is passed over: it stays pending with the reason and is tried again on
every round, but only later messages under the same key wait for it.

Delivery is at-least-once: a message can be sent twice if the process stops
between the broker's acknowledgement and recording it.  Every trade is keyed
by its trade ID and carries its version, and every credit message carries a ``message_id``, so the consumer can discard a repeat.
"""

import json
import logging
import threading
from functools import partial
from typing import Any, Callable, Iterable

from hgraph_oms.booking import TradeBooker
from hgraph_oms.credit_messages import CreditMessageStore
from hgraph_oms.trade_replies import DealBooked, TradeReply

__all__ = ("TradeSender", "UnsendableMessageError", "TradePublisher", "CreditMessagePublisher", "kafka_trade_sender")

logger = logging.getLogger(__name__)


class UnsendableMessageError(Exception):
    """This message cannot be sent as it is, whatever the state of the downstream system."""


# (topic, trade_id, message) -> what the downstream system answered, if anything worth recording; raises if it did
# not acknowledge.  Raising UnsendableMessageError says the message is at fault, so that others are still sent
TradeSender = Callable[[str, str, dict[str, Any]], str | DealBooked | None]


class _OutboxPublisher:
    """Sends each undelivered record of an outbox to ``topic`` and records the outcome.

    :param topic: Destination topic.
    :param send: Sends one message; must raise if it was not acknowledged.
    :param retry_backoff: Seconds to wait after a failed send; doubled after each further failure.
    :param max_backoff: Upper limit for that delay.
    :param poll_interval: How often to look for undelivered records when not woken by :meth:`notify`.
    """

    # What a record is called in logs
    record_name = "Record"

    def __init__(
        self,
        topic: str,
        send: TradeSender,
        *,
        retry_backoff: float = 1.0,
        max_backoff: float = 60.0,
        poll_interval: float = 30.0,
    ):
        self.topic = topic
        self._send = send
        self._retry_backoff = retry_backoff
        self._max_backoff = max_backoff
        self._poll_interval = poll_interval
        self._wake = threading.Event()
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        """Start the delivery thread. Records left undelivered by an earlier run are sent first."""
        if self._thread is not None:
            raise RuntimeError("Publisher already started")
        self._stopping.clear()
        self._wake.set()
        self._thread = threading.Thread(
            target=self._run, name=f"{self.record_name.lower().replace(' ', '-')}-publisher", daemon=True
        )
        self._thread.start()

    def stop(self, *, timeout: float = 10.0) -> None:
        """Stop the delivery thread. Undelivered records stay in the outbox for the next start."""
        thread, self._thread = self._thread, None
        if thread is None:
            return
        self._stopping.set()
        self._wake.set()
        thread.join(timeout)

    def notify(self) -> None:
        """Tell the publisher there may be new records to deliver. Safe to call from any thread."""
        self._wake.set()

    def _message_key(self, key: str) -> str:
        """The key a record's message is sent under; its own key unless overridden."""
        return key

    def _undelivered(self) -> Iterable[tuple[str, Callable[[], dict[str, Any]]]]:
        """The key of each undelivered record, oldest first, and a function that loads its message."""
        raise NotImplementedError

    def _record(self, key: str, *, sent: bool, detail: str) -> None:
        raise NotImplementedError

    def _accepted(self, key: str, answer: str | DealBooked | None) -> None:
        """Called with the answer to a message that was sent, before it is recorded as sent."""

    def deliver_pending(self) -> bool:
        """Send every undelivered record, oldest first.

        Stops at the first failure that is not the record's own fault, which keeps records in order
        and avoids hammering a broker that is down.

        :returns: ``True`` if nothing is left to deliver.
        """
        waiting: set[str] = set()  # message keys whose earlier message has not gone
        for key, load in self._undelivered():
            if self._stopping.is_set():
                return False
            message_key = self._message_key(key)
            if message_key in waiting:
                continue
            try:
                try:
                    message = load()
                except Exception as exc:
                    raise UnsendableMessageError(str(exc)) from exc
                answer = self._send(self.topic, message_key, message)
            except UnsendableMessageError as exc:
                logger.error("%s %s cannot be sent and needs attention: %s", self.record_name, key, exc)
                self._record(key, sent=False, detail=f"Cannot be sent: {exc}")
                waiting.add(message_key)
            except Exception as exc:
                logger.error("%s %s was not delivered to '%s': %s", self.record_name, key, self.topic, exc)
                self._record(key, sent=False, detail=str(exc))
                return False
            else:
                self._accepted(key, answer)
                self._record(key, sent=True, detail=str(answer or f"topic {self.topic}"))
                logger.info("Delivered %s %s to '%s'", self.record_name.lower(), key, self.topic)
        return not waiting

    def _run(self) -> None:
        backoff = self._retry_backoff
        wait = self._poll_interval
        while not self._stopping.is_set():
            self._wake.wait(wait)
            if self._stopping.is_set():
                break
            self._wake.clear()
            try:
                delivered_all = self.deliver_pending()
            except Exception:
                logger.exception("%s publisher could not read its outbox", self.record_name)
                delivered_all = False
            if delivered_all:
                backoff, wait = self._retry_backoff, self._poll_interval
            else:
                wait, backoff = backoff, min(backoff * 2, self._max_backoff)


class TradePublisher(_OutboxPublisher):
    """Sends booked trades; the booker's records are the outbox.

    :param replies_follow: The ETRM answers later, on a topic of its own.
    :param options: The retry settings.
    """

    record_name = "Trade"

    def __init__(
        self, booker: TradeBooker, topic: str, send: TradeSender, *, replies_follow: bool = False, **options: float
    ):
        super().__init__(topic, send, **options)
        self.booker = booker
        self._replies_follow = replies_follow

    def _undelivered(self) -> Iterable[tuple[str, Callable[[], dict[str, Any]]]]:
        for booking in self.booker.bookings(undelivered=True):
            yield f"{booking.trade_id}~v{booking.version}", partial(_read_json, booking.detail)

    def _message_key(self, key: str) -> str:
        return key.rpartition("~v")[0]  # versions of one trade share a key, so they stay in order

    def _record(self, key: str, *, sent: bool, detail: str) -> None:
        trade_id, _, version = key.rpartition("~v")
        self.booker.record_delivery(trade_id, version=int(version), sent=sent, detail=detail)

    def _accepted(self, key: str, answer: str | DealBooked | None) -> None:
        trade_id, _, version = key.rpartition("~v")
        if isinstance(answer, DealBooked):
            self.booker.record_reply(
                TradeReply(trade_id=trade_id, version=int(version), accepted=True, deal_number=answer.deal_number)
            )
        elif self._replies_follow:
            self.booker.expect_reply(trade_id, version=int(version))


class CreditMessagePublisher(_OutboxPublisher):
    """Sends one recipient's credit messages: to a topic for the credit system, by email for the officer.

    Messages are sent under their order's ID, so that those about one order stay in sequence.

    :param topic: Where ``send`` sends to: a Kafka topic or email addresses.
    :param options: The retry settings.
    """

    record_name = "Credit message"

    def __init__(self, store: CreditMessageStore, recipient: str, topic: str, send: TradeSender, **options: float):
        super().__init__(topic, send, **options)
        self.store = store
        self.recipient = recipient

    def _message_key(self, key: str) -> str:
        return key.rpartition("-")[0]  # a message ID is the order ID and version

    def _undelivered(self) -> Iterable[tuple[str, Callable[[], dict[str, Any]]]]:
        for message in self.store.messages(undelivered_to=self.recipient):
            yield message.message_id, partial(dict, message.message)

    def _record(self, key: str, *, sent: bool, detail: str) -> None:
        self.store.record_delivery(key, self.recipient, sent=sent, detail=detail)


def _read_json(path: str) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def kafka_trade_sender(bootstrap_servers: str | None = None) -> TradeSender:
    """Return a :data:`TradeSender` that publishes to Kafka.

    The connection is made on first use, so an unavailable broker shows up as a failed
    delivery to be retried rather than stopping the application from starting.

    :param bootstrap_servers: Comma-separated brokers; defaults to ``KAFKA_BOOTSTRAP_SERVERS``.
    """
    lock = threading.Lock()
    sender: list[Any] = []

    def send(topic: str, trade_id: str, message: dict[str, Any]) -> None:
        from hgraph_trade.hgraph_trade_booker.kafka_sender import MESSAGE_ERRORS, KafkaSender

        with lock:
            try:
                if not sender:
                    # The publisher does the retrying, so each call makes a single attempt
                    sender.append(KafkaSender(bootstrap_servers=bootstrap_servers, max_retries=1))
                sender[0].send_to_kafka(topic, message, key=trade_id)
            except MESSAGE_ERRORS as exc:
                raise UnsendableMessageError(f"{type(exc).__name__}: {exc}") from exc
            except Exception as exc:
                # kafka-python's own messages rarely say which broker; make the stored error useful
                brokers = bootstrap_servers or "the configured brokers"
                raise ConnectionError(f"Kafka at {brokers}: {type(exc).__name__}: {exc}") from exc

    return send
