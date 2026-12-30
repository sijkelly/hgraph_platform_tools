"""
The ETRM's answer to each trade: booked, with a deal number, or refused, with the reason.

Kafka only confirms that a message reached the topic.  The ETRM side answers on a second topic once it has tried
to book the trade, and :class:`TradeReplyListener` records each answer against the trade.  The format is in
``docs/endur.md``.

An answer can arrive twice, late, or before the trade is recorded as sent; recording one has the same effect each
time.  A message that is not an answer to one of our trades is logged and passed over, so that it cannot hold up
the rest: the trade it was meant for stays unanswered, and is reported as that.
"""

import json
import logging
import threading
from dataclasses import dataclass
from typing import Any, Callable, Protocol

__all__ = (
    "ACKNOWLEDGED",
    "REJECTED",
    "WAITING",
    "DealBooked",
    "TradeReply",
    "parse_trade_reply",
    "TradeReplyListener",
    "kafka_reply_receiver",
)

logger = logging.getLogger(__name__)

# What the ETRM has said about one version of a trade
WAITING = "Waiting"
ACKNOWLEDGED = "Acknowledged"
REJECTED = "Rejected"


@dataclass(frozen=True)
class DealBooked:
    """What a sender returns when the ETRM answers straight away with its deal number."""

    deal_number: str

    def __str__(self) -> str:
        return f"Endur deal {self.deal_number}"


@dataclass(frozen=True, kw_only=True)
class TradeReply:
    """One answer from the ETRM.

    :param deal_number: Its number for the deal; always given if ``accepted``.
    :param reason: Why it refused the trade; empty if ``accepted``.
    """

    trade_id: str
    version: int
    accepted: bool
    deal_number: str = ""
    reason: str = ""


def _text(data: dict[str, Any], name: str) -> str:
    value = data.get(name)
    return str(value).strip() if isinstance(value, (str, int)) and not isinstance(value, bool) else ""


def parse_trade_reply(raw: bytes | str | None) -> TradeReply:
    """Read an answer from a JSON message.

    :raises ValueError: If it does not say which version of which trade it is about, or what happened to it.
    """
    try:
        data = json.loads(raw or b"")
    except ValueError as exc:
        raise ValueError(f"It is not JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError("It is not a JSON object")

    trade_id, version, status = _text(data, "reference"), _text(data, "version"), _text(data, "status").lower()
    if not trade_id:
        raise ValueError("It has no reference")
    if not (version.isascii() and version.isdigit()):
        raise ValueError(f"It has no usable version for {trade_id}")
    if status == "acknowledged":
        # Without a deal number there is nothing to show that it was booked
        if not (deal_number := _text(data, "dealNumber")):
            raise ValueError(f"It acknowledges {trade_id} without a dealNumber")
        return TradeReply(trade_id=trade_id, version=int(version), accepted=True, deal_number=deal_number)
    if status == "rejected":
        reason = _text(data, "error")[:500] or "No reason was given"
        return TradeReply(trade_id=trade_id, version=int(version), accepted=False, reason=reason)
    raise ValueError(f"Its status for {trade_id} is '{status}', not acknowledged or rejected")


# ---------------------------------------------------------------------------
# Listening for answers
# ---------------------------------------------------------------------------


class _Receiver(Protocol):
    def poll(self, timeout_ms: int = ...) -> list[dict[str, Any]]: ...

    def commit(self) -> None: ...

    def close(self) -> None: ...


class TradeReplyListener:
    """Records the ETRM's answers on a background thread.

    :param record: Stores one answer; returns ``False`` if it is not about a trade of ours.
    :param connect: Opens the topic.  Called again after a failure, when reading resumes from the last answer
        that was safely stored.
    :param retry_backoff: Seconds to wait after a failure; doubled after each further one.
    :param max_backoff: Upper limit for that delay.
    """

    def __init__(
        self,
        record: Callable[[TradeReply], bool],
        connect: Callable[[], _Receiver],
        *,
        retry_backoff: float = 1.0,
        max_backoff: float = 60.0,
    ):
        self._record = record
        self._connect = connect
        self._retry_backoff = retry_backoff
        self._max_backoff = max_backoff
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("Listener already started")
        self._stopping.clear()
        self._thread = threading.Thread(target=self._run, name="trade-reply-listener", daemon=True)
        self._thread.start()

    def stop(self, *, timeout: float = 10.0) -> None:
        thread, self._thread = self._thread, None
        if thread is not None:
            self._stopping.set()
            thread.join(timeout)

    def handle(self, raw: bytes | str | None) -> None:
        """Record one message.

        :raises Exception: Whatever the store raises; the message must then be read again.
        """
        try:
            reply = parse_trade_reply(raw)
        except ValueError as exc:
            logger.error("An answer from the ETRM could not be read and was passed over: %s", exc)
            return
        if not self._record(reply):
            logger.error("The ETRM answered for %s version %d, which is not here", reply.trade_id, reply.version)

    def _run(self) -> None:
        backoff = self._retry_backoff
        while not self._stopping.is_set():
            receiver = None
            try:
                receiver = self._connect()
                while not self._stopping.is_set():
                    records = receiver.poll(timeout_ms=500)
                    for record in records:
                        self.handle(record["value"])
                    if records:
                        receiver.commit()  # only once they are all stored
                    backoff = self._retry_backoff
            except Exception as exc:
                logger.error("Answers from the ETRM cannot be read; trying again in %gs: %s", backoff, exc)
                self._stopping.wait(backoff)
                backoff = min(backoff * 2, self._max_backoff)
            finally:
                if receiver is not None:
                    try:
                        receiver.close()
                    except Exception as exc:
                        logger.warning("The connection for the ETRM's answers did not close cleanly: %s", exc)


def kafka_reply_receiver(topic: str, group_id: str, bootstrap_servers: str | None = None) -> _Receiver:
    """Open ``topic``, from its start the first time this ``group_id`` reads it."""
    from hgraph_trade.hgraph_trade_booker.kafka_consumer import KafkaReceiver

    # Left as bytes: a message that is not JSON would otherwise fail inside poll, and again on every retry
    return KafkaReceiver(
        [topic], bootstrap_servers=bootstrap_servers, group_id=group_id, value_deserializer=lambda raw: raw
    )
