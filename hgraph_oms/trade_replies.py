"""
The ETRM's answer to each trade: booked, with a deal number, or refused, with the reason.

Kafka only confirms that a message reached the topic.  The ETRM side answers on a second topic once it has tried
to book the trade, and :class:`TradeReplyListener` records each answer against the trade.  The format is in
``docs/etrm.md``.

An answer can arrive twice, late, or before the trade is recorded as sent; recording one has the same effect each
time.  A message that is not an answer to one of our trades is logged and passed over, so that it cannot hold up
the rest: the trade it was meant for stays unanswered, and is reported as that.
"""

import json
import logging
from dataclasses import dataclass
from typing import Any, Callable

from hgraph_oms.topic_listener import Receiver, TopicListener

__all__ = (
    "ACKNOWLEDGED",
    "REJECTED",
    "WAITING",
    "DealBooked",
    "TradeReply",
    "parse_trade_reply",
    "TradeReplyListener",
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
        return f"ETRM deal {self.deal_number}"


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


class TradeReplyListener(TopicListener):
    """Records the ETRM's answers on a background thread.

    :param record: Stores one answer; returns ``False`` if it is not about a trade of ours.
    :param connect: As for :class:`~hgraph_oms.topic_listener.TopicListener`, like the other settings.
    """

    def __init__(self, record: Callable[[TradeReply], bool], connect: Callable[[], Receiver], **settings: float):
        super().__init__("Answers from the ETRM", self.handle, connect, **settings)
        self._record = record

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
