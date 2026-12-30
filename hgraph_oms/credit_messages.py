"""
Messages for the credit system and the credit officer.

The credit system is the source of truth for credit, so it must hear of every
order accepted without a limit, and of every request to raise a limit and what
was decided.  Each is a :class:`CreditNotice`, built from an accepted order
message, and can be rebuilt from the event log.  :class:`CreditMessageStore`
keeps them as an outbox until they have been delivered (see
:mod:`hgraph_oms.delivery`).
"""

import json
import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Iterable

from hgraph_oms.booking import PENDING, SENT
from hgraph_oms.db import Database, get_database
from hgraph_oms.event_log import LoggedEvent
from hgraph_oms.exposure import CreditRules, order_value
from hgraph_oms.model import (
    AcceptOrder,
    CancelOrder,
    DecideCreditExtension,
    DeclineCredit,
    OrderMessage,
    OrderResponse,
    OrderSnapshot,
    RejectOrder,
    RequestCreditExtension,
)
from hgraph_oms.state_machine import apply_message

__all__ = (
    "CREDIT_SYSTEM",
    "CREDIT_OFFICER",
    "NOT_SENT",
    "CreditNotice",
    "CreditMessage",
    "CreditMessageStore",
    "notices_from_responses",
    "notices_from_events",
    "notice_message",
)

logger = logging.getLogger(__name__)

# Who a message is for
CREDIT_SYSTEM = "credit_system"
CREDIT_OFFICER = "credit_officer"

# Status of a message for the credit officer when no address was configured at the time
NOT_SENT = "Not sent"

OVERRIDE = "credit.override"
EXTENSION_REQUESTED = "credit.extension_requested"
EXTENSION_APPROVED = "credit.extension_approved"
EXTENSION_DECLINED = "credit.extension_declined"
EXTENSION_WITHDRAWN = "credit.extension_withdrawn"

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS credit_messages (
    {seq_column}
    message_id   TEXT NOT NULL,
    recipient    TEXT NOT NULL,
    order_id     TEXT NOT NULL,
    message      TEXT NOT NULL,
    status       TEXT NOT NULL,
    attempts     INTEGER NOT NULL DEFAULT 0,
    detail       TEXT NOT NULL DEFAULT '',
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (message_id, recipient)
)
"""


@dataclass(frozen=True, kw_only=True)
class CreditNotice:
    """Something credit must hear about, and the order as it stood then."""

    event: str
    order: OrderSnapshot
    user_id: str
    at: datetime | None

    @property
    def message_id(self) -> str:
        """The same each time the notice is rebuilt, so that a repeat can be recognised."""
        return f"{self.order.order_id}-{self.order.version}"


@dataclass(frozen=True, kw_only=True)
class CreditMessage:
    """A message and whether it has been delivered.

    :param recipient: ``credit_system`` or ``credit_officer``.
    :param status: ``Pending``, ``Sent``, or ``Not sent`` if there was no address to send it to.
    :param detail: Where it was sent, or the latest error.
    """

    message_id: str
    recipient: str
    order_id: str
    message: dict[str, Any]
    status: str
    attempts: int
    detail: str
    updated_at: str

    @property
    def happened_at(self) -> str:
        """When what it reports happened. For a withdrawn request, when it was made."""
        times = (self.message.get(name) for name in ("accepted_at", "decided_at", "requested_at"))
        return next((time for time in times if time), "")


def _event(message: OrderMessage, order: OrderSnapshot) -> str:
    """Return the event an accepted message amounts to, or an empty string. ``order`` is the result."""
    if isinstance(message, AcceptOrder):
        return OVERRIDE if message.credit_override else ""
    if isinstance(message, RequestCreditExtension):
        return EXTENSION_REQUESTED
    if isinstance(message, DecideCreditExtension):
        return EXTENSION_APPROVED if message.approved else EXTENSION_DECLINED
    if order.credit_extension is not None:
        # An order that ends before it was accepted no longer needs the limit it asked for.
        # Accepting clears the hold, so a cancelled order still on hold was never accepted.
        if isinstance(message, (RejectOrder, DeclineCredit)) or (
            isinstance(message, CancelOrder) and order.credit_hold
        ):
            return EXTENSION_WITHDRAWN
    return ""


def notices_from_responses(responses: Iterable[OrderResponse]) -> tuple[CreditNotice, ...]:
    """Return what credit must hear about among the order book's responses."""
    return tuple(
        CreditNotice(event=event, order=r.snapshot, user_id=r.message.user_id, at=r.processed_at)
        for r in responses
        if r.accepted and r.snapshot is not None and (event := _event(r.message, r.snapshot))
    )


def notices_from_events(events: Iterable[LoggedEvent | tuple]) -> tuple[CreditNotice, ...]:
    """Return every notice in the event log, so one missed before a crash is still sent."""
    orders: dict[str, OrderSnapshot] = {}
    found: list[CreditNotice] = []
    for item in events:
        message, accepted, _reason, at = LoggedEvent(*item)
        if not accepted:
            continue
        updated, failure = apply_message(orders.get(message.order_id), message, at=at)
        if failure or updated is None:
            continue
        orders[updated.order_id] = updated
        if event := _event(message, updated):
            found.append(CreditNotice(event=event, order=updated, user_id=message.user_id, at=at))
    return tuple(found)


def _time(at: datetime | None) -> str | None:
    return at.isoformat() if at else None


def notice_message(notice: CreditNotice, rules: CreditRules) -> dict[str, Any]:
    """Return the message that tells credit about a notice.

    ``value`` is null if the order can no longer be valued, which only happens if the product
    data or reference prices changed since.
    """
    order, details, extension = notice.order, notice.order.details, notice.order.credit_extension
    message: dict[str, Any] = {
        "event": notice.event,
        "message_id": notice.message_id,
        "order_id": order.order_id,
        "counterparty_symbol": details.counterparty,
        "instrument": details.instrument,
        "side": details.side,
        "quantity": details.quantity,
        "unit": details.unit,
        "price": details.price,
        "delivery_period": details.delivery_period,
        **({"option_type": details.option_type, "strike": details.strike} if details.option_type else {}),
        "entered_by": order.created_by,
    }
    if notice.event == OVERRIDE:
        try:
            value, currency = order_value(order, rules)
        except ValueError as exc:
            logger.warning("Credit override for order %s is reported without a value: %s", order.order_id, exc)
            value, currency = None, None
        approvals = [
            {"approval": a.approval, "user_id": a.user_id, "reason": a.reason, "approved_at": _time(a.at)}
            for a in order.credit_approvals
        ]
        return message | {
            "value": value,
            "currency": currency,
            "accepted_by": notice.user_id,
            "accepted_at": _time(notice.at),
            "approvals": approvals,
        }

    assert extension is not None
    return message | {
        **asdict(extension.terms),
        "requested_by": extension.requested_by,
        "requested_at": _time(extension.requested_at),
        "reason": extension.reason,
        "decided_by": extension.decided_by or None,
        "decided_at": _time(extension.decided_at),
        "decision_reason": extension.decision_reason or None,
    }


class CreditMessageStore:
    """Keeps each message until it has been delivered.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`.
    :param email_officer: Whether there is an address to send requests for an extension to.
    """

    def __init__(self, db: str | Database, rules: CreditRules, *, email_officer: bool = False):
        self._db = get_database(db)
        self._rules = rules
        self._email_officer = email_officer
        self._db.create(_CREATE_TABLE_SQL.format(seq_column=self._db.seq_column))

    def add(self, notices: Iterable[CreditNotice]) -> None:
        """Store the messages for each notice. One already stored is left as it is.

        A request that arrives while there is no address for the officer is stored as ``Not sent``, so
        that adding an address later does not email every past request.
        """
        for notice in notices:
            self._insert(notice, CREDIT_SYSTEM, PENDING)
            if notice.event == EXTENSION_REQUESTED:
                self._insert(notice, CREDIT_OFFICER, PENDING if self._email_officer else NOT_SENT)

    def _insert(self, notice: CreditNotice, recipient: str, status: str) -> None:
        self._db.execute(
            "INSERT INTO credit_messages (message_id, recipient, order_id, message, status, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(message_id, recipient) DO NOTHING",
            (
                notice.message_id,
                recipient,
                notice.order.order_id,
                json.dumps(notice_message(notice, self._rules)),
                status,
                datetime.now(timezone.utc).isoformat(),
            ),
        )

    def messages(self, *, undelivered_to: str = "") -> list[CreditMessage]:
        """Return every message, oldest first, or only those one recipient is still waiting for."""
        where, params = (
            ("WHERE m.status = ? AND m.recipient = ?", (PENDING, undelivered_to)) if undelivered_to else ("", ())
        )
        rows = self._db.query(
            "SELECT m.message_id, m.recipient, m.order_id, m.message, m.status, m.attempts, m.detail, m.updated_at "
            f"FROM credit_messages m {where} ORDER BY {self._db.row_order('m')}",
            params,
        )
        return [CreditMessage(**{**row, "message": json.loads(row["message"])}) for row in rows]

    def record_delivery(self, message_id: str, recipient: str, *, sent: bool, detail: str) -> None:
        """Record one delivery attempt."""
        self._db.execute(
            "UPDATE credit_messages SET status = ?, attempts = attempts + 1, detail = ?, updated_at = ? "
            "WHERE message_id = ? AND recipient = ?",
            (SENT if sent else PENDING, detail, datetime.now(timezone.utc).isoformat(), message_id, recipient),
        )
