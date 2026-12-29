"""
Reports of credit overrides, for the credit system.

The credit system is the source of truth for credit, so it must hear of every
order accepted without a limit.  An :class:`OverrideReport` is built from the
accepted message and can be rebuilt from the event log.
:class:`OverrideReportStore` keeps the reports as an outbox until the credit
system has acknowledged them (see :mod:`hgraph_oms.delivery`).
"""

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterable

from hgraph_oms.booking import PENDING, SENT
from hgraph_oms.db import Database, get_database
from hgraph_oms.event_log import LoggedEvent
from hgraph_oms.exposure import CreditRules, order_value
from hgraph_oms.model import AcceptOrder, OrderResponse, OrderSnapshot
from hgraph_oms.state_machine import apply_message

__all__ = (
    "AcceptedOverride",
    "OverrideReport",
    "OverrideReportStore",
    "overrides_from_responses",
    "overrides_from_events",
    "override_message",
)

logger = logging.getLogger(__name__)

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS credit_override_reports (
    {seq_column}
    order_id     TEXT PRIMARY KEY,
    message      TEXT NOT NULL,
    status       TEXT NOT NULL,
    attempts     INTEGER NOT NULL DEFAULT 0,
    detail       TEXT NOT NULL DEFAULT '',
    updated_at   TEXT NOT NULL
)
"""


@dataclass(frozen=True, kw_only=True)
class AcceptedOverride:
    """An order as it stood when it was accepted without a credit limit."""

    order: OrderSnapshot
    accepted_by: str
    accepted_at: datetime | None


@dataclass(frozen=True, kw_only=True)
class OverrideReport:
    """A report and whether the credit system has acknowledged it.

    :param status: ``Pending`` or ``Sent``.
    :param detail: Where it was sent, or the latest error.
    """

    order_id: str
    message: dict[str, Any]
    status: str
    attempts: int
    detail: str
    updated_at: str


def overrides_from_responses(responses: Iterable[OrderResponse]) -> tuple[AcceptedOverride, ...]:
    """Return the overrides among the order book's responses."""
    return tuple(
        AcceptedOverride(order=r.snapshot, accepted_by=r.message.user_id, accepted_at=r.processed_at)
        for r in responses
        if r.accepted and isinstance(r.message, AcceptOrder) and r.message.credit_override and r.snapshot is not None
    )


def overrides_from_events(events: Iterable[LoggedEvent | tuple]) -> tuple[AcceptedOverride, ...]:
    """Return every override in the event log, so one missed before a crash is still reported."""
    orders: dict[str, OrderSnapshot] = {}
    found: list[AcceptedOverride] = []
    for event in events:
        message, accepted, _reason, at = LoggedEvent(*event)
        if not accepted:
            continue
        updated, failure = apply_message(orders.get(message.order_id), message, at=at)
        if failure or updated is None:
            continue
        orders[updated.order_id] = updated
        if isinstance(message, AcceptOrder) and message.credit_override:
            found.append(AcceptedOverride(order=updated, accepted_by=message.user_id, accepted_at=at))
    return tuple(found)


def override_message(override: AcceptedOverride, rules: CreditRules) -> dict[str, Any]:
    """Return the message that tells the credit system about an override.

    ``value`` is null if the order can no longer be valued, which only happens if the product
    data or reference prices changed since it was accepted.
    """
    order, details = override.order, override.order.details
    try:
        value, currency = order_value(order, rules)
    except ValueError as exc:
        logger.warning("Credit override for order %s is reported without a value: %s", order.order_id, exc)
        value, currency = None, None
    return {
        "event": "credit.override",
        "order_id": order.order_id,
        "counterparty_symbol": details.counterparty,
        "value": value,
        "currency": currency,
        "instrument": details.instrument,
        "side": details.side,
        "quantity": details.quantity,
        "unit": details.unit,
        "price": details.price,
        "delivery_period": details.delivery_period,
        "entered_by": order.created_by,
        "accepted_by": override.accepted_by,
        "accepted_at": override.accepted_at.isoformat() if override.accepted_at else None,
        "approvals": [
            {
                "approval": a.approval,
                "user_id": a.user_id,
                "reason": a.reason,
                "approved_at": a.at.isoformat() if a.at else None,
            }
            for a in order.credit_approvals
        ],
    }


class OverrideReportStore:
    """Keeps each override report until it has been delivered.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`.
    """

    def __init__(self, db: str | Database, rules: CreditRules):
        self._db = get_database(db)
        self._rules = rules
        self._db.create(_CREATE_TABLE_SQL.format(seq_column=self._db.seq_column))

    def add(self, overrides: Iterable[AcceptedOverride]) -> None:
        """Store a report for each override. One already stored is left as it is."""
        for override in overrides:
            self._db.execute(
                "INSERT INTO credit_override_reports (order_id, message, status, updated_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT(order_id) DO NOTHING",
                (
                    override.order.order_id,
                    json.dumps(override_message(override, self._rules)),
                    PENDING,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

    def reports(self, *, undelivered: bool = False) -> list[OverrideReport]:
        """Return the reports, oldest first, or only those not yet acknowledged."""
        where = f"WHERE r.status != '{SENT}'" if undelivered else ""
        rows = self._db.query(
            "SELECT r.order_id, r.message, r.status, r.attempts, r.detail, r.updated_at "
            f"FROM credit_override_reports r {where} ORDER BY {self._db.row_order('r')}"
        )
        return [OverrideReport(**{**dict(row), "message": json.loads(row["message"])}) for row in rows]

    def record_delivery(self, order_id: str, *, sent: bool, detail: str) -> None:
        """Record one delivery attempt."""
        self._db.execute(
            "UPDATE credit_override_reports SET status = ?, attempts = attempts + 1, detail = ?, updated_at = ? "
            "WHERE order_id = ?",
            (SENT if sent else PENDING, detail, datetime.now(timezone.utc).isoformat(), order_id),
        )
