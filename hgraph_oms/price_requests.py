"""
Price requests: Sales asks the desk for a price, a trader answers, and the answer can become an order.

A request changes nothing in the order book.  A trader quotes a price that stands until a set time, and may
quote again or decline.  Placing the order uses up the quote, so one quote can never become two orders.
"""

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from hgraph_oms.db import Database, get_database

__all__ = (
    "ASKED",
    "QUOTED",
    "ORDERED",
    "DECLINED",
    "WITHDRAWN",
    "MAX_VALID_MINUTES",
    "PriceRequest",
    "PriceRequestStore",
    "why_not_orderable",
)

ASKED = "Asked"
QUOTED = "Quoted"
ORDERED = "Ordered"
DECLINED = "Declined"
WITHDRAWN = "Withdrawn"

MAX_VALID_MINUTES = 24 * 60

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS price_requests (
    {seq_column}
    request_id   TEXT PRIMARY KEY,
    status       TEXT NOT NULL,
    fields       TEXT NOT NULL,
    note         TEXT NOT NULL DEFAULT '',
    asked_by     TEXT NOT NULL,
    asked_at     TEXT NOT NULL,
    price        TEXT NOT NULL DEFAULT '',
    valid_until  TEXT NOT NULL DEFAULT '',
    quoted_by    TEXT NOT NULL DEFAULT '',
    quoted_at    TEXT NOT NULL DEFAULT '',
    closed_by    TEXT NOT NULL DEFAULT '',
    closed_at    TEXT NOT NULL DEFAULT '',
    order_id     TEXT NOT NULL DEFAULT '',
    reason       TEXT NOT NULL DEFAULT ''
)
"""
_COLUMNS = (
    "request_id, status, fields, note, asked_by, asked_at, price, valid_until, quoted_by, quoted_at, "
    "closed_by, closed_at, order_id, reason"
)


@dataclass(frozen=True, kw_only=True)
class PriceRequest:
    """A price asked for, and the answer.

    :param fields: What is to be priced, as the API's order fields without a price.
    :param note: Anything the asker told the trader.
    :param price: The latest quote, exactly as the trader gave it.
    :param valid_until: When that quote lapses, in UTC.
    :param closed_by: Who placed the order, declined or withdrew.
    :param order_id: The order placed on the quote.
    :param reason: Why it was declined or withdrawn.
    """

    request_id: str
    status: str
    fields: dict[str, Any]
    note: str = ""
    asked_by: str
    asked_at: str
    price: str = ""
    valid_until: str = ""
    quoted_by: str = ""
    quoted_at: str = ""
    closed_by: str = ""
    closed_at: str = ""
    order_id: str = ""
    reason: str = ""


def _text(moment: datetime) -> str:
    # Always the same length, so that the database can compare two times as text
    return moment.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _now() -> datetime:
    return datetime.now(timezone.utc)


def why_not_orderable(request: PriceRequest, *, price: str, now: datetime | None = None) -> str:
    """Return why an order cannot be placed at ``price``, the quote the user saw, or an empty string."""
    if request.status == ASKED:
        return f"Price request {request.request_id} has not been priced yet"
    if request.status != QUOTED:
        return f"Price request {request.request_id} is already {request.status.lower()}"
    if request.valid_until <= _text(now or _now()):
        return "The quote has expired. Ask the trader for a new price"
    if request.price != price:
        return f"The trader has changed the price to {request.price}"
    return ""


class PriceRequestStore:
    """Store of price requests.  Each change is atomic: of two people acting at once, only one succeeds.

    The methods that change a request return ``None`` if its status no longer allows the change.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`.
        The table is created if it does not exist.
    """

    def __init__(self, db: str | Database):
        self._db = get_database(db)
        self._db.create(_CREATE_TABLE_SQL.format(seq_column=self._db.seq_column))

    def ask(self, fields: dict[str, Any], *, asked_by: str, note: str = "") -> PriceRequest:
        request = PriceRequest(
            request_id=f"PRQ-{uuid.uuid4().hex[:8].upper()}",
            status=ASKED,
            fields=dict(fields),
            note=note,
            asked_by=asked_by,
            asked_at=_text(_now()),
        )
        self._db.execute(
            "INSERT INTO price_requests (request_id, status, fields, note, asked_by, asked_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (request.request_id, ASKED, json.dumps(request.fields), note, asked_by, request.asked_at),
        )
        return request

    def get(self, request_id: str) -> PriceRequest | None:
        rows = self._query("WHERE request_id = ?", (request_id,))
        return rows[0] if rows else None

    def requests(self, *, status: str | None = None) -> list[PriceRequest]:
        """Return requests, newest first, optionally only those with ``status``."""
        if status is None:
            return self._query("", ())
        return self._query("WHERE status = ?", (status,))

    def quote(self, request_id: str, *, price: str, valid_minutes: int, quoted_by: str) -> PriceRequest | None:
        """Give a price, or replace the last one."""
        now = _now()
        return self._change(
            request_id,
            "status = ?, price = ?, valid_until = ?, quoted_by = ?, quoted_at = ?",
            (QUOTED, price, _text(now + timedelta(minutes=valid_minutes)), quoted_by, _text(now)),
            "status IN (?, ?)",
            (ASKED, QUOTED),
        )

    def ask_again(self, request_id: str, *, asked_by: str) -> PriceRequest | None:
        """Ask for a fresh price, giving up the one quoted."""
        return self._change(
            request_id,
            "status = ?, asked_by = ?, asked_at = ?, price = '', valid_until = '', quoted_by = '', quoted_at = ''",
            (ASKED, asked_by, _text(_now())),
            "status = ?",
            (QUOTED,),
        )

    def order(self, request_id: str, *, price: str, order_id: str, ordered_by: str) -> PriceRequest | None:
        """Use up the quote for an order, if it still stands at ``price``."""
        now = _text(_now())
        return self._change(
            request_id,
            "status = ?, order_id = ?, closed_by = ?, closed_at = ?",
            (ORDERED, order_id, ordered_by, now),
            "status = ? AND price = ? AND valid_until > ?",
            (QUOTED, price, now),
        )

    def undo_order(self, request_id: str, *, order_id: str) -> PriceRequest | None:
        """Give the quote back, for when its order could not be submitted at all."""
        return self._change(
            request_id,
            "status = ?, order_id = '', closed_by = '', closed_at = ''",
            (QUOTED,),
            "status = ? AND order_id = ?",
            (ORDERED, order_id),
        )

    def close(self, request_id: str, status: str, *, closed_by: str, reason: str = "") -> PriceRequest | None:
        """Decline or withdraw a request that has not become an order."""
        if status not in (DECLINED, WITHDRAWN):
            raise ValueError(f"A price request can only be closed as {DECLINED} or {WITHDRAWN}")
        return self._change(
            request_id,
            "status = ?, closed_by = ?, closed_at = ?, reason = ?",
            (status, closed_by, _text(_now()), reason),
            "status IN (?, ?)",
            (ASKED, QUOTED),
        )

    def _change(
        self, request_id: str, values: str, params: tuple, condition: str, condition_params: tuple
    ) -> PriceRequest | None:
        changed = self._db.execute(
            f"UPDATE price_requests SET {values} WHERE request_id = ? AND {condition}",
            (*params, request_id, *condition_params),
        )
        return self.get(request_id) if changed == 1 else None

    def _query(self, where: str, params: tuple) -> list[PriceRequest]:
        rows = self._db.query(
            f"SELECT {_COLUMNS} FROM price_requests {where} ORDER BY {self._db.row_order()} DESC", params
        )
        return [PriceRequest(**{**row, "fields": json.loads(row["fields"])}) for row in rows]
