"""
Books trade tickets through the booking pipeline and records the outcome.

:class:`TradeBooker` is the engine's trade sink.  For each ticket it builds the
pipeline input, maps it to the FpML-like trade message and writes it to the
output directory — the same steps as ``hgraph-tools book`` — then records in
the database whether the trade was booked or why it failed.

Booking is idempotent per trade ID and version: a ticket that is already booked is
skipped, and one that failed is tried again.  That lets the engine re-offer every fill,
correction and cancellation from its event log on start without creating duplicates.

The ETRM is only told of changes to trades it has.  If no earlier version of a trade
could be booked, a corrected one is booked as a new trade and a cancelled one is not sent.
"""

import logging
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Iterable

from hgraph_oms.db import Database, get_database
from hgraph_oms.trades import CANCEL, DEFAULT_PRODUCTS, NEW, ProductSpec, TradeTicket, ticket_to_trade_data

__all__ = ("BOOKED", "FAILED", "NOT_NEEDED", "PENDING", "SENT", "TradeBooking", "init_booking_db", "TradeBooker")

logger = logging.getLogger(__name__)

BOOKED = "Booked"
FAILED = "Failed"
# Cancelled before it was ever booked, so there is nothing to tell the ETRM
NOT_NEEDED = "Not needed"

# Delivery states of a booked trade
PENDING = "Pending"
SENT = "Sent"

# One row per version of a trade: the fill, then each correction and the cancellation
_CREATE_VERSIONS_SQL = """
CREATE TABLE IF NOT EXISTS trade_versions (
    {seq_column}
    trade_id       TEXT NOT NULL,
    version        INTEGER NOT NULL,
    trade_type     TEXT NOT NULL,
    order_id       TEXT NOT NULL,
    fill_id        TEXT NOT NULL,
    quantity       DOUBLE PRECISION NOT NULL,
    price          DOUBLE PRECISION NOT NULL,
    portfolio      TEXT,
    book           TEXT,
    executed_at    TEXT NOT NULL DEFAULT '',
    changed_by     TEXT NOT NULL DEFAULT '',
    change_reason  TEXT NOT NULL DEFAULT '',
    status         TEXT NOT NULL,
    detail         TEXT NOT NULL DEFAULT '',
    updated_at     TEXT NOT NULL,
    PRIMARY KEY (trade_id, version)
)
"""
_CREATE_IDX_ORDER_ID = "CREATE INDEX IF NOT EXISTS idx_trade_versions_order_id ON trade_versions (order_id)"

# One row per booked version that has been offered to the downstream system at least once
_CREATE_DELIVERIES_SQL = """
CREATE TABLE IF NOT EXISTS trade_version_deliveries (
    trade_id     TEXT NOT NULL,
    version      INTEGER NOT NULL,
    status       TEXT NOT NULL,
    attempts     INTEGER NOT NULL DEFAULT 0,
    detail       TEXT NOT NULL DEFAULT '',
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (trade_id, version)
)
"""

# Before trades could be corrected they were kept in these tables, one row each.  Without the copy, every
# trade would be booked and sent again after an upgrade
_COPY_OLD_BOOKINGS = (
    "INSERT INTO trade_versions (trade_id, version, trade_type, order_id, fill_id, quantity, price, executed_at, "
    f"status, detail, updated_at) SELECT trade_id, 1, '{NEW}', order_id, fill_id, quantity, price, executed_at, "
    "status, detail, updated_at FROM trade_bookings WHERE true ORDER BY {row_order} ON CONFLICT DO NOTHING"
)
_COPY_OLD_DELIVERIES = (
    "INSERT INTO trade_version_deliveries (trade_id, version, status, attempts, detail, updated_at) "
    "SELECT trade_id, 1, status, attempts, detail, updated_at FROM trade_deliveries WHERE true ON CONFLICT DO NOTHING"
)

_COLUMNS = (
    "trade_id, version, trade_type, order_id, fill_id, quantity, price, portfolio, book, executed_at, "
    "changed_by, change_reason, status, detail, updated_at"
)
_UPSERT = (
    f"INSERT INTO trade_versions ({_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(trade_id, version) DO UPDATE SET trade_type = excluded.trade_type, order_id = excluded.order_id, "
    "fill_id = excluded.fill_id, quantity = excluded.quantity, price = excluded.price, "
    "portfolio = excluded.portfolio, book = excluded.book, "
    "executed_at = excluded.executed_at, changed_by = excluded.changed_by, change_reason = excluded.change_reason, "
    "status = excluded.status, detail = excluded.detail, updated_at = excluded.updated_at"
)
_SELECT = (
    f"SELECT {', '.join('b.' + column for column in _COLUMNS.split(', '))}, "
    "COALESCE(d.status, '') AS delivery_status, COALESCE(d.attempts, 0) AS delivery_attempts, "
    "COALESCE(d.detail, '') AS delivery_detail, COALESCE(d.updated_at, '') AS delivery_updated_at "
    "FROM trade_versions b "
    "LEFT JOIN trade_version_deliveries d ON d.trade_id = b.trade_id AND d.version = b.version "
    "JOIN (SELECT t.trade_id, MAX(t.version) AS latest, MIN({row_order}) AS first_row "
    "FROM trade_versions t GROUP BY t.trade_id) v ON v.trade_id = b.trade_id"
)


@dataclass(frozen=True, kw_only=True)
class TradeBooking:
    """The booking outcome of one version of a trade.

    :param trade_type: What the message to the ETRM says: a new, amended or cancelled trade.
    :param portfolio: The portfolio it is in.  This and ``book`` are ``None`` on a trade booked before they were
        recorded here, until its ticket is offered again, which the engine does on start.
    :param status: :data:`BOOKED`, :data:`FAILED` or :data:`NOT_NEEDED`.
    :param detail: The booked file's path, or why it was not booked.
    :param delivery_status: ``Sent`` once the downstream system has acknowledged the trade, ``Pending``
        while delivery is being retried, empty if delivery has not been attempted.
    :param delivery_detail: Where the trade was sent, or the latest delivery error.
    """

    trade_id: str
    order_id: str
    fill_id: str
    quantity: float
    price: float
    executed_at: str
    status: str
    detail: str
    updated_at: str
    version: int = 1
    trade_type: str = NEW
    changed_by: str = ""
    change_reason: str = ""
    portfolio: str | None = None
    book: str | None = None
    delivery_status: str = ""
    delivery_attempts: int = 0
    delivery_detail: str = ""
    delivery_updated_at: str = ""

    @property
    def cancelled(self) -> bool:
        return self.trade_type == CANCEL


def init_booking_db(db: str | Database) -> None:
    """Create the booking tables if they do not exist, and bring over trades booked before they did.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`.
    """
    database = get_database(db)
    database.create(
        _CREATE_VERSIONS_SQL.format(seq_column=database.seq_column),
        _CREATE_IDX_ORDER_ID,
        _CREATE_DELIVERIES_SQL,
    )
    if database.has_table("trade_bookings"):
        with database.transaction() as tx:
            tx.execute(_COPY_OLD_DELIVERIES)
            tx.execute(_COPY_OLD_BOOKINGS.format(row_order=database.row_order()))


class TradeBooker:
    """Books tickets into ``output_dir`` and records each outcome in the database.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`,
        for the booking records.
    :param output_dir: Directory the booked trade messages are written to.
    :param internal_party: Our own legal entity on every trade.
    :param products: Product reference data used to resolve instrument names.
    """

    def __init__(
        self,
        db: str | Database,
        output_dir: str,
        *,
        internal_party: str,
        products: Iterable[ProductSpec] = DEFAULT_PRODUCTS,
    ):
        self._db = get_database(db)
        self.output_dir = output_dir
        self.internal_party = internal_party
        self.products = tuple(products)
        init_booking_db(self._db)

    def book(self, tickets: Iterable[TradeTicket]) -> list[TradeBooking]:
        """Book each ticket that is not already dealt with and return the outcomes of those attempted.

        Never raises for a ticket that cannot be booked; the failure is recorded instead.
        """
        outcomes = []
        for ticket in tickets:
            versions = self.history(ticket.trade_id)
            if any(v.version == ticket.version and v.book is None for v in versions):
                self._db.execute(
                    "UPDATE trade_versions SET portfolio = ?, book = ? WHERE trade_id = ? AND version = ?",
                    (ticket.portfolio, ticket.book, ticket.trade_id, ticket.version),
                )
            # One that failed is not tried again once a later version has been dealt with
            if any(v.status != FAILED and v.version >= ticket.version for v in versions):
                continue
            if ticket.trade_type != NEW and not any(v.status == BOOKED for v in versions):
                if ticket.trade_type == CANCEL:
                    detail = "Cancelled before it was booked, so there was nothing to send"
                    outcomes.append(self._record(ticket, NOT_NEEDED, detail))
                    continue
                ticket = replace(ticket, trade_type=NEW)
            try:
                status, detail = BOOKED, self._book_one(ticket)
                logger.info("Booked trade %s version %d to %s", ticket.trade_id, ticket.version, detail)
            except Exception as exc:
                status, detail = FAILED, str(exc)
                logger.error("Trade %s version %d could not be booked: %s", ticket.trade_id, ticket.version, exc)
            outcomes.append(self._record(ticket, status, detail))
        return outcomes

    def get(self, trade_id: str) -> TradeBooking | None:
        """Return the latest version of a trade."""
        versions = self.history(trade_id)
        return versions[-1] if versions else None

    def history(self, trade_id: str) -> list[TradeBooking]:
        """Return every version of a trade, oldest first."""
        return self._query("WHERE b.trade_id = ?", (trade_id,))

    def bookings(
        self, *, order_id: str | None = None, status: str | None = None, undelivered: bool = False
    ) -> list[TradeBooking]:
        """Return the latest version of each trade, oldest trade first.

        :param order_id: Only this order's trades.
        :param status: Only trades with this booking status.
        :param undelivered: Every booked version, not just the latest, that the downstream system has not
            yet acknowledged.
        """
        clauses: list[str] = [] if undelivered else ["b.version = v.latest"]
        params: list[str] = []
        if order_id is not None:
            clauses.append("b.order_id = ?")
            params.append(order_id)
        if status is not None:
            clauses.append("b.status = ?")
            params.append(status)
        if undelivered:
            clauses.append(f"b.status = '{BOOKED}' AND COALESCE(d.status, '') != '{SENT}'")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        return self._query(where, tuple(params))

    def record_delivery(self, trade_id: str, *, sent: bool, detail: str, version: int = 1) -> None:
        """Record one delivery attempt for a booked trade.

        :param sent: ``True`` if the downstream system acknowledged the trade; otherwise it stays pending.
        :param detail: Where it was sent, or why the attempt failed.
        """
        self._db.execute(
            "INSERT INTO trade_version_deliveries (trade_id, version, status, attempts, detail, updated_at) "
            "VALUES (?, ?, ?, 1, ?, ?) ON CONFLICT(trade_id, version) DO UPDATE SET status = excluded.status, "
            "attempts = trade_version_deliveries.attempts + 1, detail = excluded.detail, updated_at = excluded.updated_at",
            (trade_id, version, SENT if sent else PENDING, detail, datetime.now(timezone.utc).isoformat()),
        )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _book_one(self, ticket: TradeTicket) -> str:
        """Map and write one trade; return the booked file's path."""
        from hgraph_trade.hgraph_trade_booker.trade_booker import book_trades_batch
        from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model

        trade_data = ticket_to_trade_data(ticket, internal_party=self.internal_party, products=self.products)
        messages = map_trade_to_model(trade_data, fail_fast=True)
        if len(messages) != 1:
            raise ValueError(f"Expected one trade message, mapping produced {len(messages)}")

        result = book_trades_batch(messages, self.output_dir)
        if result["quarantined"] or not result["booked"]:
            raise IOError(f"Trade could not be written to {self.output_dir}")
        return result["booked"][0]

    def _record(self, ticket: TradeTicket, status: str, detail: str) -> TradeBooking:
        booking = TradeBooking(
            trade_id=ticket.trade_id,
            version=ticket.version,
            trade_type=ticket.trade_type,
            changed_by=ticket.changed_by,
            change_reason=ticket.change_reason,
            order_id=ticket.order_id,
            fill_id=ticket.fill_id,
            quantity=ticket.quantity,
            price=ticket.price,
            portfolio=ticket.portfolio,
            book=ticket.book,
            executed_at=ticket.executed_at.isoformat() if ticket.executed_at else "",
            status=status,
            detail=detail,
            updated_at=datetime.now(timezone.utc).isoformat(),
        )
        self._db.execute(_UPSERT, tuple(getattr(booking, column) for column in _COLUMNS.split(", ")))
        return booking

    def _query(self, where: str, params: tuple) -> list[TradeBooking]:
        select = _SELECT.format(row_order=self._db.row_order("t"))
        rows = self._db.query(f"{select} {where} ORDER BY v.first_row, b.version", params)
        return [TradeBooking(**row) for row in rows]
