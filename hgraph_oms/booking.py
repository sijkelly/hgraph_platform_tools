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

A version the ETRM refused can be sent again, under the same trade ID and version, which is how the ETRM side
recognises one it has booked in the meantime.  See :func:`to_resend` for when that is not safe.
"""

import logging
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Iterable, Sequence

from hgraph_oms.db import Database, get_database
from hgraph_oms.trade_replies import ACKNOWLEDGED, REJECTED, WAITING, TradeReply
from hgraph_oms.trades import CANCEL, DEFAULT_PRODUCTS, NEW, ProductSpec, TradeTicket, ticket_to_trade_data

__all__ = (
    "BOOKED",
    "FAILED",
    "NOT_NEEDED",
    "PENDING",
    "SENT",
    "TradeBooking",
    "init_booking_db",
    "TradeResend",
    "unconfirmed",
    "to_resend",
    "TradeBooker",
)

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

# One row per version sent somewhere that answers: waiting for the answer, or what it was
_CREATE_REPLIES_SQL = """
CREATE TABLE IF NOT EXISTS trade_version_replies (
    trade_id     TEXT NOT NULL,
    version      INTEGER NOT NULL,
    status       TEXT NOT NULL,
    deal_number  TEXT NOT NULL DEFAULT '',
    detail       TEXT NOT NULL DEFAULT '',
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (trade_id, version)
)
"""

# One row each time a person had a refused version sent again
_CREATE_RESENDS_SQL = """
CREATE TABLE IF NOT EXISTS trade_version_resends (
    {seq_column}
    trade_id     TEXT NOT NULL,
    version      INTEGER NOT NULL,
    refusal      TEXT NOT NULL,
    resent_by    TEXT NOT NULL,
    reason       TEXT NOT NULL,
    resent_at    TEXT NOT NULL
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
_RESEND_COLUMNS = "trade_id, version, refusal, resent_by, reason, resent_at"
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
    "COALESCE(d.detail, '') AS delivery_detail, COALESCE(d.updated_at, '') AS delivery_updated_at, "
    "COALESCE(r.status, '') AS reply_status, COALESCE(r.deal_number, '') AS deal_number, "
    "COALESCE(r.detail, '') AS reply_detail, COALESCE(r.updated_at, '') AS reply_updated_at "
    "FROM trade_versions b "
    "LEFT JOIN trade_version_deliveries d ON d.trade_id = b.trade_id AND d.version = b.version "
    "LEFT JOIN trade_version_replies r ON r.trade_id = b.trade_id AND r.version = b.version "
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
    :param reply_status: What the ETRM said: ``Acknowledged``, ``Rejected``, or ``Waiting`` for its answer.  Empty if
        no answer is expected.
    :param deal_number: The ETRM's number for the deal, once it has given one.
    :param reply_detail: Why the ETRM rejected it, or what is odd about its answer.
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
    reply_status: str = ""
    deal_number: str = ""
    reply_detail: str = ""
    reply_updated_at: str = ""

    @property
    def cancelled(self) -> bool:
        return self.trade_type == CANCEL


@dataclass(frozen=True, kw_only=True)
class TradeResend:
    """One time a refused version was sent again.

    :param refusal: Why the ETRM had refused it.
    :param reason: What the person said had been put right.
    """

    trade_id: str
    version: int
    refusal: str
    resent_by: str
    reason: str
    resent_at: str


def unconfirmed(versions: Sequence[TradeBooking]) -> list[TradeBooking]:
    """Return the versions of one trade, given oldest first, that leave us and the ETRM apart or unsure.

    Acknowledging a version settles those before it.  A cancelled trade the ETRM never took is settled too.
    """
    acknowledged = [n for n, v in enumerate(versions) if v.reply_status == ACKNOWLEDGED]
    if not acknowledged and versions and versions[-1].cancelled:
        if all(v.reply_status == REJECTED for v in versions if v.status == BOOKED):
            return []
    later = versions[acknowledged[-1] + 1 :] if acknowledged else versions
    return [v for v in later if v.reply_status in (WAITING, REJECTED)]


def to_resend(versions: Sequence[TradeBooking]) -> list[TradeBooking]:
    """Return the versions of one trade, given oldest first, to send again so that the ETRM has it as it stands.

    Only refused ones, and only while there is no version that the ETRM may have booked without our knowing.

    :raises ValueError: If sending it again is not safe, or there is nothing to send.
    """
    if not versions:
        raise ValueError("There is no such trade")
    latest = versions[-1]
    if latest.status == FAILED:
        raise ValueError(f"Version {latest.version} could not be booked here, so put that right first")
    if latest.cancelled and not any(v.reply_status == ACKNOWLEDGED for v in versions):
        raise ValueError("It has been cancelled, and the ETRM has not booked it")
    left = unconfirmed(versions)
    if waiting := [v.version for v in left if v.reply_status == WAITING]:
        raise ValueError(f"The ETRM has not answered for version {waiting[0]} yet, so it may have booked it")
    # One that is being sent already is not sent twice
    if refused := [v for v in left if v.delivery_status == SENT]:
        return refused
    if any(v.status == BOOKED and v.delivery_status != SENT for v in versions):
        raise ValueError("It is already waiting to be sent, and is tried again by itself")
    raise ValueError("The ETRM has not refused it")


def init_booking_db(db: str | Database) -> None:
    """Create the booking tables if they do not exist, and bring over trades booked before they did.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`.
    """
    database = get_database(db)
    database.create(
        _CREATE_VERSIONS_SQL.format(seq_column=database.seq_column),
        _CREATE_IDX_ORDER_ID,
        _CREATE_DELIVERIES_SQL,
        _CREATE_REPLIES_SQL,
        _CREATE_RESENDS_SQL.format(seq_column=database.seq_column),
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

    def expect_reply(self, trade_id: str, *, version: int = 1) -> None:
        """Note that the ETRM owes an answer for this version, unless it has already given one."""
        self._db.execute(
            "INSERT INTO trade_version_replies (trade_id, version, status, updated_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(trade_id, version) DO NOTHING",
            (trade_id, version, WAITING, datetime.now(timezone.utc).isoformat()),
        )

    def record_reply(self, reply: TradeReply) -> bool:
        """Record the ETRM's answer for one version of a trade.

        A rejection can be followed by an acknowledgement, once someone has put right what was wrong.  An
        acknowledgement stands: the deal exists, so a later rejection can only be of a repeat.

        :returns: ``False`` if there is no such version here.
        """
        key = (reply.trade_id, reply.version)
        if not self._db.query("SELECT 1 AS found FROM trade_versions WHERE trade_id = ? AND version = ?", key):
            return False
        self._db.execute(
            "INSERT INTO trade_version_replies (trade_id, version, status, deal_number, detail, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(trade_id, version) DO UPDATE SET status = excluded.status, "
            "deal_number = excluded.deal_number, detail = excluded.detail, updated_at = excluded.updated_at "
            f"WHERE trade_version_replies.status != '{ACKNOWLEDGED}'",
            (
                *key,
                ACKNOWLEDGED if reply.accepted else REJECTED,
                reply.deal_number,
                reply.reason,
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        if reply.accepted:
            # It may have been about to be sent again
            self._db.execute(
                "UPDATE trade_version_deliveries SET status = ? WHERE trade_id = ? AND version = ? AND status = ?",
                (SENT, *key, PENDING),
            )
        else:
            logger.error("The ETRM rejected trade %s version %d: %s", *key, reply.reason)
            return True
        (kept,) = self._db.query(
            "SELECT deal_number FROM trade_version_replies WHERE trade_id = ? AND version = ?", key
        )
        if kept["deal_number"] != reply.deal_number:
            detail = f"Also acknowledged as deal {reply.deal_number}: it may be booked twice"
            logger.error("Trade %s version %d, deal %s: %s", *key, kept["deal_number"], detail)
            self._db.execute(
                "UPDATE trade_version_replies SET detail = ? WHERE trade_id = ? AND version = ?", (detail, *key)
            )
        return True

    def resend(self, trade_id: str, *, user_id: str, reason: str) -> list[TradeResend]:
        """Put the refused versions of a trade back in the outbox, for the publisher to send again.

        All of them or none.  If two people ask at once, or the ETRM answers meanwhile, only the first counts.

        :raises ValueError: As for :func:`to_resend`, or if no reason is given.
        """
        if not reason.strip():
            raise ValueError("A reason is required")
        now = datetime.now(timezone.utc).isoformat()
        resends = [
            TradeResend(
                trade_id=trade_id,
                version=v.version,
                refusal=v.reply_detail,
                resent_by=user_id,
                reason=reason.strip(),
                resent_at=now,
            )
            for v in to_resend(self.history(trade_id))
        ]
        with self._db.transaction() as tx:
            for resend in resends:
                key = (trade_id, resend.version)
                # The refusal goes, so that the next answer is waited for as the first one was
                refused = tx.execute(
                    "DELETE FROM trade_version_replies WHERE trade_id = ? AND version = ? AND status = ?",
                    (*key, REJECTED),
                )
                sent = tx.execute(
                    "UPDATE trade_version_deliveries SET status = ?, detail = ?, updated_at = ? "
                    "WHERE trade_id = ? AND version = ? AND status = ?",
                    (PENDING, "To be sent again", now, *key, SENT),
                )
                if not (refused and sent):
                    raise ValueError("It has just changed, so look at it again")
                tx.execute(
                    f"INSERT INTO trade_version_resends ({_RESEND_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?)",
                    (*key, resend.refusal, resend.resent_by, resend.reason, resend.resent_at),
                )
        for resend in resends:
            logger.warning("%s had trade %s version %d sent again: %s", user_id, trade_id, resend.version, reason)
        return resends

    def resends(self, trade_id: str) -> list[TradeResend]:
        """Return every time a version of this trade was sent again, oldest first."""
        rows = self._db.query(
            f"SELECT {_RESEND_COLUMNS} FROM trade_version_resends WHERE trade_id = ? ORDER BY {self._db.row_order()}",
            (trade_id,),
        )
        return [TradeResend(**row) for row in rows]

    def held_by_etrm(self, at: datetime) -> list[tuple[str, float]]:
        """Return the order and quantity of each trade the ETRM had acknowledged by then, as it was then."""
        rows = self._db.query(
            "SELECT b.trade_id, b.order_id, b.trade_type, b.quantity FROM trade_versions b "
            "JOIN trade_version_replies r ON r.trade_id = b.trade_id AND r.version = b.version "
            "WHERE r.status = ? AND r.updated_at <= ? ORDER BY b.version",
            (ACKNOWLEDGED, at.astimezone(timezone.utc).isoformat()),
        )
        latest = {row["trade_id"]: row for row in rows}
        return [(row["order_id"], row["quantity"]) for row in latest.values() if row["trade_type"] != CANCEL]

    def unconfirmed(self) -> list[TradeBooking]:
        """Return every version the ETRM rejected or has not answered for, unless a later answer settled it."""
        versions: dict[str, list[TradeBooking]] = {}
        for booking in self._query(
            "WHERE b.trade_id IN (SELECT trade_id FROM trade_version_replies WHERE status IN (?, ?))",
            (WAITING, REJECTED),
        ):
            versions.setdefault(booking.trade_id, []).append(booking)
        return [booking for trade in versions.values() for booking in unconfirmed(trade)]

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
