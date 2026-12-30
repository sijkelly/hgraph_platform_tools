"""
Whether the platform is working, and what needs someone's attention.

There are two questions.  *Is it working?* is answered by :class:`HealthMonitor`, which
sends a message through the order engine and checks that the database would take a
write.  *Is anything stuck?* is answered by :func:`read_figures`, whose numbers
(trades not booked, or not acknowledged by the ETRM, and so on) go to the status
page and, as :func:`render_metrics` writes them, to a monitoring system.

Nothing here names an order, a trade or a counterparty.
"""

import logging
import os
import shutil
import threading
import time
from collections import Counter
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Iterable

from fastapi import FastAPI

from hgraph_api.services.order_engine import FIRM_POSITION_DB, ORDER_EVENTS_DB, order_db_target
from hgraph_oms.booking import FAILED
from hgraph_oms.credit_messages import CREDIT_OFFICER, CREDIT_SYSTEM
from hgraph_oms.db import get_database
from hgraph_oms.firm_position import FirmLimitsStore, FirmPositionStore
from hgraph_oms.model import OrderStatus
from hgraph_oms.trade_replies import REJECTED, WAITING

__all__ = ("Check", "Figures", "HealthMonitor", "health_monitor", "read_figures", "attention", "render_metrics")

logger = logging.getLogger(__name__)

_CHECK_TIMEOUT = 2.5  # less than the container's health check allows
_REUSE = 1.0  # seconds a result is good for, so that frequent callers cost nothing

# When something waiting or old is worth telling someone about, in seconds
_WAITING_TOO_LONG = 5 * 60
_FIRM_POSITION_OLD = 24 * 60 * 60
_CREDIT_REPORT_OLD = 24 * 60 * 60
_DISK_LOW = 1024**3


@dataclass(frozen=True)
class Check:
    """:param detail: Why it failed. Only for people who may see the status, as it can name servers."""

    name: str
    ok: bool
    detail: str = ""


def _check_engine(app: FastAPI) -> Check:
    engine = getattr(app.state, "order_engine", None)
    if engine is None or not engine.is_running:
        return Check("order_engine", False, "It is not running; the API tries to start it every 30 seconds")
    if not engine.holds_lock():
        return Check("order_engine", False, "It lost its lock on the database and will be restarted")
    if not engine.ping(timeout=_CHECK_TIMEOUT - 1):
        return Check("order_engine", False, "It is running but not answering")
    return Check("order_engine", True)


def _check_database(app: FastAPI) -> Check:
    try:
        database = get_database(order_db_target(app, getattr(app.state, "db_dir", "."), ORDER_EVENTS_DB))
        database.check_writable()
        if not database.has_table("order_events"):
            return Check("database", False, "The order log is missing from it")
    except Exception as exc:
        return Check("database", False, f"{type(exc).__name__}: {exc}")
    return Check("database", True)


class HealthMonitor:
    """Runs the checks for one app: one run at a time, however many callers are waiting, and never for long."""

    _CHECKS = (("order_engine", _check_engine), ("database", _check_database))

    def __init__(self, app: FastAPI):
        self._app = app
        self._lock = threading.Lock()
        self._started = 0.0
        # A thread each, so that one check that hangs does not hide the other's answer
        self._pool = ThreadPoolExecutor(max_workers=len(self._CHECKS), thread_name_prefix="health")
        self._running: dict[str, Future[Check]] = {}

    def checks(self) -> tuple[Check, ...]:
        with self._lock:
            now = time.monotonic()
            finished = all(future.done() for future in self._running.values())
            if not self._running or (finished and now - self._started > _REUSE):
                self._started = now
                self._running = {name: self._pool.submit(check, self._app) for name, check in self._CHECKS}
            running, deadline = dict(self._running), self._started + _CHECK_TIMEOUT
        return tuple(self._result(name, future, deadline) for name, future in running.items())

    @staticmethod
    def _result(name: str, future: "Future[Check]", deadline: float) -> Check:
        try:
            return future.result(max(deadline - time.monotonic(), 0))
        except TimeoutError:
            return Check(name, False, f"No answer within {_CHECK_TIMEOUT:g} seconds")
        except Exception as exc:
            return Check(name, False, f"{type(exc).__name__}: {exc}")

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)


_monitor_lock = threading.Lock()


def health_monitor(app: FastAPI) -> HealthMonitor:
    """Return the app's monitor."""
    with _monitor_lock:
        monitor = getattr(app.state, "health_monitor", None)
        if monitor is None:
            monitor = app.state.health_monitor = HealthMonitor(app)
        return monitor


@dataclass(frozen=True, kw_only=True)
class Figures:
    """What is going on, in numbers. Ages are in seconds; ``None`` means there is nothing to measure.

    :param trades_not_booked: Fills that could not be turned into a trade.
    :param trades_waiting: Booked trades the ETRM has not acknowledged; 0 if none are sent anywhere.
    :param trades_stuck: Those of them that cannot be sent until someone puts them right.
    :param trades_rejected: Trades the ETRM refused after they were sent to it.
    :param trades_unanswered: Trades sent to the ETRM that it has not said anything about.
    :param credit_messages_waiting: Messages the credit system or officer has not received.
    :param credit_report_age: Time since the credit system last reported on any counterparty.
    :param firm_position_missing: The ETRM should report the firm's position in exchange contracts, and never has.
    :param firm_limits_missing: The firm should send its position limits, and never has.
    :param firm_position_age: How old its last report is.
    """

    orders: dict[str, int] = field(default_factory=dict)
    trades_not_booked: int = 0
    trades_waiting: int = 0
    trades_stuck: int = 0
    oldest_trade_waiting: float | None = None
    trades_rejected: int = 0
    trades_unanswered: int = 0
    oldest_trade_unanswered: float | None = None
    credit_messages_waiting: int = 0
    oldest_credit_message_waiting: float | None = None
    credit_report_age: float | None = None
    firm_position_missing: bool = False
    firm_limits_missing: bool = False
    firm_position_age: float | None = None
    disk_free: int = 0
    responses: dict[str, int] = field(default_factory=dict)


def _age(times: Iterable[str], now: datetime, *, newest: bool = False) -> float | None:
    """Return the age of the oldest (or newest) of some ISO timestamps, or ``None`` if there are none."""
    parsed = [datetime.fromisoformat(text) for text in times if text]
    if not parsed:
        return None
    return max((now - (max(parsed) if newest else min(parsed))).total_seconds(), 0.0)


def read_figures(app: FastAPI) -> Figures:
    """Read the figures from the running engine and its stores.

    :raises Exception: Whatever a store raises.
    """
    from hgraph_static_admin.credit_store import get_credit_report_times, init_credit_db

    now = datetime.now(timezone.utc)
    db_dir = getattr(app.state, "db_dir", ".")
    engine = getattr(app.state, "order_engine", None)
    booker = getattr(app.state, "trade_booker", None)
    messages = getattr(app.state, "credit_messages", None)

    orders = Counter(order.status.value for order in engine.orders()) if engine is not None else Counter()
    not_booked = booker.bookings(status=FAILED) if booker is not None else []
    delivering = getattr(app.state, "trade_publisher", None) is not None
    waiting = booker.bookings(undelivered=True) if booker is not None and delivering else []
    answering = getattr(app.state, "trade_reply_listener", None) is not None
    unconfirmed = booker.unconfirmed() if booker is not None and answering else []
    unanswered = [booking for booking in unconfirmed if booking.reply_status == WAITING]
    recipients = {publisher.recipient for publisher in getattr(app.state, "credit_publishers", [])}
    credit_waiting = [
        message
        for recipient in (CREDIT_SYSTEM, CREDIT_OFFICER)
        if messages is not None and recipient in recipients
        for message in messages.messages(undelivered_to=recipient)
    ]
    credit_db = order_db_target(app, db_dir, "credit_data.db")
    init_credit_db(credit_db)
    reporting = getattr(app.state, "firm_position_listener", None) is not None
    firm_db = order_db_target(app, db_dir, FIRM_POSITION_DB)
    firm = FirmPositionStore(firm_db).latest() if reporting else None
    limited = getattr(app.state, "firm_limits_listener", None) is not None
    return Figures(
        orders={status.value: orders[status.value] for status in OrderStatus},
        trades_not_booked=len(not_booked),
        trades_waiting=len(waiting),
        trades_stuck=sum(booking.delivery_detail.startswith("Cannot be sent") for booking in waiting),
        oldest_trade_waiting=_age((booking.updated_at for booking in waiting), now),
        trades_rejected=len({booking.trade_id for booking in unconfirmed if booking.reply_status == REJECTED}),
        trades_unanswered=len({booking.trade_id for booking in unanswered}),
        oldest_trade_unanswered=_age((booking.reply_updated_at for booking in unanswered), now),
        credit_messages_waiting=len(credit_waiting),
        oldest_credit_message_waiting=_age((message.happened_at for message in credit_waiting), now),
        credit_report_age=_age(get_credit_report_times(credit_db), now, newest=True),
        firm_position_missing=reporting and firm is None,
        firm_limits_missing=limited and FirmLimitsStore(firm_db).latest() is None,
        firm_position_age=_age([firm.as_of.isoformat()], now) if firm is not None else None,
        disk_free=shutil.disk_usage(os.path.abspath(db_dir)).free,
        responses=dict(getattr(app.state, "response_counts", {})),
    )


def _duration(seconds: float) -> str:
    for size, unit in ((86400, "day"), (3600, "hour"), (60, "minute")):
        if seconds >= size:
            count = int(seconds // size)
            return f"{count} {unit}{'' if count == 1 else 's'}"
    return "less than a minute"


def attention(figures: Figures) -> tuple[str, ...]:
    """Say what someone should look at, in words."""
    found = []
    if figures.trades_not_booked:
        found.append(f"{figures.trades_not_booked} trade(s) could not be booked: see the Trades screen for why")
    if figures.trades_stuck:
        found.append(f"{figures.trades_stuck} trade(s) cannot be sent to the ETRM until someone puts them right")
    if (figures.oldest_trade_waiting or 0) > _WAITING_TOO_LONG:
        found.append(
            f"{figures.trades_waiting} trade(s) are waiting to reach the ETRM, the oldest for "
            f"{_duration(figures.oldest_trade_waiting or 0)}"
        )
    if figures.trades_rejected:
        found.append(f"The ETRM rejected {figures.trades_rejected} trade(s): it does not have them as they are here")
    if (figures.oldest_trade_unanswered or 0) > _WAITING_TOO_LONG:
        found.append(
            f"The ETRM has not answered for {figures.trades_unanswered} trade(s), the oldest for "
            f"{_duration(figures.oldest_trade_unanswered or 0)}"
        )
    if (figures.oldest_credit_message_waiting or 0) > _WAITING_TOO_LONG:
        found.append(
            f"{figures.credit_messages_waiting} message(s) are waiting to reach credit, the oldest for "
            f"{_duration(figures.oldest_credit_message_waiting or 0)}"
        )
    if (figures.credit_report_age or 0) > _CREDIT_REPORT_OLD:
        found.append(f"The credit system last reported {_duration(figures.credit_report_age or 0)} ago")
    if figures.firm_position_missing:
        found.append("The firm's position has never arrived, so orders for exchange contracts are refused")
    if figures.firm_limits_missing:
        found.append("The firm's position limits never arrived, so orders for exchange contracts are refused")
    if (figures.firm_position_age or 0) > _FIRM_POSITION_OLD:
        found.append(f"The firm's position is {_duration(figures.firm_position_age or 0)} old")
    if figures.disk_free < _DISK_LOW:
        found.append(f"Only {figures.disk_free / 1024**2:,.0f} MB of disk space is left")
    return tuple(found)


def render_metrics(checks: Iterable[Check], figures: Figures | None) -> str:
    """Write the checks and figures in the Prometheus text format.

    :param figures: ``None`` if they could not be read, in which case they are left out.
    """
    lines: list[str] = []

    def metric(name: str, help_text: str, values: Iterable[tuple[str, float | None]], kind: str = "gauge") -> None:
        rows = [f"{name}{labels} {value:.15g}" for labels, value in values if value is not None]
        if rows:
            lines.extend((f"# HELP {name} {help_text}", f"# TYPE {name} {kind}", *rows))

    metric(
        "oms_check_ok",
        "1 if this part of the platform is working, 0 if not.",
        [(f'{{check="{check.name}"}}', float(check.ok)) for check in checks],
    )
    if figures is not None:
        f = figures
        metric("oms_orders", "Orders by status.", [(f'{{status="{s}"}}', n) for s, n in f.orders.items()])
        metric("oms_trades_not_booked", "Fills that could not be turned into a trade.", [("", f.trades_not_booked)])
        metric("oms_trades_waiting", "Booked trades the ETRM has not acknowledged.", [("", f.trades_waiting)])
        metric("oms_trades_stuck", "Trades that cannot be sent until put right.", [("", f.trades_stuck)])
        metric(
            "oms_oldest_trade_waiting_seconds",
            "How long the oldest unacknowledged trade has waited.",
            [("", f.oldest_trade_waiting or 0.0)],
        )
        metric("oms_trades_rejected", "Trades the ETRM refused after they were sent.", [("", f.trades_rejected)])
        metric("oms_trades_unanswered", "Trades sent that the ETRM has not answered for.", [("", f.trades_unanswered)])
        metric(
            "oms_oldest_trade_unanswered_seconds",
            "How long the oldest of them has waited for its answer.",
            [("", f.oldest_trade_unanswered or 0.0)],
        )
        metric(
            "oms_credit_messages_waiting",
            "Messages the credit system or officer has not received.",
            [("", f.credit_messages_waiting)],
        )
        metric(
            "oms_oldest_credit_message_waiting_seconds",
            "How long the oldest of them has waited.",
            [("", f.oldest_credit_message_waiting or 0.0)],
        )
        metric(
            "oms_credit_report_age_seconds",
            "Time since the credit system last reported. Absent if it never has.",
            [("", f.credit_report_age)],
        )
        metric(
            "oms_firm_position_missing",
            "1 if the firm's position should arrive and never has.",
            [("", float(f.firm_position_missing))],
        )
        metric(
            "oms_firm_limits_missing",
            "1 if the firm's position limits should arrive and never have.",
            [("", float(f.firm_limits_missing))],
        )
        metric(
            "oms_firm_position_age_seconds",
            "How old the last report of the firm's position is. Absent if there is none.",
            [("", f.firm_position_age)],
        )
        metric("oms_disk_free_bytes", "Free space where the data is kept.", [("", f.disk_free)])
        metric(
            "oms_http_responses_total",
            "Responses since the API started, by class of status code.",
            [(f'{{code="{code}"}}', n) for code, n in f.responses.items()],
            "counter",
        )
    return "\n".join(lines) + "\n"
