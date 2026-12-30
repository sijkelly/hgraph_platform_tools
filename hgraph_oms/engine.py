"""
Real-time order engine.

Runs the order book graph on a background thread so that synchronous callers
(the REST API, scripts, an AI agent's tools) can submit a message and get the
response back.  Everything the engine processes is written to the event log
before the caller is answered, and on start the engine rebuilds its orders
from that log.

Usage::

    engine = OrderEngine("order_events.db")
    engine.start()
    engine.set_credit(CreditPosition(counterparty="ACME", limit_amount=1_000_000.0))
    engine.set_permissions("trader1", frozenset({"place_order"}))
    response = engine.submit(NewOrder(order_id="ORD-1", user_id="trader1", details=details))
    engine.stop()
"""

import logging
import threading
import uuid
from concurrent.futures import Future
from dataclasses import replace
from datetime import datetime
from importlib.metadata import version
from typing import Callable

from hgraph import EvaluationMode, run_graph

from hgraph_oms.credit_messages import CreditNotice, notices_from_events, notices_from_responses
from hgraph_oms.engine_graph import Envelope, Ping, Stop, build_engine_graph
from hgraph_oms.db import get_database
from hgraph_oms.engine_inputs import EngineStarted, InputRecorder
from hgraph_oms.exposure import CreditRules
from hgraph_oms.event_log import append_events, init_event_log, read_events, replay
from hgraph_oms.trades import TradeTicket, tickets_from_events
from hgraph_oms.model import (
    CreditPosition,
    CreditRemoved,
    FirmLimits,
    FirmPosition,
    MarketRates,
    OmsInput,
    OrderMessage,
    OrderResponse,
    OrderSnapshot,
    PermissionUpdate,
)

__all__ = ("OrderEngine",)

logger = logging.getLogger(__name__)

_ENGINE_LOCK = "order-engine"


class OrderEngine:
    """Runs the order book graph in real time and answers submitted messages.

    :param db_path: SQLite file path or PostgreSQL URL of the database holding the order event log.
    :param enforce_entitlements: When ``True``, users must hold the action a message needs
        (see :meth:`set_permissions`) for it to be applied.  AI agents are refused either way.
    :param allow_self_fill: Whether whoever entered or amended an order may also fill it.
    :param credit_rules: How orders are valued for the credit check, and what happens without a limit.
    :param trade_sink: Called on the graph thread with the trade tickets of each batch's fills,
        after the batch is logged and before callers are answered.  On start it is also given
        every ticket from the event log, so it must skip trades it has already handled.
    :param credit_sink: The same, for what credit must hear about: overrides and limit extensions.
    """

    def __init__(
        self,
        db_path: str,
        *,
        enforce_entitlements: bool = False,
        allow_self_fill: bool = False,
        credit_rules: CreditRules = CreditRules(),
        trade_sink: Callable[[tuple[TradeTicket, ...]], object] | None = None,
        credit_sink: Callable[[tuple[CreditNotice, ...]], object] | None = None,
    ):
        self.db_path = db_path
        self._db = get_database(db_path)
        self.enforce_entitlements = enforce_entitlements
        self.allow_self_fill = allow_self_fill
        self.credit_rules = credit_rules
        self._trade_sink = trade_sink
        self._credit_sink = credit_sink
        self._orders: dict[str, OrderSnapshot] = {}
        self._pending: dict[str, Future] = {}
        self._listeners: list[Callable[[tuple[OrderSnapshot, ...]], object]] = []
        self._lock = threading.Lock()
        self._sender: Callable[[Envelope], bool] | None = None
        self._ready = threading.Event()
        self._thread: threading.Thread | None = None
        self._error: BaseException | None = None
        self._recorder: InputRecorder | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self, *, timeout: float = 10.0) -> None:
        """Rebuild orders from the event log and start the graph thread.

        :raises RuntimeError: If the engine is already running or fails to start.
        """
        if self._thread is not None:
            raise RuntimeError("Order engine already started")

        # Two engines writing one log would each hold a different view of the orders
        if not self._db.try_lock(_ENGINE_LOCK):
            raise RuntimeError(f"Another order engine is already running against {self._db.description}")
        try:
            init_event_log(self._db)
            events = read_events(self._db)
            self._orders = replay(events)
            logger.info("Order engine recovered %d order(s) from %s", len(self._orders), self._db.description)
            self._recorder = InputRecorder(
                self._db,
                EngineStarted(
                    events=len(events),
                    hgraph_version=version("hgraph"),
                    enforce_entitlements=self.enforce_entitlements,
                    allow_self_fill=self.allow_self_fill,
                    credit_rules=self.credit_rules,
                ),
            )
            # Re-offer every logged fill so a trade logged but not handed on before a crash is not lost
            self._send_trades(tickets_from_events(events))
            self._send_notices(notices_from_events(events))

            self._thread = threading.Thread(target=self._run, name="order-engine", daemon=True)
            self._thread.start()
            if not self._ready.wait(timeout) or self._error is not None:
                raise RuntimeError("Order engine failed to start") from self._error
        except BaseException:
            if self._thread is None or not self._thread.is_alive():
                self._db.unlock(_ENGINE_LOCK)
            raise

    def stop(self, *, timeout: float = 10.0) -> None:
        """Stop the graph and wait for its thread to finish. Safe to call more than once."""
        thread, self._thread = self._thread, None
        if thread is None:
            return
        if thread.is_alive() and self._sender is not None:
            self._sender(Envelope(Stop()))
        thread.join(timeout)
        self._ready.clear()
        self._sender = None
        if not thread.is_alive():
            self._db.unlock(_ENGINE_LOCK)

    @property
    def is_running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def ping(self, *, timeout: float = 2.0) -> bool:
        """Whether the graph is working: it answers a message sent through the same queue as orders."""
        ping = Ping(threading.Event())
        try:
            self._push(ping)
        except RuntimeError:
            return False
        return ping.answered.wait(timeout)

    def holds_lock(self) -> bool:
        """Whether this is still the only engine that can write to its database."""
        return self._db.holds_lock(_ENGINE_LOCK)

    # ------------------------------------------------------------------
    # Inputs
    # ------------------------------------------------------------------

    def submit(self, message: OrderMessage, *, timeout: float = 10.0) -> OrderResponse:
        """Send a message to the order book and wait for its response.

        The response is returned only after the message and its outcome are in the event log.

        :raises RuntimeError: If the engine is not running.
        :raises TimeoutError: If no response arrives within ``timeout`` seconds.
        """
        if not message.request_id:
            message = replace(message, request_id=uuid.uuid4().hex)

        future: Future = Future()
        with self._lock:
            if message.request_id in self._pending:
                raise ValueError(f"Request {message.request_id} is already in flight")
            self._pending[message.request_id] = future
        try:
            self._push(message)
            return future.result(timeout)
        finally:
            with self._lock:
                self._pending.pop(message.request_id, None)

    def set_credit(self, position: CreditPosition) -> None:
        """Publish a counterparty's credit position to the graph."""
        self._push(position)

    def clear_credit(self, counterparty: str) -> None:
        """Tell the graph the counterparty is unknown, so that its orders are refused."""
        self._push(CreditRemoved(counterparty=counterparty))

    def set_permissions(self, user_id: str, actions: frozenset[str]) -> None:
        """Publish the entitlement actions a user holds."""
        self._push(PermissionUpdate(user_id=user_id, actions=frozenset(actions)))

    def set_market_rates(self, rates: MarketRates) -> None:
        """Publish reference prices and exchange rates to use ahead of those in the credit rules."""
        self._push(rates)

    def set_firm_position(self, position: FirmPosition) -> None:
        """Publish what the firm holds in exchange contracts beyond this engine's own orders."""
        self._push(position)

    def set_firm_limits(self, limits: FirmLimits) -> None:
        """Publish the firm's position limits, used if the credit rules say that the firm sends them."""
        self._push(limits)

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------

    def get_order(self, order_id: str) -> OrderSnapshot | None:
        with self._lock:
            return self._orders.get(order_id)

    def orders(self) -> list[OrderSnapshot]:
        """Return the latest snapshot of every order."""
        with self._lock:
            return list(self._orders.values())

    def add_listener(self, listener: Callable[[tuple[OrderSnapshot, ...]], object]) -> Callable[[], None]:
        """Call ``listener`` with the orders that changed, after each batch is logged and before callers are answered.

        The listener runs on the graph thread, so it must return quickly and must not call
        :meth:`submit`.  An exception it raises is logged and does not affect the engine.

        :returns: A function that removes the listener.
        """
        with self._lock:
            self._listeners.append(listener)

        def remove() -> None:
            with self._lock:
                if listener in self._listeners:
                    self._listeners.remove(listener)

        return remove

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _push(self, payload: OmsInput) -> None:
        if not self.is_running or self._sender is None:
            raise RuntimeError("Order engine is not running") from self._error
        if not self._sender(Envelope(payload)):
            raise RuntimeError("Order engine has stopped")

    def _run(self) -> None:
        try:
            run_graph(self._build_graph(), run_mode=EvaluationMode.REAL_TIME)
        except BaseException as exc:  # the thread must never die silently
            logger.exception("Order engine graph failed")
            self._error = exc
        finally:
            self._ready.set()
            with self._lock:
                pending, self._pending = self._pending, {}
            for future in pending.values():
                if not future.done():
                    future.set_exception(RuntimeError("Order engine stopped before responding"))

    def _send_trades(self, tickets: tuple[TradeTicket, ...]) -> None:
        if not tickets or self._trade_sink is None:
            return
        try:
            self._trade_sink(tickets)
        except Exception:
            # The fills are in the event log and will be re-offered on the next start
            logger.exception("Trade sink failed for %d ticket(s)", len(tickets))

    def _send_notices(self, notices: tuple[CreditNotice, ...]) -> None:
        if not notices or self._credit_sink is None:
            return
        try:
            self._credit_sink(notices)
        except Exception:
            # As for trades: they are in the event log and will be re-offered on the next start
            logger.exception("Credit sink failed for %d notice(s)", len(notices))

    def _on_inputs(self, values: tuple[OmsInput, ...], at: datetime) -> None:
        """Runs on the graph thread. Orders must go on even if what they were checked against cannot be recorded."""
        if self._recorder is None:
            return
        try:
            self._recorder.record(values, at)
        except Exception:
            logger.exception("Engine inputs could not be recorded; a decision replay may show differences")

    def _on_output(
        self,
        changed: dict[str, OrderSnapshot],
        responses: tuple[OrderResponse, ...],
        tickets: tuple[TradeTicket, ...] = (),
    ) -> None:
        """Runs on the graph thread for every batch: log, hand on trades, publish, notify, answer callers."""
        append_events(self._db, responses)
        self._send_trades(tickets)
        self._send_notices(notices_from_responses(responses))
        with self._lock:
            self._orders.update(changed)
            futures = [(self._pending.get(r.message.request_id), r) for r in responses]
            listeners = list(self._listeners) if changed else []
        for listener in listeners:
            try:
                listener(tuple(changed.values()))
            except Exception:
                logger.exception("Order listener failed")
        for future, response in futures:
            if future is not None and not future.done():
                future.set_result(response)

    def _on_ready(self, sender: Callable[[Envelope], bool]) -> None:
        self._sender = sender
        self._ready.set()

    def _build_graph(self):
        return build_engine_graph(
            on_ready=self._on_ready,
            on_output=self._on_output,
            on_inputs=self._on_inputs,
            enforce_entitlements=self.enforce_entitlements,
            allow_self_fill=self.allow_self_fill,
            initial_orders=tuple(self._orders.values()),
            rules=self.credit_rules,
        )
