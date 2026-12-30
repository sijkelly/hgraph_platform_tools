"""
hgraph wiring for the real-time order engine.

One push queue carries every external input (order messages, credit positions,
permission updates, the stop request) so that inputs sent together arrive in
the same engine cycle and in order.  Small nodes split the stream back out by
type and feed the order book.
"""

import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable, Sequence

from hgraph import (
    REMOVE_IF_EXISTS,
    TS,
    TSB,
    TSD,
    GraphConfiguration,
    compute_node,
    evaluate_graph,
    generator,
    graph,
    push_queue,
    sink_node,
    stop_engine,
)
from hgraph.debug import GraphDiagnosticEntityKind, GraphDiagnostics

from hgraph_oms.exposure import CreditRules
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
from hgraph_oms.order_book import OrderBookOutput, order_book
from hgraph_oms.trades import TradeTicket, tickets_from_responses

__all__ = ("Ping", "Stop", "Envelope", "NodeWork", "build_engine_graph", "replay_through_graph")


@dataclass(frozen=True)
class Stop(OmsInput):
    pass


@dataclass(frozen=True)
class Ping(OmsInput):
    """Asks the graph to show that it is still working through its queue, by setting ``answered``."""

    answered: threading.Event


@dataclass(frozen=True)
class Envelope:
    """Single concrete type carried by the push queue; the payload is any :class:`OmsInput`."""

    payload: object


# The inputs, other than order messages, that a decision depends on
_KNOWLEDGE = (CreditPosition, CreditRemoved, PermissionUpdate, MarketRates, FirmPosition, FirmLimits)


@compute_node
def _messages(inputs: TS[tuple[Envelope, ...]]) -> TS[tuple[OrderMessage, ...]]:
    found = tuple(e.payload for e in inputs.value if isinstance(e.payload, OrderMessage))
    return found if found else None


@compute_node
def _credit(inputs: TS[tuple[Envelope, ...]]) -> TSD[str, TS[CreditPosition]]:
    found: dict = {}
    for payload in (e.payload for e in inputs.value):
        if isinstance(payload, CreditPosition):
            found[payload.counterparty] = payload
        elif isinstance(payload, CreditRemoved):
            found[payload.counterparty] = REMOVE_IF_EXISTS
    return found if found else None


@compute_node
def _permissions(inputs: TS[tuple[Envelope, ...]]) -> TSD[str, TS[frozenset[str]]]:
    found = {e.payload.user_id: e.payload.actions for e in inputs.value if isinstance(e.payload, PermissionUpdate)}
    return found if found else None


@compute_node
def _rates(inputs: TS[tuple[Envelope, ...]]) -> TS[MarketRates]:
    found = [e.payload for e in inputs.value if isinstance(e.payload, MarketRates)]
    return found[-1] if found else None


@compute_node
def _firm(inputs: TS[tuple[Envelope, ...]]) -> TS[FirmPosition]:
    found = [e.payload for e in inputs.value if isinstance(e.payload, FirmPosition)]
    return found[-1] if found else None


@compute_node
def _firm_limits(inputs: TS[tuple[Envelope, ...]]) -> TS[FirmLimits]:
    found = [e.payload for e in inputs.value if isinstance(e.payload, FirmLimits)]
    return found[-1] if found else None


@compute_node
def _stop_requested(inputs: TS[tuple[Envelope, ...]]) -> TS[bool]:
    return True if any(isinstance(e.payload, Stop) for e in inputs.value) else None


@sink_node
def _answer_pings(inputs: TS[tuple[Envelope, ...]]):
    for envelope in inputs.value:
        if isinstance(envelope.payload, Ping):
            envelope.payload.answered.set()


@compute_node
def _fill_tickets(responses: TS[tuple[OrderResponse, ...]]) -> TS[tuple[TradeTicket, ...]]:
    """One trade ticket per accepted fill, correction or cancellation; ticks only in cycles that had one."""
    tickets = tickets_from_responses(responses.value)
    return tickets if tickets else None


def _wire_order_book(received, **settings):
    """The part of the graph that decides, which is the same live and in a replay."""
    return order_book(
        _messages(received),
        _credit(received),
        _permissions(received),
        _rates(received),
        _firm(received),
        _firm_limits(received),
        **settings,
    )


def build_engine_graph(
    *,
    on_ready: Callable[[Callable[[Envelope], bool]], None],
    on_output: Callable[[dict[str, OrderSnapshot], tuple[OrderResponse, ...], tuple[TradeTicket, ...]], None],
    on_inputs: Callable[[tuple[OmsInput, ...], datetime], None] = lambda values, at: None,
    enforce_entitlements: bool = False,
    allow_self_fill: bool = False,
    initial_orders: tuple[OrderSnapshot, ...] = (),
    rules: CreditRules = CreditRules(),
):
    """Build the engine graph.

    :param on_ready: Called once at graph start with the thread-safe sender for the input queue.
    :param on_output: Called on the graph thread for every processed batch with the orders that
        changed, the responses, and the trade tickets of any fills in the batch.
    :param on_inputs: Called on the graph thread with the credit, positions, permissions and rates that arrived in a
        cycle, and the cycle's time, which is the time any order message in it is stamped with.
    :param enforce_entitlements: Passed to :func:`~hgraph_oms.order_book.order_book`.
    :param allow_self_fill: Likewise.
    :param initial_orders: Orders the book starts with.
    :param rules: How orders are valued for the credit check.
    :returns: A graph to pass to ``run_graph`` in real-time mode.
    """

    @push_queue(TS[tuple[Envelope, ...]], burst=True)
    def inputs(sender):
        on_ready(sender)

    # ``tickets`` has no value until the first fill, so it must not gate the node
    @sink_node(active=("out",), valid=("out",))
    def publish(out: TSB[OrderBookOutput], tickets: TS[tuple[TradeTicket, ...]]):
        if out.responses.modified:
            changed = {k: v.value for k, v in out.orders.modified_items()} if out.orders.modified else {}
            on_output(changed, out.responses.value, tickets.value if tickets.modified else ())

    @sink_node
    def note_inputs(received: TS[tuple[Envelope, ...]]):
        found = tuple(e.payload for e in received.value if isinstance(e.payload, _KNOWLEDGE))
        if found:
            on_inputs(found, received.last_modified_time.replace(tzinfo=timezone.utc))

    @graph
    def order_engine_graph():
        received = inputs()
        note_inputs(received)
        book = _wire_order_book(
            received,
            enforce_entitlements=enforce_entitlements,
            allow_self_fill=allow_self_fill,
            initial_orders=initial_orders,
            rules=rules,
        )
        publish(book, _fill_tickets(book.responses))
        _answer_pings(received)
        stop_engine(_stop_requested(received))

    return order_engine_graph


@dataclass
class NodeWork:
    """How often a node of the graph ran, and how long that took in all."""

    runs: int = 0
    seconds: float = 0.0


def replay_through_graph(
    batches: Sequence[tuple[datetime, tuple[OmsInput, ...]]], *, work: dict[str, NodeWork] | None = None, **settings
) -> list[OrderResponse]:
    """Run recorded inputs through the order book in simulation, at the times they first arrived.

    :param batches: What arrived in each engine cycle and when (UTC), oldest first, each time only once.
    :param work: What each node did is added to this, by the node's name.
    :param settings: As for :func:`~hgraph_oms.order_book.order_book`.
    :returns: The response to every order message, in order.
    """
    if not batches:
        return []
    cycles = [
        (at.astimezone(timezone.utc).replace(tzinfo=None), tuple(Envelope(value) for value in values))
        for at, values in batches
    ]
    answered: list[OrderResponse] = []

    @generator
    def recorded() -> TS[tuple[Envelope, ...]]:  # type: ignore[misc]  # hgraph gives the type of what it yields
        yield from cycles

    @sink_node
    def collect(responses: TS[tuple[OrderResponse, ...]]):
        answered.extend(responses.value)

    @graph
    def replay_graph():
        collect(_wire_order_book(recorded(), **settings).responses)

    # The end is not itself evaluated
    end = cycles[-1][0] + timedelta(seconds=1)
    diagnostics = GraphDiagnostics()
    evaluate_graph(
        replay_graph,
        GraphConfiguration(
            start_time=cycles[0][0], end_time=end, life_cycle_observers=() if work is None else (diagnostics,)
        ),
    )
    if work is not None:
        for entry in diagnostics.snapshot().entries:
            if entry.kind == GraphDiagnosticEntityKind.NODE:
                node = work.setdefault(entry.label.rsplit(".", 1)[-1], NodeWork())
                node.runs += entry.evaluation.count
                node.seconds += entry.evaluation.total_time.total_seconds()
    return answered
