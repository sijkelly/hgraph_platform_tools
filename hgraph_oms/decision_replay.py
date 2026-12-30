"""
Puts recorded order messages through the order engine's graph again and compares the decisions.

Use it before an hgraph upgrade or a change to the checks: a difference means that the new version would
have decided a real order another way.  Nothing is written, and no trade or message is sent.
"""

import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime

from hgraph_oms.db import SQLITE, Database, get_database
from hgraph_oms.engine_graph import NodeWork, replay_through_graph
from hgraph_oms.engine_inputs import EngineStarted, RecordedInput, read_inputs
from hgraph_oms.event_log import LoggedEvent, read_events, replay
from hgraph_oms.model import OmsInput, OrderResponse, OrderSnapshot

__all__ = ("Difference", "ReplayReport", "replay_decisions")


@dataclass(frozen=True, kw_only=True)
class Difference:
    """A message that is decided differently now."""

    recorded: LoggedEvent
    now: OrderResponse

    def __str__(self) -> str:
        message = self.recorded.message
        at = f"{self.recorded.recorded_at:%Y-%m-%d %H:%M:%S}" if self.recorded.recorded_at else "unknown time"
        before = _outcome(self.recorded.accepted, self.recorded.reason)
        after = _outcome(self.now.accepted, self.now.reason)
        if before == after:
            after += f", but recorded as {self.now.message} and not {message}"
        return f"{at} {type(message).__name__} {message.order_id}: was {before}; now {after}"


@dataclass(frozen=True, kw_only=True)
class ReplayReport:
    """What a replay found.

    :param checked: How many messages were decided again.
    :param not_recorded: How many were left out, because they came before inputs were recorded.
    :param hgraph_versions: The hgraph releases the original decisions were made on.
    """

    checked: int
    not_recorded: int
    hgraph_versions: tuple[str, ...]
    differences: tuple[Difference, ...]


def _outcome(accepted: bool, reason: str) -> str:
    return "accepted" if accepted else f"refused ({reason})"


def _batches(inputs: list[RecordedInput], events: list[LoggedEvent]) -> list[tuple[datetime, tuple[OmsInput, ...]]]:
    """What reached the engine in each of its cycles, oldest first."""
    cycles: dict[datetime, list[OmsInput]] = defaultdict(list)
    for value, at in inputs:
        cycles[at].append(value)
    for event in events:
        if event.recorded_at is None:
            raise ValueError(f"A logged message for order {event.message.order_id} has no time")
        cycles[event.recorded_at].append(event.message)
    return [(at, tuple(cycles[at])) for at in sorted(cycles)]


def replay_decisions(db: str | Database, *, work: dict[str, NodeWork] | None = None) -> ReplayReport:
    """Decide every recorded message again, with the credit, permissions, rates and settings of the time.

    :param db: The database holding the engine's event log.  The engine can be running on it.
    :param work: What each node of the graph did is added to this, by the node's name.
    :raises ValueError: If there is no record to replay, or it does not fit together.
    """
    database = get_database(db)
    if database.dialect == SQLITE and not os.path.exists(database.target):
        raise ValueError(f"There is no order log at {database.target}")  # opening it would create one
    if not (database.has_table("order_events") and database.has_table("engine_inputs")):
        raise ValueError(f"No engine inputs have been recorded in {database.description} yet")
    # Inputs first: a message logged in between is then left with the inputs that came before it
    inputs = read_inputs(database)
    events = read_events(database)

    starts = [i for i, recorded in enumerate(inputs) if isinstance(recorded.value, EngineStarted)]
    orders: dict[str, OrderSnapshot] = {}
    versions: dict[str, None] = {}
    differences: list[Difference] = []
    done = 0
    not_recorded = len(events)
    for start, following in zip(starts, [*starts[1:], None]):
        settings = inputs[start].value
        assert isinstance(settings, EngineStarted)
        until = len(events) if following is None else inputs[following].value.events  # type: ignore[attr-defined]
        if not done <= settings.events <= until <= len(events):
            raise ValueError("The recorded inputs do not belong to this order log")
        if start == starts[0]:
            not_recorded = settings.events
        orders = replay(events[done : settings.events], onto=orders)
        done = settings.events
        run = events[done:until]
        if not run:
            continue
        versions[settings.hgraph_version] = None
        responses = replay_through_graph(
            _batches(inputs[start + 1 : following], run),
            work=work,
            enforce_entitlements=settings.enforce_entitlements,
            allow_self_fill=settings.allow_self_fill,
            initial_orders=tuple(orders.values()),
            rules=settings.credit_rules,
        )
        if len(responses) != len(run):
            raise ValueError(f"{len(run)} messages were replayed, but the engine answered {len(responses)}")
        differences += [
            Difference(recorded=event, now=response)
            for event, response in zip(run, responses)
            if (event.message, event.accepted, event.reason) != (response.message, response.accepted, response.reason)
        ]
    return ReplayReport(
        checked=len(events) - not_recorded,
        not_recorded=not_recorded,
        hgraph_versions=tuple(versions),
        differences=tuple(differences),
    )
