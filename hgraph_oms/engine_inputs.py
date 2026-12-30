"""
Record of what the order engine knew when it made each decision.

The event log holds every order message and its outcome.  This holds the rest of what an outcome
depends on: credit positions, the firm's position and limits, permissions, market rates and the engine's settings.  With both,
:mod:`hgraph_oms.decision_replay` can put the same messages through the engine again.

A value is recorded only when it changes, stamped with the time of the engine cycle that used it.
"""

import json
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from typing import Any, Iterable, NamedTuple

from hgraph_oms.db import Database, get_database
from hgraph_oms.exposure import CreditRules
from hgraph_oms.model import (
    ContractLimits,
    CreditPosition,
    CreditRemoved,
    FirmLimits,
    FirmPosition,
    HeldElsewhere,
    MarketRates,
    OmsInput,
    PermissionUpdate,
)
from hgraph_oms.products import ProductSpec

__all__ = (
    "EngineStarted",
    "RecordedInput",
    "InputRecorder",
    "init_engine_inputs",
    "input_from_json",
    "input_to_json",
    "read_inputs",
)

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS engine_inputs (
    seq           {serial_primary_key},
    recorded_at   TEXT    NOT NULL,
    input_type    TEXT    NOT NULL,
    payload       TEXT    NOT NULL
)
"""


@dataclass(frozen=True, kw_only=True)
class EngineStarted(OmsInput):
    """The engine started, knowing its orders and settings but no credit, permissions or rates yet.

    :param events: How many events were in the log.
    :param hgraph_version: The hgraph release it ran on.
    """

    events: int
    hgraph_version: str
    enforce_entitlements: bool
    allow_self_fill: bool
    credit_rules: CreditRules


class RecordedInput(NamedTuple):
    """One row of the record."""

    value: OmsInput
    recorded_at: datetime


def init_engine_inputs(db: str | Database) -> None:
    """Create the ``engine_inputs`` table if it does not exist."""
    database = get_database(db)
    database.create(_CREATE_TABLE_SQL.format(serial_primary_key=database.serial_primary_key))


def _subject(value: OmsInput) -> tuple[str, str]:
    """What an input is about: a newer input about the same thing replaces it."""
    if isinstance(value, (CreditPosition, CreditRemoved)):
        return "credit", value.counterparty
    if isinstance(value, PermissionUpdate):
        return "permissions", value.user_id
    return type(value).__name__, ""


def _to_json(value: Any) -> Any:
    if isinstance(value, frozenset):
        return sorted(value)
    if isinstance(value, date):  # a datetime is a date as well
        return value.isoformat()
    raise TypeError(f"Cannot record a {type(value).__name__}")


def _pairs(values: Iterable[Any]) -> tuple[tuple[str, Any], ...]:
    return tuple((name, number) for name, number in values)


def _rules(fields: dict[str, Any]) -> CreditRules:
    products = (
        ProductSpec(
            **{
                **product,
                "aliases": tuple(product["aliases"]),
                "tickers": tuple(product["tickers"]),
                # Not on what was recorded before they were added
                **{
                    name: _pairs(product.get(name, ()))
                    for name in ("last_trading_days", "position_limits", "spot_month_from")
                },
            }
        )
        for product in fields["products"]
    )
    return CreditRules(
        **{
            **fields,
            "products": tuple(products),
            "override_approvals": tuple(fields["override_approvals"]),
            "reference_prices": _pairs(fields["reference_prices"]),
            "fx_rates": _pairs(fields["fx_rates"]),
        }
    )


def input_to_json(value: OmsInput) -> str:
    return json.dumps(asdict(value), default=_to_json)


def input_from_json(input_type: str, payload: str) -> OmsInput:
    fields = json.loads(payload)
    if input_type == "CreditPosition":
        for name, parse in (
            ("effective_date", date.fromisoformat),
            ("expiry_date", date.fromisoformat),
            ("utilized_as_of", datetime.fromisoformat),
        ):
            fields[name] = parse(fields[name]) if fields[name] else None
        return CreditPosition(**fields)
    if input_type == "CreditRemoved":
        return CreditRemoved(**fields)
    if input_type == "PermissionUpdate":
        return PermissionUpdate(user_id=fields["user_id"], actions=frozenset(fields["actions"]))
    if input_type == "MarketRates":
        return MarketRates(**{name: _pairs(values) for name, values in fields.items()})
    if input_type == "FirmPosition":
        elsewhere = tuple(HeldElsewhere(**row) for row in fields["elsewhere"])
        return FirmPosition(as_of=datetime.fromisoformat(fields["as_of"]), elsewhere=elsewhere)
    if input_type == "FirmLimits":
        contracts = tuple(
            ContractLimits(
                instrument=row["instrument"],
                position_limits=_pairs(row["position_limits"]),
                spot_month_from=_pairs(row["spot_month_from"]),
            )
            for row in fields["contracts"]
        )
        return FirmLimits(as_of=datetime.fromisoformat(fields["as_of"]), contracts=contracts)
    if input_type == "EngineStarted":
        return EngineStarted(**{**fields, "credit_rules": _rules(fields["credit_rules"])})
    raise ValueError(f"Unknown engine input: {input_type!r}")


class InputRecorder:
    """Records one run of an engine, from its start.

    :param db: The database holding the engine's event log.
    """

    def __init__(self, db: str | Database, started: EngineStarted):
        self._db = get_database(db)
        self._latest: dict[tuple[str, str], OmsInput] = {}
        init_engine_inputs(self._db)
        self.record((started,), datetime.now(timezone.utc))

    def record(self, values: Iterable[OmsInput], at: datetime) -> None:
        """Record the inputs that differ from the last ones recorded about the same thing."""
        changed = {}
        for value in values:
            changed[_subject(value)] = value
        changed = {subject: value for subject, value in changed.items() if self._latest.get(subject) != value}
        if not changed:
            return
        self._db.executemany(
            "INSERT INTO engine_inputs (recorded_at, input_type, payload) VALUES (?, ?, ?)",
            [(at.isoformat(), type(v).__name__, input_to_json(v)) for v in changed.values()],
        )
        self._latest.update(changed)


def read_inputs(db: str | Database) -> list[RecordedInput]:
    """Return everything recorded, oldest first."""
    rows = get_database(db).query("SELECT recorded_at, input_type, payload FROM engine_inputs ORDER BY seq")
    return [
        RecordedInput(input_from_json(row["input_type"], row["payload"]), datetime.fromisoformat(row["recorded_at"]))
        for row in rows
    ]
