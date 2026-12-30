"""
The whole firm's position in exchange contracts, as the ETRM reports it.

An exchange's limit covers everything the firm holds, wherever it was traded.  The ETRM sends its full position, which
has this platform's trades in it as far as they have been booked there.  :func:`held_elsewhere` takes those out once,
when the report arrives.  What is left was traded elsewhere, and the position check adds it to this platform's own
trades, which it always knows.  So a trade is counted once whether it has reached the ETRM yet, is still on its way or
was refused.

The message format is in ``docs/etrm.md``.
"""

import json
import math
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping

from hgraph_oms.db import Database, get_database
from hgraph_oms.engine_inputs import input_from_json, input_to_json
from hgraph_oms.etrm import contract_key
from hgraph_oms.model import FirmPosition, HeldElsewhere, OrderDetails
from hgraph_oms.products import ProductSpec, find_product, months_in, priced_quantity

__all__ = (
    "ReportedContract",
    "PositionReport",
    "parse_position_report",
    "contracts_by_name",
    "held_elsewhere",
    "FirmPositionStore",
)

_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
_CLOCK_DIFFERENCE = timedelta(minutes=1)

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS firm_position (
    id           INTEGER PRIMARY KEY,
    received_at  TEXT NOT NULL,
    payload      TEXT NOT NULL
)
"""


@dataclass(frozen=True, kw_only=True)
class ReportedContract:
    """:param instrument: The ETRM's name for the contract."""

    instrument: str
    month: str
    lots: float
    option_type: str = ""
    strike: float | None = None


@dataclass(frozen=True, kw_only=True)
class PositionReport:
    """:param as_of: The report has every deal booked in the ETRM up to this time."""

    as_of: datetime
    contracts: tuple[ReportedContract, ...]


def _number(row: Mapping[str, Any], name: str) -> float:
    value = row.get(name)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{name} must be a number")
    return float(value)


def _contract(row: Any) -> ReportedContract:
    if not isinstance(row, dict):
        raise ValueError("it is not an object")
    instrument, month, option_type = row.get("instrument"), row.get("contractMonth"), row.get("optionType") or ""
    if not isinstance(instrument, str) or not instrument.strip():
        raise ValueError("it has no instrument")
    if not isinstance(month, str) or not _MONTH.match(month):
        raise ValueError("contractMonth must look like 2027-02")
    if option_type not in ("", "Call", "Put"):
        raise ValueError("optionType must be Call or Put")
    return ReportedContract(
        instrument=instrument.strip(),
        month=month,
        lots=_number(row, "lots"),
        option_type=option_type,
        strike=_number(row, "strike") if option_type else None,
    )


def parse_position_report(raw: bytes | str | None, *, now: datetime) -> PositionReport:
    """Read a report from a JSON message.

    :raises ValueError: If any of it cannot be read.  Half a report would make the position look smaller than it is.
    """
    try:
        data = json.loads(raw or b"")
    except ValueError as exc:
        raise ValueError(f"It is not JSON: {exc}") from exc
    if not isinstance(data, dict) or not isinstance(data.get("positions"), list):
        raise ValueError("It has no list of positions")
    try:
        as_of = datetime.fromisoformat(data["asOf"])
    except (KeyError, TypeError, ValueError):
        raise ValueError("It has no usable asOf time") from None
    if as_of.tzinfo is None:
        raise ValueError("Its asOf time does not say which time zone it is in")
    if as_of > now + _CLOCK_DIFFERENCE:
        raise ValueError(f"Its asOf time, {as_of.isoformat()}, is in the future")
    contracts = []
    for number, row in enumerate(data["positions"], start=1):
        try:
            contracts.append(_contract(row))
        except ValueError as exc:
            raise ValueError(f"Position {number}: {exc}") from None
    return PositionReport(as_of=as_of.astimezone(timezone.utc), contracts=tuple(contracts))


def contracts_by_name(
    products: Iterable[ProductSpec], futures: Mapping[str, str] | None
) -> dict[tuple[str, bool], ProductSpec]:
    """Return each exchange contract by the name the ETRM reports it under, and whether it is an option.

    :param futures: The ETRM's names, from its mapping.  ``None``: it uses the exchange and contract code.
    :raises ValueError: If two contracts have the same name, so that a report could mean either.
    """
    found: dict[tuple[str, bool], ProductSpec] = {}
    for product in products:
        if not product.is_listed:
            continue
        key = contract_key(product.exchange, product.contract_code, option=product.is_option)
        name = key if futures is None else futures.get(key)
        if name is None:
            continue
        if other := found.get((name, product.is_option)):
            raise ValueError(f"{other.name} and {product.name} are both called '{name}' in the ETRM")
        found[name, product.is_option] = product
    return found


def held_elsewhere(
    report: PositionReport,
    contracts: Mapping[tuple[str, bool], ProductSpec],
    booked: Iterable[tuple[OrderDetails, float]],
) -> tuple[FirmPosition, tuple[str, ...]]:
    """Take this platform's trades out of the firm's position.

    :param contracts: From :func:`contracts_by_name`.
    :param booked: The terms and quantity of each trade of ours the ETRM had booked by the time of the report.
    :returns: What is left, and the names in the report that are not contracts traded here.
    """
    lots: dict[tuple[str, str, str, float | None], float] = defaultdict(float)
    unknown = set()
    for row in report.contracts:
        product = contracts.get((row.instrument, bool(row.option_type)))
        if product is None:
            unknown.add(row.instrument)
        else:
            lots[product.name, row.month, row.option_type, row.strike] += row.lots
    reported = {product.name: product for product in contracts.values()}
    for details, quantity in booked:
        try:
            product = reported.get(find_product(details.instrument, reported.values()).name)
        except ValueError:
            continue  # not an exchange contract the ETRM reports
        assert product is not None
        month = months_in(details.delivery_period)[0]
        size = priced_quantity(quantity, details.unit, month, product) / priced_quantity(1.0, "lots", month, product)
        lots[product.name, month, details.option_type, details.strike] -= size if details.side == "Buy" else -size
    rows = tuple(
        HeldElsewhere(instrument=name, month=month, option_type=option_type, strike=strike, lots=round(total, 6))
        for (name, month, option_type, strike), total in lots.items()
        if round(total, 6)
    )
    return FirmPosition(as_of=report.as_of, elsewhere=rows), tuple(sorted(unknown))


class FirmPositionStore:
    """Keeps the latest position, so that it is there after a restart.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`.
    """

    def __init__(self, db: str | Database):
        self._db = get_database(db)
        if self._db.needs_init("firm_position"):
            self._db.create(_CREATE_TABLE_SQL)

    def save(self, position: FirmPosition) -> None:
        self._db.execute(
            "INSERT INTO firm_position (id, received_at, payload) VALUES (1, ?, ?) "
            "ON CONFLICT (id) DO UPDATE SET received_at = excluded.received_at, payload = excluded.payload",
            (datetime.now(timezone.utc).isoformat(), input_to_json(position)),
        )

    def latest(self) -> FirmPosition | None:
        rows = self._db.query("SELECT payload FROM firm_position")
        if not rows:
            return None
        position = input_from_json("FirmPosition", rows[0]["payload"])
        assert isinstance(position, FirmPosition)
        return position
