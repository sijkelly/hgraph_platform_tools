"""
Backing up a deployment to one file, and restoring it.

A backup is a ``.tar.gz`` of every store's rows as JSON lines and the booked trade files, with a manifest of
row counts and checksums.  It does not depend on the kind of database, so a deployment backed up on SQLite can be
restored to PostgreSQL.

It can be taken while the API runs.  On PostgreSQL every table is read at one moment.  On SQLite each store is a
file of its own, so the order log is read last: whatever the other stores hold is then in the log too, and a fill
the log has but the bookings do not is booked again when the restored API starts, as after a crash.

A restore only ever writes to an empty deployment.  It never overwrites one.
"""

import gzip
import hashlib
import json
import os
import re
import shutil
import tarfile
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Iterator

from hgraph_api.config import api_config
from hgraph_api.routers.price_requests import PRICE_REQUESTS_DB
from hgraph_api.routers.proposals import PROPOSALS_DB
from hgraph_api.services.order_engine import (
    CREDIT_MESSAGES_DB,
    FIRM_POSITION_DB,
    MARKET_RATES_DB,
    ORDER_EVENTS_DB,
    SETTINGS_LOG_DB,
    TRADE_BOOKINGS_DB,
    order_db_target,
)
from hgraph_entitlements import get_db_connection, initialize_db
from hgraph_oms.booking import init_booking_db
from hgraph_oms.credit_messages import CreditMessageStore
from hgraph_oms.db import SQLITE, Database, Transaction, get_database
from hgraph_oms.engine_inputs import init_engine_inputs
from hgraph_oms.event_log import init_event_log, message_from_dict, replay
from hgraph_oms.exposure import CreditRules
from hgraph_oms.firm_position import FirmLimitsStore, FirmPositionStore
from hgraph_oms.market_rates import MarketRateStore
from hgraph_oms.price_requests import PriceRequestStore
from hgraph_oms.proposals import ProposalStore
from hgraph_oms.settings import database_target, tenant_id
from hgraph_oms.settings_log import SettingsLog
from hgraph_static_admin.credit_store import init_credit_db
from hgraph_static_admin.party_store import init_party_db
from hgraph_static_admin.portfolio_store import init_portfolio_db

__all__ = ("BackupError", "Summary", "TABLES", "create_backup", "verify_backup", "restore_backup", "prune_backups")

FORMAT = 1
_MANIFEST = "manifest.json"
_ENTITLEMENTS_DB = "hgraph_entitlements.db"
_SEQ = "seq"  # numbers rows in the order they were added; a restore adds them in that order again
_LOCK = "order-engine"
_BATCH = 1000


class BackupError(Exception):
    """The backup could not be made, is damaged, or cannot be restored here."""


@dataclass(frozen=True)
class _Store:
    """:param filename: Its SQLite file. :param tables: Parents before the tables that refer to them."""

    filename: str
    tables: tuple[str, ...]
    create: Callable[[str], object]


def _create_entitlements(target: str) -> None:
    connection = get_db_connection(target)
    try:
        initialize_db(connection)
    finally:
        connection.close()


def _create_order_log(target: str) -> None:
    init_event_log(target)
    init_engine_inputs(target)


def _create_firm_stores(target: str) -> None:
    FirmPositionStore(target)
    FirmLimitsStore(target)


# The order log comes last: see the module's description
_STORES = (
    _Store(_ENTITLEMENTS_DB, ("user_entitlements",), _create_entitlements),
    _Store("party_data.db", ("legal_entities", "trading_relationships"), init_party_db),
    _Store("portfolio_data.db", ("portfolios", "books"), init_portfolio_db),
    _Store("credit_data.db", ("credit_limits", "credit_utilizations"), init_credit_db),
    _Store(MARKET_RATES_DB, ("market_rates",), MarketRateStore),
    _Store(SETTINGS_LOG_DB, ("settings_changes",), SettingsLog),
    _Store(PROPOSALS_DB, ("order_proposals", "proposal_changes"), ProposalStore),
    _Store(PRICE_REQUESTS_DB, ("price_requests",), PriceRequestStore),
    _Store(CREDIT_MESSAGES_DB, ("credit_messages",), lambda target: CreditMessageStore(target, CreditRules())),
    _Store(FIRM_POSITION_DB, ("firm_position", "firm_limits"), _create_firm_stores),
    _Store(
        TRADE_BOOKINGS_DB,
        ("trade_versions", "trade_version_deliveries", "trade_version_replies", "trade_version_resends"),
        init_booking_db,
    ),
    _Store(ORDER_EVENTS_DB, ("order_events", "engine_inputs"), _create_order_log),
)
TABLES = tuple(table for store in _STORES for table in store.tables)
# Copied into the tables above when the API starts
_REPLACED_TABLES = {"trade_bookings": "trade_versions", "trade_deliveries": "trade_version_deliveries"}


@dataclass(frozen=True, kw_only=True)
class Summary:
    """What a backup holds.

    :param left_out: Tables found beside the platform's own, which are not in the backup.
    """

    path: str
    created_at: str
    tenant_id: str
    rows: dict[str, int]
    files: int
    orders: int
    left_out: tuple[str, ...] = ()


# ---------------------------------------------------------------------------
# Where the data is
# ---------------------------------------------------------------------------


def _target(store: _Store, db_dir: str) -> str:
    if store.filename == _ENTITLEMENTS_DB:
        return database_target(os.getenv("ENTITLEMENTS_DB_PATH") or api_config["ENTITLEMENTS_DB_PATH"])
    return order_db_target(None, db_dir, store.filename)


def _databases(db_dir: str) -> list[tuple[Database, list[_Store]]]:
    """Each database and the stores in it: one with all of them on PostgreSQL, one each on SQLite."""
    found: dict[str, tuple[Database, list[_Store]]] = {}
    for store in _STORES:
        target = _target(store, db_dir)
        found.setdefault(target, (get_database(target), []))[1].append(store)
    return list(found.values())


def _exists(database: Database) -> bool:
    """Whether there is a database to read. Opening a missing SQLite file would create it."""
    return database.dialect != SQLITE or os.path.exists(database.target)


def _trade_dir(db_dir: str) -> str:
    return os.getenv("TRADE_OUTPUT_DIR") or api_config.get("TRADE_OUTPUT_DIR") or os.path.join(db_dir, "booked_trades")


def _require_directory(path: str) -> None:
    if not os.path.isdir(path):
        raise BackupError(f"The directory {path} does not exist")


# ---------------------------------------------------------------------------
# Creating
# ---------------------------------------------------------------------------


def _sha256(path: str) -> str:
    with open(path, "rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def _write_table(tx: Transaction, database: Database, table: str, path: str) -> int:
    rows = 0
    with open(path, "w", encoding="utf-8") as file:
        for row in tx.stream(f"SELECT * FROM {table} ORDER BY {_order_of(tx, database, table)}"):
            row.pop(_SEQ, None)
            file.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
            rows += 1
    return rows


def _order_of(tx: Transaction, database: Database, table: str) -> str:
    """What to sort by so that rows are restored in the order they were added, where the database keeps it."""
    if database.dialect == SQLITE:
        return "rowid"
    numbered = tx.query(
        "SELECT 1 AS found FROM pg_attribute WHERE attrelid = to_regclass(?) AND attname = ?", (table, _SEQ)
    )
    return _SEQ if numbered else "1"


def _copy_trade_files(source: str, target: str) -> None:
    """Copy the booked trade files. Ones that disappear or are half-written are not referred to by the bookings yet."""
    for folder, _folders, names in os.walk(source):
        for name in names:
            path = os.path.join(target, os.path.relpath(os.path.join(folder, name), source))
            os.makedirs(os.path.dirname(path), exist_ok=True)
            try:
                shutil.copyfile(os.path.join(folder, name), path)
            except FileNotFoundError:
                continue


def create_backup(db_dir: str, directory: str) -> Summary:
    """Write a backup of this deployment into ``directory``, then read it back to check it.

    The file only gets its final name once it has been checked.

    :raises BackupError: If there is nothing to back up, or it could not be written or read back.
    """
    _require_directory(db_dir)
    _require_directory(directory)
    now = datetime.now(timezone.utc)
    tenant = tenant_id()
    rows: dict[str, int] = {}
    left_out: list[str] = []
    trade_dir = _trade_dir(db_dir)

    with tempfile.TemporaryDirectory(prefix=".backup-", dir=directory) as work:
        content = os.path.join(work, "content")
        os.makedirs(os.path.join(content, "tables"))
        os.makedirs(os.path.join(content, "trades"))
        for database, stores in _databases(db_dir):
            if not _exists(database):
                continue
            present = set(database.tables())
            left_out += present - set(TABLES) - set(_REPLACED_TABLES)
            for old, new in _REPLACED_TABLES.items():
                if old in present and new not in present:
                    raise BackupError(
                        f"{old} is from an older version: start this version of the API once, then back up"
                    )
            with database.snapshot() as tx:
                for table in (table for store in stores for table in store.tables if table in present):
                    rows[table] = _write_table(tx, database, table, os.path.join(content, "tables", f"{table}.jsonl"))
            # After the bookings that name them were read
            if "trade_versions" in present:
                _copy_trade_files(trade_dir, os.path.join(content, "trades"))
        if not rows:
            raise BackupError(f"There is nothing to back up in {db_dir}: no database was found")

        names = sorted(
            os.path.relpath(os.path.join(folder, name), content)
            for folder, _folders, found in os.walk(content)
            for name in found
        )
        manifest = {
            "format": FORMAT,
            "created_at": now.isoformat(),
            "tenant_id": tenant,
            "trade_dir": trade_dir,
            "rows": rows,
            "sha256": {name: _sha256(os.path.join(content, name)) for name in names},
        }
        with open(os.path.join(content, _MANIFEST), "w", encoding="utf-8") as file:
            json.dump(manifest, file, indent=2)

        finished = os.path.join(work, "backup.tar.gz")
        # Owner only: it holds the customer's data
        with os.fdopen(os.open(finished, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb", compresslevel=6) as packed:
                with tarfile.open(fileobj=packed, mode="w") as archive:
                    for name in (_MANIFEST, *names):
                        archive.add(os.path.join(content, name), arcname=name)
            raw.flush()
            os.fsync(raw.fileno())
        summary = verify_backup(finished)
        path = os.path.join(directory, f"{_prefix(tenant)}{now:%Y%m%dT%H%M%S}Z.tar.gz")
        if os.path.exists(path):
            raise BackupError(f"{path} exists already")
        os.replace(finished, path)
    return Summary(**{**vars(summary), "path": path, "left_out": tuple(sorted(left_out))})


def _prefix(tenant: str) -> str:
    return f"oms-{tenant}-" if tenant else "oms-"


def prune_backups(directory: str, keep: int) -> list[str]:
    """Delete this deployment's oldest backups in ``directory`` beyond the newest ``keep``. Returns their names."""
    if keep < 1:
        raise BackupError("At least one backup must be kept")
    ours = re.compile(rf"{re.escape(_prefix(tenant_id()))}\d{{8}}T\d{{6}}Z\.tar\.gz")
    found = sorted(name for name in os.listdir(directory) if ours.fullmatch(name))
    for name in found[:-keep]:
        os.remove(os.path.join(directory, name))
    return found[:-keep]


# ---------------------------------------------------------------------------
# Checking
# ---------------------------------------------------------------------------


@contextmanager
def _unpacked(path: str, work_dir: str | None = None) -> Iterator[tuple[dict[str, Any], str]]:
    """Unpack a backup into a temporary directory and check it against its manifest.

    :raises BackupError: If it is damaged, incomplete, or holds anything the manifest does not list.
    """
    with tempfile.TemporaryDirectory(prefix=".restore-", dir=work_dir) as work:
        try:
            with tarfile.open(path, mode="r:gz") as archive:
                archive.extractall(work, filter="data")  # refuses links and paths that lead outside
            with open(os.path.join(work, _MANIFEST), encoding="utf-8") as file:
                manifest = json.load(file)
            version, checksums = manifest["format"], manifest["sha256"]
        except (OSError, EOFError, tarfile.TarError, ValueError, KeyError) as exc:
            raise BackupError(f"{path} is not a readable backup: {type(exc).__name__}: {exc}") from exc
        if version != FORMAT:
            raise BackupError(f"{path} is in format {version}, and this version reads format {FORMAT}")
        found = {
            os.path.relpath(os.path.join(folder, name), work)
            for folder, _folders, names in os.walk(work)
            for name in names
        } - {_MANIFEST}
        if found != set(checksums):
            raise BackupError(f"{path} does not hold the files it says it does")
        for name, expected in checksums.items():
            if _sha256(os.path.join(work, name)) != expected:
                raise BackupError(f"{path} is damaged: {name} has changed since the backup was made")
        if unknown := sorted(set(manifest["rows"]) - set(TABLES)):
            raise BackupError(f"{path} is from a newer version: it has {', '.join(unknown)}")
        yield manifest, work


def _lines(work: str, table: str) -> Iterator[dict[str, Any]]:
    path = os.path.join(work, "tables", f"{table}.jsonl")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as file:
            for line in file:
                yield json.loads(line)


def _summary(path: str, manifest: dict[str, Any], work: str) -> Summary:
    """Check that the rows are all there and that the orders can be rebuilt from the log."""
    for table, expected in manifest["rows"].items():
        if (count := sum(1 for _row in _lines(work, table))) != expected:
            raise BackupError(f"{path} should have {expected} rows of {table}, but has {count}")
    try:
        events = (
            (message_from_dict(json.loads(r["payload"])), bool(r["accepted"]), r["reason"], _time(r["recorded_at"]))
            for r in _lines(work, "order_events")
        )
        orders = len(replay(events))
    except Exception as exc:
        raise BackupError(f"The orders in {path} cannot be rebuilt: {exc}") from exc
    return Summary(
        path=path,
        created_at=manifest["created_at"],
        tenant_id=manifest["tenant_id"],
        rows=manifest["rows"],
        files=sum(name.startswith("trades/") for name in manifest["sha256"]),
        orders=orders,
    )


def _time(text: str) -> datetime:
    return datetime.fromisoformat(text)


def verify_backup(path: str) -> Summary:
    """Check a backup without restoring it: its checksums, its row counts, and that its orders can be rebuilt.

    :raises BackupError: If anything is wrong with it.
    """
    with _unpacked(path) as (manifest, work):
        return _summary(path, manifest, work)


# ---------------------------------------------------------------------------
# Restoring
# ---------------------------------------------------------------------------


def _require_empty(databases: Iterable[tuple[Database, list[_Store]]], trade_dir: str) -> None:
    for database, stores in databases:
        if database.dialect == SQLITE:
            # A file with no rows still means the API may be running on it, which would not see what is restored
            if os.path.exists(database.target):
                raise BackupError(
                    f"{database.target} exists. A restore only writes to an empty deployment: "
                    "stop the API and move its data away first"
                )
            _require_directory(os.path.dirname(os.path.abspath(database.target)))
            continue
        present = set(database.tables())
        for table in (table for store in stores for table in store.tables if table in present):
            if database.query(f"SELECT 1 AS found FROM {table} LIMIT 1"):
                raise BackupError(
                    f"{database.description} already has data in {table}. A restore only writes to an empty "
                    "deployment: use a new database, or a new DATABASE_SCHEMA"
                )
    if os.path.isdir(trade_dir) and os.listdir(trade_dir):
        raise BackupError(f"{trade_dir} already has files in it: move them away first")


def _relocated(row: dict[str, Any], old_dir: str, new_dir: str) -> dict[str, Any]:
    """Point a booking at its file's new place, which delivery to the ETRM reads it from."""
    detail = row["detail"]
    if row["status"] == "Booked" and detail.startswith(old_dir.rstrip("/") + "/"):
        return {**row, "detail": os.path.join(new_dir, os.path.relpath(detail, old_dir))}
    return row


def _insert(tx: Transaction, table: str, rows: Iterable[dict[str, Any]]) -> None:
    batch: list[tuple[Any, ...]] = []
    columns: tuple[str, ...] = ()

    def write() -> None:
        if batch:
            marks = ", ".join("?" * len(columns))
            tx.executemany(f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({marks})", batch)
            batch.clear()

    for row in rows:
        if tuple(row) != columns:
            write()
            columns = tuple(row)
            if bad := [column for column in columns if not re.fullmatch(r"[a-z_]+", column)]:
                raise BackupError(f"{table} has a column that cannot be restored: {bad[0]!r}")
        batch.append(tuple(row.values()))
        if len(batch) >= _BATCH:
            write()
    write()


def restore_backup(path: str, db_dir: str) -> Summary:
    """Restore a backup to this deployment, which must be empty and not running.

    If it fails part way, what was written is taken away again.

    :raises BackupError: If the backup is damaged or for another customer, or the deployment is not empty.
    """
    _require_directory(db_dir)
    trade_dir = _trade_dir(db_dir)
    with _unpacked(path) as (manifest, work):
        summary = _summary(path, manifest, work)
        if manifest["tenant_id"] != tenant_id():
            raise BackupError(
                f"The backup is of tenant '{manifest['tenant_id']}', but this deployment's TENANT_ID is '{tenant_id()}'"
            )
        databases = _databases(db_dir)
        locked: list[Database] = []
        try:
            for database, _stores in databases:
                if not database.try_lock(_LOCK):
                    raise BackupError(f"The API is running on {database.description}: stop it first")
                locked.append(database)
            _require_empty(databases, trade_dir)
            _write(manifest, work, databases, trade_dir)
        finally:
            for database in locked:
                database.unlock(_LOCK)
    return summary


def _write(manifest: dict[str, Any], work: str, databases: list[tuple[Database, list[_Store]]], trade_dir: str) -> None:
    """Write everything to a deployment known to be empty, or nothing."""
    try:
        source = os.path.join(work, "trades")
        if os.path.isdir(source):
            shutil.copytree(source, trade_dir, dirs_exist_ok=True)
        for database, stores in databases:
            for store in stores:
                store.create(database.target)
            with database.transaction() as tx:
                for table in (table for store in stores for table in store.tables):
                    rows: Iterable[dict[str, Any]] = _lines(work, table)
                    if table == "trade_versions":
                        rows = (_relocated(row, manifest["trade_dir"], trade_dir) for row in rows)
                    _insert(tx, table, rows)
                    count = tx.query(f"SELECT COUNT(*) AS n FROM {table}")[0]["n"]
                    if count != manifest["rows"].get(table, 0):
                        raise BackupError(f"{table} has {count} rows after the restore, not {manifest['rows'][table]}")
    except BaseException:
        for database, _stores in databases:
            if database.dialect == SQLITE:
                for suffix in ("", "-wal", "-shm"):
                    if os.path.exists(database.target + suffix):
                        os.remove(database.target + suffix)
        for name in os.listdir(trade_dir) if os.path.isdir(trade_dir) else ():
            left = os.path.join(trade_dir, name)
            shutil.rmtree(left) if os.path.isdir(left) else os.remove(left)
        raise
