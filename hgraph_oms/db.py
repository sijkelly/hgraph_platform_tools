"""
The order core's database access: SQLite for development, PostgreSQL for deployment.

A store is opened on a *target*, which is either a SQLite file path or a
``postgresql://`` URL.  :class:`Database` hides the differences that matter to
the stores:

* SQL is written once, with ``?`` placeholders, in the subset both databases
  understand (including ``INSERT ... ON CONFLICT``).
* Rows come back as dicts.
* Tables that are read in insertion order declare :attr:`Database.seq_column`
  and sort by :meth:`Database.row_order`, since PostgreSQL has no ``rowid``.
* PostgreSQL connections are pooled; SQLite opens a connection per operation,
  as before.

``psycopg`` is only needed, and only imported, for PostgreSQL targets.
"""

import logging
import queue
import re
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence
from urllib.parse import parse_qs, urlsplit

__all__ = ("SQLITE", "POSTGRES", "Transaction", "Database", "with_schema", "connect", "get_database", "close_databases")

logger = logging.getLogger(__name__)

SQLITE = "sqlite"
POSTGRES = "postgres"

_POSTGRES_SCHEMES = ("postgresql", "postgres")
_DEFAULT_POOL_SIZE = 5
_POOL_TIMEOUT = 30.0

# Advisory locks are per database; including the schema keeps separate schemas independent.
# Parameters: the schema the connection was opened on (or NULL), then the lock's name.
_LOCK_KEY_SQL = "hashtextextended('hgraph_oms:' || COALESCE(?::text, current_schema(), '') || ':' || ?::text, 0)"

_SCHEMA_NAME = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
_SEARCH_PATH_OPTION = re.compile(r"-c\s*search_path=([A-Za-z0-9_]+)\s*$")


def with_schema(target: str, schema: str) -> str:
    """Return ``target`` narrowed to one PostgreSQL schema, which is created when first used.

    This is how several tenants share a PostgreSQL database without seeing each other's data.
    A SQLite target is returned unchanged: there, each tenant has its own files.

    :raises ValueError: If the schema name is not a plain lower-case identifier, or the URL
        already sets connection options.
    """
    if not schema or urlsplit(target).scheme not in _POSTGRES_SCHEMES:
        return target
    if not _SCHEMA_NAME.match(schema):
        raise ValueError(f"Schema '{schema}' must be lower-case letters, digits and '_', not starting with a digit")
    if "options" in parse_qs(urlsplit(target).query):
        raise ValueError("The database URL already sets connection options; give the schema there instead")
    return f"{target}{'&' if urlsplit(target).query else '?'}options=-csearch_path%3D{schema}"


class Transaction:
    """Statements run inside one transaction. Obtained from :meth:`Database.transaction`."""

    def __init__(self, database: "Database", connection: Any):
        self._database = database
        self._connection = connection

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        """Run a statement and return the number of rows it changed."""
        return self._connection.execute(self._database.sql(sql), tuple(params)).rowcount

    def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> None:
        rows = [tuple(row) for row in rows]
        if not rows:
            return
        if self._database.dialect == POSTGRES:
            with self._connection.cursor() as cursor:
                cursor.executemany(self._database.sql(sql), rows)
        else:
            self._connection.executemany(sql, rows)

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """Run a ``SELECT`` and return its rows as dicts keyed by column name."""
        cursor = self._connection.execute(self._database.sql(sql), tuple(params))
        return [dict(row) for row in cursor.fetchall()]

    def stream(self, sql: str) -> Iterator[dict[str, Any]]:
        """Run a ``SELECT`` and yield its rows one at a time, for tables too big to hold in memory."""
        if self._database.dialect == POSTGRES:
            with self._connection.cursor(name="stream") as cursor:  # a named cursor fetches in batches
                cursor.execute(self._database.sql(sql))
                yield from cursor
        else:
            for row in self._connection.execute(sql):
                yield dict(row)


class Database:
    """One database, opened on a SQLite path or a ``postgresql://`` URL.

    :param target: SQLite file path, or a PostgreSQL connection URL.
    :param pool_size: The most PostgreSQL connections kept open at once.
    """

    def __init__(self, target: str, *, pool_size: int = _DEFAULT_POOL_SIZE):
        if not target:
            raise ValueError("A database path or URL is required")
        self.target = target
        self.dialect = POSTGRES if urlsplit(target).scheme in _POSTGRES_SCHEMES else SQLITE
        #: The PostgreSQL schema the target is narrowed to (see :func:`with_schema`), if any
        self.schema = ""
        if self.dialect == POSTGRES:
            options = parse_qs(urlsplit(target).query).get("options", [""])[-1]
            match = _SEARCH_PATH_OPTION.search(options)
            self.schema = match.group(1) if match else ""
        self._pool: queue.LifoQueue = queue.LifoQueue()
        self._slots = threading.BoundedSemaphore(pool_size)
        self._locks: dict[str, Any] = {}
        self._closed = False
        self._schema_ready = not self.schema
        self._initialised: set[str] = set()

    # ------------------------------------------------------------------
    # What differs between the two databases
    # ------------------------------------------------------------------

    @property
    def description(self) -> str:
        """Where the data is, without credentials; safe to log."""
        if self.dialect == SQLITE:
            return self.target
        parts = urlsplit(self.target)
        location = f"postgresql://{parts.hostname or ''}{':' + str(parts.port) if parts.port else ''}{parts.path}"
        return f"{location} (schema {self.schema})" if self.schema else location

    @property
    def seq_column(self) -> str:
        """Column definition, for ``CREATE TABLE``, that records insertion order; see :meth:`row_order`.

        Empty for SQLite, which numbers rows itself.
        """
        return "seq BIGINT GENERATED ALWAYS AS IDENTITY," if self.dialect == POSTGRES else ""

    @property
    def serial_primary_key(self) -> str:
        """Type and constraint of an auto-numbered primary key column."""
        if self.dialect == POSTGRES:
            return "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY"
        return "INTEGER PRIMARY KEY AUTOINCREMENT"

    def row_order(self, alias: str = "") -> str:
        """The expression to ``ORDER BY`` for insertion order, on a table declared with :attr:`seq_column`."""
        column = "seq" if self.dialect == POSTGRES else "rowid"
        return f"{alias}.{column}" if alias else column

    def sql(self, statement: str) -> str:
        """Translate a statement written with ``?`` placeholders for this database."""
        if self.dialect == SQLITE:
            return statement
        if "%" in statement:
            raise ValueError("SQL for the order stores must not contain '%'")
        return statement.replace("?", "%s")

    # ------------------------------------------------------------------
    # Running statements
    # ------------------------------------------------------------------

    @contextmanager
    def transaction(self) -> Iterator[Transaction]:
        """Run statements in one transaction: committed on exit, rolled back if the block raises."""
        if self.dialect == SQLITE:
            connection = sqlite3.connect(self.target)
            connection.row_factory = sqlite3.Row
            try:
                yield Transaction(self, connection)
                connection.commit()
            finally:
                connection.close()  # an uncommitted transaction is rolled back
            return

        connection = self._acquire()
        healthy = False
        try:
            yield Transaction(self, connection)
            connection.commit()
            healthy = True
        except BaseException:
            try:
                connection.rollback()
                healthy = True
            except Exception:
                logger.warning("Discarding a broken connection to %s", self.description)
            raise
        finally:
            self._release(connection, healthy)

    @contextmanager
    def snapshot(self) -> Iterator[Transaction]:
        """Read the database as it is at one moment, however long that takes and whatever else is writing."""
        with self.transaction() as tx:
            if self.dialect == SQLITE:
                tx.execute("BEGIN")
            else:
                tx.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            yield tx

    def tables(self) -> list[str]:
        """Return the names of the tables in the database (on PostgreSQL, in its schema)."""
        if self.dialect == POSTGRES:
            rows = self.query(
                "SELECT tablename AS name FROM pg_tables WHERE schemaname = COALESCE(?::text, current_schema())",
                (self.schema or None,),
            )
        else:
            rows = self.query("SELECT name FROM sqlite_master WHERE type = 'table' AND substr(name, 1, 7) != 'sqlite_'")
        return sorted(row["name"] for row in rows)

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        """Run one statement in its own transaction and return the number of rows it changed."""
        with self.transaction() as tx:
            return tx.execute(sql, params)

    def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> None:
        """Run one statement for every row, all in a single transaction."""
        with self.transaction() as tx:
            tx.executemany(sql, rows)

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """Run a ``SELECT`` and return its rows as dicts keyed by column name."""
        with self.transaction() as tx:
            return tx.query(sql, params)

    def has_table(self, name: str) -> bool:
        """Whether the database has this table."""
        if self.dialect == POSTGRES:
            return self.query("SELECT to_regclass(?) IS NOT NULL AS found", (name,))[0]["found"]
        return bool(self.query("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)))

    def needs_init(self, name: str) -> bool:
        """Whether a store's tables may still need creating: always on SQLite (the file can be
        replaced at any time), once per process and store on PostgreSQL."""
        if self.dialect == SQLITE:
            return True
        if name in self._initialised:
            return False
        self._initialised.add(name)
        return True

    def create(self, *statements: str) -> None:
        """Run schema statements (``CREATE TABLE IF NOT EXISTS`` and the like) in one transaction."""
        with self.transaction() as tx:
            if self.dialect == SQLITE:
                tx.execute("PRAGMA journal_mode = WAL")
            else:
                # Two processes creating the same table at once would otherwise collide
                tx.execute(f"SELECT pg_advisory_xact_lock({_LOCK_KEY_SQL})", (self.schema or None, "create-tables"))
                if self.schema:
                    tx.execute(f'CREATE SCHEMA IF NOT EXISTS "{self.schema}"')
                    self._schema_ready = True
            for statement in statements:
                tx.execute(statement)

    # ------------------------------------------------------------------
    # Single-writer lock
    # ------------------------------------------------------------------

    def try_lock(self, name: str) -> bool:
        """Claim a named lock for this process, so that only one writer uses the data at a time.

        On PostgreSQL the lock is held by a dedicated connection until :meth:`unlock` or the process
        ends, and is seen by every process using the same database and schema.  SQLite has no equivalent and the
        lock is always granted.

        :returns: ``False`` if another process (or this one) already holds the lock.
        """
        if self.dialect == SQLITE:
            return True
        if name in self._locks:
            return False
        connection = self._connect(autocommit=True)
        try:
            row = connection.execute(
                self.sql(f"SELECT pg_try_advisory_lock({_LOCK_KEY_SQL}) AS locked"), (self.schema or None, name)
            ).fetchone()
        except BaseException:
            connection.close()
            raise
        if not row["locked"]:
            connection.close()
            return False
        self._locks[name] = connection
        return True

    def holds_lock(self, name: str) -> bool:
        """Whether a lock taken with :meth:`try_lock` is still held.

        A PostgreSQL lock is lost with the connection that holds it, for example when the server restarts;
        from then on another process can take it.
        """
        if self.dialect == SQLITE:
            return True
        connection = self._locks.get(name)
        if connection is None:
            return False
        try:
            connection.execute("SELECT 1")
        except Exception:
            return False
        return True

    def check_writable(self) -> None:
        """Check that the database can be reached and would take a write, without writing anything.

        :raises Exception: Whatever the database raises if not.
        """
        if self.dialect == SQLITE:
            # Opened as an existing file: connecting to a missing one would create it, empty
            connection = sqlite3.connect(f"{Path(self.target).absolute().as_uri()}?mode=rw", uri=True, timeout=1.0)
            try:
                connection.execute("BEGIN IMMEDIATE")
                connection.rollback()
            finally:
                connection.close()
        elif self.query("SELECT current_setting('transaction_read_only') AS read_only")[0]["read_only"] == "on":
            raise RuntimeError(f"{self.description} is read-only")

    def unlock(self, name: str) -> None:
        """Release a lock taken with :meth:`try_lock`. Does nothing if it is not held."""
        connection = self._locks.pop(name, None)
        if connection is not None:
            connection.close()  # closing the session releases its advisory locks

    # ------------------------------------------------------------------
    # PostgreSQL connections
    # ------------------------------------------------------------------

    def _connect(self, *, autocommit: bool = False) -> Any:
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError:
            raise RuntimeError(
                "The 'psycopg' package is required for PostgreSQL. Install it with: uv pip install -e '.[postgres]'"
            ) from None
        return psycopg.connect(self.target, autocommit=autocommit, row_factory=dict_row, connect_timeout=10)

    def _acquire(self) -> Any:
        if self._closed:
            raise RuntimeError(f"The database {self.description} has been closed")
        if not self._slots.acquire(timeout=_POOL_TIMEOUT):
            raise TimeoutError(f"No connection to {self.description} became free within {_POOL_TIMEOUT:.0f}s")
        try:
            while True:
                try:
                    connection = self._pool.get_nowait()
                except queue.Empty:
                    return self._connect()
                if not connection.closed and not connection.broken:
                    return connection
                connection.close()
        except BaseException:
            self._slots.release()
            raise

    def _release(self, connection: Any, healthy: bool) -> None:
        try:
            if healthy and not self._closed and not connection.closed and not connection.broken:
                self._pool.put(connection)
            else:
                connection.close()
        finally:
            self._slots.release()

    def close(self) -> None:
        """Close pooled connections and release any locks. The database must not be used afterwards."""
        self._closed = True
        for name in list(self._locks):
            self.unlock(name)
        while True:
            try:
                self._pool.get_nowait().close()
            except queue.Empty:
                return


# ---------------------------------------------------------------------------
# sqlite3-style connections, for stores written against the sqlite3 module
# ---------------------------------------------------------------------------


class _Row(tuple):
    """A result row readable by position or by column name, like ``sqlite3.Row``."""

    _columns: tuple[str, ...] = ()

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, str):
            try:
                return tuple.__getitem__(self, self._columns.index(key))
            except ValueError:
                raise IndexError(f"No item with that key: {key}") from None
        return tuple.__getitem__(self, key)

    def keys(self) -> list[str]:
        return list(self._columns)


def _row_factory(cursor: Any) -> Any:
    columns = tuple(column.name for column in cursor.description or ())
    row_type = type("Row", (_Row,), {"_columns": columns})
    return row_type


class _PostgresCursor:
    def __init__(self, connection: "_PostgresConnection"):
        self._connection = connection
        self._cursor = connection._raw.cursor(row_factory=_row_factory)

    def execute(self, sql: str, params: Sequence[Any] = ()) -> "_PostgresCursor":
        if sql.lstrip().upper().startswith("PRAGMA"):
            return self  # SQLite housekeeping; nothing to do
        self._cursor.execute(self._connection._database.sql(sql), tuple(params))
        return self

    def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> "_PostgresCursor":
        self._cursor.executemany(self._connection._database.sql(sql), [tuple(row) for row in rows])
        return self

    def fetchone(self) -> Any:
        return self._cursor.fetchone() if self._cursor.description else None

    def fetchall(self) -> list[Any]:
        return self._cursor.fetchall() if self._cursor.description else []

    @property
    def rowcount(self) -> int:
        return self._cursor.rowcount


class _PostgresConnection:
    """A pooled PostgreSQL connection with the parts of the ``sqlite3`` connection API the stores use."""

    row_factory: Any = None  # accepted for compatibility; rows always read by position and by name

    def __init__(self, database: Database):
        self._database = database
        self._raw = database._acquire()
        self._healthy = True

    def cursor(self) -> _PostgresCursor:
        return _PostgresCursor(self)

    def execute(self, sql: str, params: Sequence[Any] = ()) -> _PostgresCursor:
        return self._run(lambda: self.cursor().execute(sql, params))

    def executemany(self, sql: str, rows: Iterable[Sequence[Any]]) -> _PostgresCursor:
        return self._run(lambda: self.cursor().executemany(sql, rows))

    def _run(self, action: Any) -> _PostgresCursor:
        try:
            return action()
        except BaseException:
            # PostgreSQL refuses further statements until the failed transaction is rolled back
            self.rollback()
            raise

    def commit(self) -> None:
        self._raw.commit()

    def rollback(self) -> None:
        try:
            self._raw.rollback()
        except Exception:
            self._healthy = False

    def close(self) -> None:
        raw, self._raw = self._raw, None
        if raw is None:
            return
        try:
            raw.rollback()  # like sqlite3, closing discards anything not committed
        except Exception:
            self._healthy = False
        self._database._release(raw, self._healthy)


def connect(target: "str | Database") -> Any:
    """Open a connection with the ``sqlite3`` connection interface on either kind of database.

    For a SQLite target this *is* ``sqlite3.connect``.  For PostgreSQL it returns a pooled
    connection that takes the same ``?`` placeholders, ignores ``PRAGMA`` statements, and whose
    rows can be read by position or by column name.  Close it when done, as with ``sqlite3``.
    """
    database = get_database(target)
    if database.dialect == SQLITE:
        return sqlite3.connect(database.target)
    if not database._schema_ready:
        database.create()
    return _PostgresConnection(database)


# ---------------------------------------------------------------------------
# Shared instances
# ---------------------------------------------------------------------------

_databases: dict[str, Database] = {}
_databases_lock = threading.Lock()


def get_database(target: "str | Database") -> Database:
    """Return the shared :class:`Database` for a target, so stores on one database share its pool."""
    if isinstance(target, Database):
        return target
    with _databases_lock:
        database = _databases.get(target)
        if database is None:
            database = _databases[target] = Database(target)
        return database


def close_databases() -> None:
    """Close every shared database, e.g. at shutdown or between tests."""
    with _databases_lock:
        databases = list(_databases.values())
        _databases.clear()
    for database in databases:
        database.close()
