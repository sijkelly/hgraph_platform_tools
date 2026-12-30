"""
Who changed a setting on screen, when, and from what to what.

Reference prices and roles decide which orders are accepted, so a change to one is
recorded with it: if it cannot be recorded, it is not made.
"""

import threading
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator

from hgraph_oms.db import Database, get_database

__all__ = ("SettingChange", "SettingsLog")

_CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS settings_changes (
    {seq_column}
    change_id  TEXT PRIMARY KEY,
    setting    TEXT NOT NULL,
    name       TEXT NOT NULL,
    old_value  TEXT NOT NULL,
    new_value  TEXT NOT NULL,
    changed_by TEXT NOT NULL,
    changed_at TEXT NOT NULL
)
"""

# One change at a time: each holds a database connection while it makes the change on another
_one_at_a_time = threading.Lock()


@dataclass(frozen=True, kw_only=True)
class SettingChange:
    """One change.

    :param setting: What kind of setting, such as ``role``.
    :param name: Which one: a product, a currency pair or a user ID.
    :param old_value: Empty if there was none.
    :param new_value: Empty if it was taken away.
    """

    setting: str
    name: str
    old_value: str
    new_value: str
    changed_by: str
    changed_at: str = ""


class SettingsLog:
    """Append-only record of settings changed while running.

    :param db: SQLite file path, PostgreSQL URL, or an open :class:`~hgraph_oms.db.Database`.
    """

    def __init__(self, db: str | Database):
        self._db = get_database(db)
        if self._db.needs_init("settings_changes"):
            self._db.create(_CREATE_TABLE_SQL.format(seq_column=self._db.seq_column))

    @contextmanager
    def recording(self, change: SettingChange) -> Iterator[None]:
        """Record a change that the block makes.

        The record is written first and kept only if the block succeeds.
        """
        with _one_at_a_time, self._db.transaction() as tx:
            tx.execute(
                "INSERT INTO settings_changes "
                "(change_id, setting, name, old_value, new_value, changed_by, changed_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    uuid.uuid4().hex,
                    change.setting,
                    change.name,
                    change.old_value,
                    change.new_value,
                    change.changed_by,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
            yield

    def latest(self, limit: int = 100) -> list[SettingChange]:
        """Return the latest changes, newest first."""
        rows = self._db.query(
            "SELECT setting, name, old_value, new_value, changed_by, changed_at FROM settings_changes "
            f"ORDER BY {self._db.row_order()} DESC LIMIT ?",
            (limit,),
        )
        return [SettingChange(**row) for row in rows]
