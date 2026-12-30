"""Tests for backing a deployment up and restoring it, on either kind of database."""

import copy
import json
import os
import sqlite3
import tarfile
import threading

import pytest
from fastapi.testclient import TestClient

from hgraph_admin import backup
from hgraph_admin.backup import BackupError, create_backup, prune_backups, restore_backup, verify_backup
from hgraph_admin.customer_file import EXAMPLE
from hgraph_admin.customer_setup import LIMITS_FROM_FILE, Stores, plan_changes, read_customer
from hgraph_api.app import create_app
from hgraph_api.services.order_engine import FIRM_POSITION_DB
from hgraph_oms.db import close_databases, get_database
from hgraph_oms.firm_position import FirmLimitsStore, FirmPositionStore

_ORDER = {
    "instrument": "Henry Hub Natural Gas",
    "side": "Buy",
    "quantity": "10000",
    "unit": "MMBtu",
    "price": "3.5",
    "counterparty": "ACME",
    "delivery_period": "January 2027",
    "order_type": "Limit",
}
SALES = {"X-User-Id": "sam.sales@example.com"}
TRADER = {"X-User-Id": "terry.trader@example.com"}
AGENT = {"X-User-Id": "order-agent"}
ADMIN = {"X-User-Id": "ann.admin@example.com"}


@pytest.fixture
def place(deployment, tmp_path, monkeypatch, request):
    """Point the settings at one of two deployments, ``a`` or ``b``, on either database. Returns its directory."""

    def _place(name: str, kind: str = "sqlite") -> str:
        close_databases()
        directory = tmp_path / name
        directory.mkdir(exist_ok=True)
        monkeypatch.setenv("API_DB_DIR", str(directory))
        monkeypatch.setenv("ENTITLEMENTS_DB_PATH", str(directory / "hgraph_entitlements.db"))
        monkeypatch.delenv("DATABASE_URL", raising=False)
        if kind == "postgres":
            url, schemas = request.getfixturevalue("postgres_schemas")
            monkeypatch.setenv("DATABASE_URL", url)
            monkeypatch.setenv("DATABASE_SCHEMA", schemas["ab".index(name)])
        return str(directory)

    yield _place
    close_databases()


@pytest.fixture
def backups(tmp_path) -> str:
    directory = tmp_path / "backups"
    directory.mkdir()
    return str(directory)


def _set_up(db_dir: str, monkeypatch) -> None:
    monkeypatch.setenv(LIMITS_FROM_FILE, "true")
    stores = Stores(db_dir)
    for change in plan_changes(read_customer(copy.deepcopy(EXAMPLE), stores), stores, set_by="Rae"):
        change.apply()
    stores.set_role(ADMIN["X-User-Id"], "Super User")


def _ok(response):
    assert response.status_code in (200, 201), response.text
    return response.json()


def _enter(client, **changes) -> str:
    return _ok(client.post("/api/v1/orders", json={**_ORDER, **changes}, headers=SALES))["order_id"]


def _fill(client, order_id: str) -> None:
    _ok(client.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"}, headers=TRADER))
    fill = {"quantity": "10000", "price": "3.45"}
    _ok(client.post(f"/api/v1/orders/{order_id}/fills", json=fill, headers=TRADER))


def _trade(client) -> None:
    """Leave some of everything behind: open, refused, filled, corrected, and drafted by an agent."""
    _enter(client)
    client.post("/api/v1/orders", json={**_ORDER, "quantity": "90000000"}, headers=SALES)
    _fill(client, _enter(client, portfolio="GAS", book="GAS-1"))
    corrected = _enter(client)
    _fill(client, corrected)
    (trade,) = _ok(client.get(f"/api/v1/orders/{corrected}/trades", headers=TRADER))
    correction = {"price": "3.4", "reason": "Naïve typo"}
    _ok(client.post(f"/api/v1/trades/{trade['trade_id']}/correct", json=correction, headers=TRADER))
    _ok(client.post("/api/v1/proposals", json={**_ORDER, "source_text": "buy 10k HH"}, headers=AGENT))
    terms = {name: value for name, value in _ORDER.items() if name not in ("price", "order_type")}
    asked = _ok(client.post("/api/v1/price-requests", json=terms, headers=SALES))
    quote = {"price": "3.45", "valid_minutes": 5}
    _ok(client.post(f"/api/v1/price-requests/{asked['request_id']}/quote", json=quote, headers=TRADER))
    for value in (4.1, 4.2):
        _ok(client.post("/api/v1/settings/prices", json={"name": "WTI", "value": value}, headers=ADMIN))


def _seen(client) -> dict:
    """Everything the API shows, without where trade files are."""
    paths = (
        "orders",
        "trades",
        "proposals",
        "price-requests",
        "parties/entities",
        "parties/relationships",
        "portfolios",
        "books",
        "credit/limits",
        "me",
        "settings",
    )
    seen = {path: _ok(client.get(f"/api/v1/{path}", headers=TRADER)) for path in paths}
    for trade in seen["trades"]:
        trade.pop("detail")
    seen["changes"] = _ok(client.get("/api/v1/settings/changes", headers=ADMIN))
    return seen


@pytest.mark.parametrize(
    "source,target",
    [("sqlite", "sqlite"), ("sqlite", "postgres"), ("postgres", "sqlite"), ("postgres", "postgres")],
)
def test_a_restored_deployment_is_the_same_and_carries_on(place, backups, monkeypatch, source, target):
    db_dir = place("a", source)
    _set_up(db_dir, monkeypatch)
    with TestClient(create_app()) as client:
        _trade(client)
        before = _seen(client)
        made = create_backup(db_dir, backups)  # with the API running
    assert (made.orders, made.rows["trade_versions"], made.files) == (4, 3, 3)
    assert before["proposals"] and before["price-requests"] and before["orders"] and len(before["trades"]) == 2

    db_dir = place("b", target)
    restored = restore_backup(made.path, db_dir)
    assert restored.rows == made.rows
    with TestClient(create_app()) as client:
        assert _seen(client) == before
        for trade in _ok(client.get("/api/v1/trades", headers=TRADER)):
            assert trade["detail"].startswith(os.path.join(db_dir, "booked_trades"))
            assert os.path.isfile(trade["detail"])
        _fill(client, _enter(client))
        assert len(_ok(client.get("/api/v1/trades", headers=TRADER))) == 3
    assert create_backup_as(db_dir, backups, 2).orders == 5


def test_every_table_the_platform_creates_is_in_a_backup(place, backups, monkeypatch):
    """Fails when a store is added without adding it to the backup."""
    db_dir = place("a")
    _set_up(db_dir, monkeypatch)
    with TestClient(create_app()) as client:
        _trade(client)
        _seen(client)
    for store in (FirmPositionStore, FirmLimitsStore):  # made only where the firm sends these
        store(os.path.join(db_dir, FIRM_POSITION_DB))
    close_databases()
    created = {
        table
        for name in os.listdir(db_dir)
        if name.endswith(".db")
        for table in get_database(os.path.join(db_dir, name)).tables()
    }
    assert created == set(backup.TABLES)
    assert create_backup(db_dir, backups).left_out == ()


def test_trades_not_yet_sent_are_sent_after_a_restore(place, backups, monkeypatch):
    def broker_is_down(_topic, _key, _message) -> None:
        raise ConnectionError("no broker")

    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "trades")
    db_dir = place("a")
    _set_up(db_dir, monkeypatch)
    app = create_app()
    app.state.trade_sender = broker_is_down
    with TestClient(app) as client:
        _fill(client, _enter(client))
        path = create_backup(db_dir, backups).path

    restore_backup(path, place("b"))
    os.rename(db_dir, db_dir + "-lost")  # the files must come from the restored deployment
    sent, arrived = [], threading.Event()

    def broker(_topic, _key, message) -> None:
        sent.append(message)
        arrived.set()

    app = create_app()
    app.state.trade_sender = broker
    with TestClient(app):
        assert arrived.wait(5)
    assert len(sent) == 1


@pytest.mark.parametrize("kind", ["sqlite", "postgres"])
def test_a_backup_taken_while_trading_is_consistent(place, backups, monkeypatch, kind):
    db_dir = place("a", kind)
    _set_up(db_dir, monkeypatch)
    with TestClient(create_app()) as client:
        stop, failures = threading.Event(), []

        def trading() -> None:
            try:
                while not stop.is_set():
                    _fill(client, _enter(client, quantity="10000", price="3.5"))
            except BaseException as exc:
                failures.append(exc)

        thread = threading.Thread(target=trading)
        thread.start()
        try:
            made = [create_backup_as(db_dir, backups, number) for number in range(5)]
        finally:
            stop.set()
            thread.join()
    assert not failures
    assert made[-1].orders > made[0].orders

    db_dir = place("b")
    restore_backup(made[-1].path, db_dir)
    with TestClient(create_app()) as client:
        orders = _ok(client.get("/api/v1/orders?limit=5000", headers=TRADER))
        trades = _ok(client.get("/api/v1/trades?limit=5000", headers=TRADER))
        filled = {order["order_id"] for order in orders if order["status"] == "Filled"}
        assert {trade["order_id"] for trade in trades} == filled
        assert all(trade["status"] == "Booked" and os.path.isfile(trade["detail"]) for trade in trades)


def create_backup_as(db_dir: str, backups: str, number: int):
    """Back up into a directory of its own, as names are only unique to the second."""
    directory = os.path.join(backups, str(number))
    os.mkdir(directory)
    return create_backup(db_dir, directory)


# ---------------------------------------------------------------------------
# What is refused
# ---------------------------------------------------------------------------


@pytest.fixture
def made(place, backups, monkeypatch):
    db_dir = place("a")
    _set_up(db_dir, monkeypatch)
    with TestClient(create_app()) as client:
        _fill(client, _enter(client))
    close_databases()
    return create_backup(db_dir, backups)


def _rewrite(path: str, change) -> None:
    """Rebuild an archive from its files after ``change`` has been made to them."""
    work = path + "-work"
    with tarfile.open(path) as archive:
        archive.extractall(work, filter="data")
    change(work)
    with tarfile.open(path, "w:gz") as archive:
        for name in os.listdir(work):
            archive.add(os.path.join(work, name), arcname=name)


def _append(name: str, text: str):
    def change(work: str) -> None:
        os.makedirs(os.path.dirname(os.path.join(work, name)), exist_ok=True)
        with open(os.path.join(work, name), "a", encoding="utf-8") as file:
            file.write(text)

    return change


def _edit_manifest(**changes):
    def change(work: str) -> None:
        path = os.path.join(work, "manifest.json")
        with open(path, encoding="utf-8") as file:
            manifest = json.load(file)
        with open(path, "w", encoding="utf-8") as file:
            json.dump({**manifest, **changes}, file)

    return change


@pytest.mark.parametrize(
    "change,problem",
    [
        (_append("tables/order_events.jsonl", "{}\n"), "order_events.jsonl has changed"),
        (_append("tables/other.jsonl", "{}\n"), "does not hold the files it says"),
        (lambda work: os.remove(os.path.join(work, "tables/order_events.jsonl")), "does not hold the files it says"),
        (lambda work: os.remove(os.path.join(work, "manifest.json")), "not a readable backup"),
        (_edit_manifest(format=2), "format 2"),
        (_edit_manifest(rows={"new_table": 1}), "newer version"),
        (_edit_manifest(rows={"order_events": 99}), "should have 99 rows"),
    ],
)
def test_a_damaged_backup_is_refused(made, place, change, problem):
    _rewrite(made.path, change)
    with pytest.raises(BackupError, match=problem):
        verify_backup(made.path)
    db_dir = place("b")
    with pytest.raises(BackupError, match=problem):
        restore_backup(made.path, db_dir)
    assert os.listdir(db_dir) == []


def test_a_cut_off_backup_is_refused(made):
    with open(made.path, "rb+") as file:
        file.truncate(os.path.getsize(made.path) // 2)
    with pytest.raises(BackupError, match="not a readable backup"):
        verify_backup(made.path)


def test_a_backup_is_never_restored_over_data(made, place):
    with pytest.raises(BackupError, match="only writes to an empty deployment"):
        restore_backup(made.path, place("a"))


def test_a_backup_is_never_restored_over_data_on_postgres(made, place, monkeypatch):
    db_dir = place("b", "postgres")
    restore_backup(made.path, db_dir)
    with pytest.raises(BackupError, match="already has data in user_entitlements"):
        restore_backup(made.path, db_dir)


def test_a_restore_is_refused_while_the_api_runs(made, place):
    db_dir = place("b", "postgres")
    with TestClient(create_app()):
        close = get_database(os.environ["DATABASE_URL"])
        close.close()
        with pytest.raises(BackupError, match="stop it first"):
            restore_backup(made.path, db_dir)


def test_another_customers_backup_is_refused(made, place, monkeypatch):
    db_dir = place("b")
    monkeypatch.setenv("TENANT_ID", "globex")
    with pytest.raises(BackupError, match="TENANT_ID is 'globex'"):
        restore_backup(made.path, db_dir)


@pytest.mark.parametrize("kind", ["sqlite", "postgres"])
def test_a_restore_that_fails_leaves_nothing(made, place, monkeypatch, kind):
    db_dir = place("b", kind)
    real = backup._insert

    def fails_at_the_end(tx, table, rows) -> None:
        if table == "order_events":
            raise OSError("disk full")
        real(tx, table, rows)

    monkeypatch.setattr(backup, "_insert", fails_at_the_end)
    with pytest.raises(OSError):
        restore_backup(made.path, db_dir)
    assert not [name for _f, _d, names in os.walk(db_dir) for name in names]
    monkeypatch.setattr(backup, "_insert", real)
    assert restore_backup(made.path, db_dir).orders == 1  # so it can be tried again


def test_nothing_to_back_up(place, backups):
    db_dir = place("a")
    with pytest.raises(BackupError, match="nothing to back up"):
        create_backup(db_dir, backups)
    assert os.listdir(backups) == [] and os.listdir(db_dir) == []


def test_other_tables_are_named_as_left_out(made, place, backups, tmp_path):
    db_dir = place("a")
    with sqlite3.connect(os.path.join(db_dir, "order_events.db")) as connection:
        connection.execute("CREATE TABLE notes (text TEXT)")
    os.mkdir(os.path.join(backups, "2"))
    assert create_backup(db_dir, os.path.join(backups, "2")).left_out == ("notes",)


def test_a_backup_can_only_be_read_by_its_owner(made):
    assert os.stat(made.path).st_mode & 0o077 == 0


def test_only_this_deployments_old_backups_are_deleted(backups, deployment):
    ours = [f"oms-2027010{day}T000000Z.tar.gz" for day in (1, 2, 3)]
    others = ["oms-acme-20270101T000000Z.tar.gz", "notes.txt"]
    for name in ours + others:
        open(os.path.join(backups, name), "w").close()
    assert prune_backups(backups, 2) == ours[:1]
    assert sorted(os.listdir(backups)) == sorted(ours[1:] + others)
    with pytest.raises(BackupError):
        prune_backups(backups, 0)
