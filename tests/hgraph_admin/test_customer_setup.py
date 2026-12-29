"""Tests for setting up a customer from a file, through the command line and then the API."""

import copy
import json
import sys

import pytest
from fastapi.testclient import TestClient

import cli
from hgraph_admin.customer_file import EXAMPLE
from hgraph_admin.customer_setup import LIMITS_FROM_FILE
from hgraph_api.app import create_app
from hgraph_oms.db import close_databases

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


@pytest.fixture(params=["sqlite", "postgres"])
def target(request, deployment, monkeypatch):
    """The deployment on each kind of database."""
    if request.param == "postgres":
        url, schemas = request.getfixturevalue("postgres_schemas")
        monkeypatch.setenv("DATABASE_URL", url)
        monkeypatch.setenv("DATABASE_SCHEMA", schemas[0])
    yield deployment
    close_databases()


@pytest.fixture
def run(monkeypatch, capsys):
    """Run ``hgraph-tools`` and return its exit code and what it printed."""

    def _run(*args: str) -> tuple[int, str]:
        monkeypatch.setattr(sys, "argv", ["hgraph-tools", *args])
        with pytest.raises(SystemExit) as stopped:
            cli.main()
        captured = capsys.readouterr()
        return int(stopped.value.code or 0), captured.out + captured.err

    return _run


@pytest.fixture
def write(tmp_path):
    def _write(**changes) -> str:
        path = tmp_path / "customer.json"
        path.write_text(json.dumps({**copy.deepcopy(EXAMPLE), **changes}))
        return str(path)

    return _write


def test_a_new_deployment_trades_after_one_command(target, run, write, monkeypatch):
    assert run("customer", "status")[0] == 1
    monkeypatch.setenv(LIMITS_FROM_FILE, "true")
    code, output = run("customer", "setup", "--file", write())
    assert code == 0, output
    assert "Ready to trade." in output

    with TestClient(create_app()) as client:
        order_id = client.post("/api/v1/orders", json=_ORDER, headers=SALES).json()["order_id"]
        assert client.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"}, headers=TRADER).status_code == 200
        fill = {"quantity": "10000", "price": "3.5"}
        assert client.post(f"/api/v1/orders/{order_id}/fills", json=fill, headers=TRADER).status_code == 200
        trades = client.get(f"/api/v1/orders/{order_id}/trades", headers=TRADER).json()
        assert [trade["status"] for trade in trades] == ["Booked"]


def test_applying_a_file_again_changes_nothing(target, run, write, monkeypatch):
    monkeypatch.setenv(LIMITS_FROM_FILE, "true")
    path = write()
    run("customer", "setup", "--file", path)
    assert "Nothing to change" in run("customer", "setup", "--file", path)[1]


def test_check_changes_nothing(deployment, run, write):
    path = write(credit_limits=[])
    code, output = run("customer", "setup", "--file", path, "--check")
    assert code == 0
    assert "Give terry.trader@example.com the role Trader" in output
    assert run("entitlements", "list")[1].strip() == ""


def test_a_changed_role_says_what_it_replaces(deployment, run, write):
    run("customer", "setup", "--file", write(credit_limits=[]))
    path = write(credit_limits=[], users=[{"user_id": "sam.sales@example.com", "role": "Read_only"}])
    assert "the role Read_only, instead of Sales" in run("customer", "setup", "--file", path)[1]


def test_limits_need_the_setting(deployment, run, write):
    code, output = run("customer", "setup", "--file", write())
    assert code == 1
    assert "limits come from the credit system" in output
    assert run("entitlements", "list")[1].strip() == ""  # nothing else was stored either


@pytest.mark.parametrize("setting,in_file", [("acme", ""), ("", "acme"), ("acme", "globex")])
def test_a_file_for_another_customer_is_refused(deployment, run, write, monkeypatch, setting, in_file):
    monkeypatch.setenv("TENANT_ID", setting)
    code, output = run("customer", "setup", "--file", write(tenant_id=in_file, credit_limits=[]))
    assert code == 1
    assert "but this deployment serves" in output


def test_a_directory_that_does_not_exist_is_refused(deployment, run):
    code, output = run("customer", "status", "--db-dir", f"{deployment}/nowhere")
    assert code == 1
    assert "does not exist" in output


def test_status_reports_settings_the_api_would_not_start_with(deployment, run, monkeypatch):
    monkeypatch.setenv("AUTH_MODE", "oidc")
    code, output = run("customer", "status")
    assert code == 1
    assert "the API will not start" in output


def test_a_price_applies_to_the_next_order(target, run, write, monkeypatch):
    monkeypatch.setenv(LIMITS_FROM_FILE, "true")
    run("customer", "setup", "--file", write(reference_prices={}))
    market = {**_ORDER, "order_type": "Market", "price": ""}
    with TestClient(create_app()) as client:

        def submit() -> tuple[int, str]:
            response = client.post("/api/v1/orders", json=market, headers=SALES)
            return response.status_code, response.text

        assert "no reference price" in submit()[1]
        assert run("prices", "set", "HH", "4", "--by", "Rae")[0] == 0
        assert submit()[0] == 201
        run("prices", "set", "HH", "1000000")
        assert "limit" in submit()[1]
        assert run("prices", "remove", "HH")[0] == 0
        assert "no reference price" in submit()[1]


def test_prices_list_shows_stored_values_ahead_of_settings(deployment, run, monkeypatch):
    monkeypatch.setenv("CREDIT_REFERENCE_PRICES", "Henry Hub=3;WTI=70")
    monkeypatch.setenv("CREDIT_FX_RATES", "EUR/USD=1.05")
    run("prices", "set", "Henry Hub", "4", "--by", "Rae")
    run("prices", "set", "usd/eur", "0.9")
    output = run("prices", "list")[1]
    assert "Henry Hub Natural Gas\t4\tset by Rae" in output
    assert "WTI Crude Oil\t70\tfrom the settings" in output
    assert "USD/EUR\t0.9" in output
    assert "EUR/USD" not in output


@pytest.mark.parametrize("name,value", [("HH", "0"), ("HH", "nan"), ("Coal", "4")])
def test_prices_that_make_no_sense_are_refused(deployment, run, name, value):
    assert run("prices", "set", name, value)[0] == 1


def test_a_removed_user_is_refused(deployment, run, write):
    run("customer", "setup", "--file", write(credit_limits=[]))
    with TestClient(create_app()) as client:
        assert client.get("/api/v1/orders", headers=SALES).status_code == 200
        assert run("entitlements", "remove", "sam.sales@example.com")[0] == 0
        assert client.get("/api/v1/orders", headers=SALES).status_code == 403
    assert run("entitlements", "remove", "sam.sales@example.com")[0] == 1
