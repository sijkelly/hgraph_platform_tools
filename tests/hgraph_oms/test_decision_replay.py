"""Tests for recording what the engine knew, and for deciding recorded messages again."""

import argparse
import random
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone

import pytest

from hgraph_admin.commands import add_admin_parsers
from hgraph_oms import engine as engine_module
from hgraph_oms.db import get_database
from hgraph_oms.decision_replay import replay_decisions
from hgraph_oms.engine import OrderEngine
from hgraph_oms.engine_inputs import EngineStarted, InputRecorder, read_inputs
from hgraph_oms.event_log import read_events
from hgraph_oms.exposure import CreditRules
from hgraph_oms.model import (
    AcceptOrder,
    AmendOrder,
    ApproveCredit,
    CancelFill,
    CancelOrder,
    CreditPosition,
    CreditRemoved,
    FillOrder,
    ContractLimits,
    FirmLimits,
    FirmPosition,
    HeldElsewhere,
    MarketRates,
    NewOrder,
    OrderDetails,
    PermissionUpdate,
    RequestCreditExtension,
)
from hgraph_oms.products import DEFAULT_PRODUCTS
from tests.hgraph_oms.test_futures import FUTURE

_ROOM = CreditPosition(counterparty="ACME", limit_amount=5_000.0)
_ALL = frozenset({"place_order", "execute_trade", "accept_order", "amend_order", "cancel_order", "correct_trade"})
_RULES = CreditRules(
    override_approvals=("compliance",),
    limit_extensions=True,
    reference_prices=(("Henry Hub", 9.0),),
    fx_rates=(("EUR/USD", 1.1),),
    products=(*DEFAULT_PRODUCTS, replace(FUTURE, last_trading_days=(("2027-02", "2027-01-27"),))),
)


def _new(order_id, quantity=100.0, price: float | None = 10.0, counterparty="ACME") -> NewOrder:
    details = OrderDetails(
        instrument="Henry Hub Natural Gas",
        side="Buy",
        quantity=quantity,
        unit="MMBtu",
        price=price,
        counterparty=counterparty,
    )
    return NewOrder(order_id=order_id, user_id="trader1", details=details)


def _run(db, *steps, **settings) -> list:
    """Start an engine, give it messages and other inputs in turn, and stop it. Returns the responses."""
    engine = OrderEngine(db, **settings)
    engine.start()
    responses = []
    try:
        for step in steps:
            if isinstance(step, CreditPosition):
                engine.set_credit(step)
            elif isinstance(step, CreditRemoved):
                engine.clear_credit(step.counterparty)
            elif isinstance(step, MarketRates):
                engine.set_market_rates(step)
            elif isinstance(step, PermissionUpdate):
                engine.set_permissions(step.user_id, step.actions)
            else:
                responses.append(engine.submit(step))
    finally:
        engine.stop()
    return responses


def _random_steps(rng: random.Random, prefix: str, count: int) -> list:
    steps: list = []
    entered: list[str] = []
    for number in range(count):
        kind = rng.randrange(12)
        counterparty = rng.choice(["ACME", "NONE"])
        quantity = float(rng.randrange(1, 60))
        if kind < 3 or not entered:
            entered.append(f"{prefix}{number}")
            steps.append(_new(entered[-1], quantity, rng.choice([10.0, 10.0, None]), counterparty))
            continue
        order_id = rng.choice(entered[-4:])
        steps.append(
            [
                AcceptOrder(order_id=order_id, user_id="desk"),
                AcceptOrder(order_id=order_id, user_id="desk"),
                FillOrder(
                    order_id=order_id, user_id="desk", fill_id=f"F{number % 2}", quantity=quantity / 10, price=10.0
                ),
                AmendOrder(order_id=order_id, user_id="trader1", quantity=quantity),
                rng.choice(
                    [
                        CancelOrder(order_id=order_id, user_id="trader1"),
                        CancelFill(order_id=order_id, user_id="desk", fill_id="F0", reason="Wrong order"),
                        RequestCreditExtension(order_id=order_id, user_id="trader1", reason="Needed"),
                        ApproveCredit(order_id=order_id, user_id="officer", approval="compliance", reason="Fine"),
                    ]
                ),
                CreditPosition(counterparty="ACME", limit_amount=float(rng.randrange(500, 12_000))),
                CreditPosition(counterparty="NONE", limit_amount=None),
                CreditRemoved(counterparty=counterparty),
                MarketRates(reference_prices=(("Henry Hub", float(rng.randrange(5, 15))),)),
            ][kind - 3]
        )
    return steps


@pytest.mark.parametrize("seed", range(3))
def test_the_same_version_decides_every_message_the_same(oms_db, seed):
    rng = random.Random(seed)
    responses = []
    for run, extensions in (("A", True), ("B", False), ("C", True)):  # restarts, with other settings
        start = [
            CreditPosition(counterparty="NONE", limit_amount=None),
            replace(_ROOM, limit_amount=1_000_000.0),
            _new(f"{run}-filled"),
            AcceptOrder(order_id=f"{run}-filled", user_id="desk"),
            FillOrder(order_id=f"{run}-filled", user_id="desk", fill_id="F1", quantity=40.0, price=10.0),
        ]
        rules = replace(_RULES, limit_extensions=extensions)
        responses += _run(oms_db, *start, *_random_steps(rng, run, 200), credit_rules=rules, allow_self_fill=True)

    report = replay_decisions(oms_db)
    assert report.differences == ()
    assert report.checked == len(responses) and report.not_recorded == 0
    # The messages must reach the cases that matter for the comparison to mean anything
    assert {type(r.message) for r in responses if r.accepted} >= {NewOrder, AcceptOrder, FillOrder, AmendOrder}
    reasons = " ".join(r.reason for r in responses)
    assert "Unknown counterparty" in reasons
    assert "breach credit limit" in reasons or "Credit limit exceeded" in reasons


def test_permissions_are_replayed(oms_db):
    responses = _run(
        oms_db,
        _ROOM,
        _new("O1"),
        PermissionUpdate(user_id="trader1", actions=_ALL),
        _new("O2"),
        PermissionUpdate(user_id="trader1", actions=frozenset()),
        _new("O3"),
        enforce_entitlements=True,
    )
    assert [r.accepted for r in responses] == [False, True, False]
    assert replay_decisions(oms_db).differences == ()


def test_a_decision_that_would_change_is_reported(oms_db, monkeypatch):
    _run(oms_db, _ROOM, _new("O1"), _new("O2"), _new("O3"))
    monkeypatch.setattr("hgraph_oms.order_book.check_credit", lambda *args, **kwargs: "Computer says no")

    report = replay_decisions(oms_db)
    assert [d.recorded.message.order_id for d in report.differences] == ["O1", "O2", "O3"]
    assert "NewOrder O1: was accepted; now refused (Computer says no)" in str(report.differences[0])


def test_messages_from_before_recording_began_are_left_out(oms_db):
    _run(oms_db, _ROOM, _new("O1"), AcceptOrder(order_id="O1"))
    database = get_database(oms_db)
    with database.transaction() as tx:
        tx.execute("DELETE FROM engine_inputs")
    _run(oms_db, _ROOM, FillOrder(order_id="O1", user_id="desk", fill_id="F1", quantity=5.0, price=10.0))

    report = replay_decisions(oms_db)
    assert (report.checked, report.not_recorded, report.differences) == (1, 2, ())


def test_an_order_goes_through_even_if_its_inputs_cannot_be_recorded(oms_db, monkeypatch, caplog):
    def broken(self, values, at):
        if not isinstance(values[0], EngineStarted):
            raise OSError("disk full")

    monkeypatch.setattr(engine_module.InputRecorder, "record", broken)
    assert _run(oms_db, _ROOM, _new("O1"))[0].accepted
    assert "could not be recorded" in caplog.text


def test_inputs_are_read_back_as_they_were_and_recorded_only_when_they_change(oms_db):
    started = EngineStarted(
        events=0, hgraph_version="0.9.44", enforce_entitlements=True, allow_self_fill=False, credit_rules=_RULES
    )
    at = datetime(2027, 1, 4, 9, tzinfo=timezone.utc)
    credit = CreditPosition(
        counterparty="ACME",
        limit_amount=1.5,
        effective_date=date(2027, 1, 1),
        expiry_date=date(2027, 12, 31),
        utilized_as_of=at,
    )
    others = [
        CreditRemoved(counterparty="BETA"),
        PermissionUpdate(user_id="trader1", actions=_ALL),
        MarketRates(reference_prices=(("Henry Hub", 4.0),), fx_rates=(("EUR/USD", 1.2),)),
        FirmLimits(
            as_of=datetime(2027, 1, 4, tzinfo=timezone.utc),
            contracts=(
                ContractLimits(
                    instrument="NG",
                    position_limits=(("all_months", 5.0),),
                    spot_month_from=(("2027-02", "2027-01-22"),),
                ),
            ),
        ),
        FirmPosition(
            as_of=datetime(2027, 1, 4, tzinfo=timezone.utc),
            elsewhere=(HeldElsewhere(instrument="NG", month="2027-02", lots=-5.0, option_type="Put", strike=4.0),),
        ),
    ]
    recorder = InputRecorder(oms_db, started)
    recorder.record([credit, *others], at)
    recorder.record([credit, *others], at + timedelta(minutes=1))
    recorder.record([CreditRemoved(counterparty="ACME")], at + timedelta(minutes=2))
    recorder.record([credit], at + timedelta(minutes=3))

    found = read_inputs(oms_db)
    assert [r.value for r in found] == [started, credit, *others, CreditRemoved(counterparty="ACME"), credit]
    assert found[1].recorded_at == at and found[-1].recorded_at == at + timedelta(minutes=3)


def _command(db_dir, *options) -> int:
    parser = argparse.ArgumentParser()
    add_admin_parsers(parser.add_subparsers())
    args = parser.parse_args(["replay", "--db-dir", str(db_dir), *options], argparse.Namespace(verbose=False))
    return args.func(args)


def test_command(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert _command(tmp_path) == 1
    assert "no order log" in capsys.readouterr().err and list(tmp_path.iterdir()) == []

    db = str(tmp_path / "order_events.db")
    _run(db, _ROOM, _new("O1"))
    before = read_events(db), read_inputs(db)
    assert _command(tmp_path) == 0
    assert "Every decision is the same" in capsys.readouterr().out
    monkeypatch.setattr("hgraph_oms.order_book.check_credit", lambda *args, **kwargs: "No")
    assert _command(tmp_path) == 1
    captured = capsys.readouterr()
    assert "O1: was accepted; now refused (No)" in captured.out and "1 would be decided differently" in captured.err
    assert (read_events(db), read_inputs(db)) == before


def test_timings_show_what_each_part_of_the_engine_did(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    for order_id in ("O1", "O2"):  # each engine run is replayed separately, and counted together
        _run(str(tmp_path / "order_events.db"), _ROOM, _new(order_id))
    assert _command(tmp_path, "--timings") == 0
    runs = {line.split()[0]: line.split()[1] for line in capsys.readouterr().out.splitlines() if "." in line}
    assert runs["order_book"] == "2"
