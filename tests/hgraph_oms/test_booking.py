"""Tests for booking trade tickets, and for the engine handing its fills to the booker."""

import json
from dataclasses import replace
from pathlib import Path

import pytest

from hgraph_oms.booking import BOOKED, FAILED, NOT_NEEDED, SENT, TradeBooker
from hgraph_oms.db import get_database
from hgraph_oms.engine import OrderEngine
from hgraph_oms.model import AcceptOrder, CancelFill, CorrectFill, CreditPosition, FillOrder, NewOrder, OrderDetails
from hgraph_oms.trades import AMEND, CANCEL, NEW
from tests.hgraph_oms.test_trades import DETAILS, TICKET


@pytest.fixture
def booker(oms_db, tmp_path) -> TradeBooker:
    return TradeBooker(oms_db, str(tmp_path / "booked"), internal_party="OURCO")


def _engine(db, booker=None) -> OrderEngine:
    return OrderEngine(db, trade_sink=booker.book if booker else None)


def _working_order(engine, order_id="ORD-1", details: OrderDetails = DETAILS) -> None:
    engine.set_credit(CreditPosition(counterparty=details.counterparty, limit_amount=1_000_000.0))
    assert engine.submit(NewOrder(order_id=order_id, user_id="trader1", details=details)).accepted
    assert engine.submit(AcceptOrder(order_id=order_id, user_id="desk")).accepted


def _fill(order_id="ORD-1", fill_id="F1", quantity=20_000.0, price=3.40) -> FillOrder:
    return FillOrder(order_id=order_id, user_id="desk", fill_id=fill_id, quantity=quantity, price=price)


# ---------- booker ----------


def test_booked_trade_is_written_and_recorded(booker, tmp_path):
    (outcome,) = booker.book([TICKET])

    booked_file = tmp_path / "booked" / "ORD-1-F1.json"
    assert (outcome.status, outcome.detail) == (BOOKED, str(booked_file))
    assert (
        json.loads(booked_file.read_text())["tradeEconomics"]["commoditySwap"]["fixedLeg"]["fixedPrice"]["price"]
        == 3.40
    )
    assert booker.get("ORD-1-F1") == outcome
    assert booker.bookings(order_id="ORD-1") == [outcome]
    assert booker.bookings(order_id="ORD-2") == []


def test_unbookable_trade_is_recorded_as_failed_with_the_reason(booker, tmp_path):
    (outcome,) = booker.book([replace(TICKET, instrument="Unobtainium")])

    assert outcome.status == FAILED
    assert "not in the product reference data" in outcome.detail
    assert not (tmp_path / "booked").exists()
    assert booker.bookings(status=FAILED) == [outcome]


def test_booking_is_idempotent_and_retries_failures(booker, tmp_path):
    bad = replace(TICKET, delivery_period="soon")
    assert booker.book([bad])[0].status == FAILED

    # The same trade, now bookable, is retried; once booked it is never booked again
    assert booker.book([TICKET])[0].status == BOOKED
    booked_file = Path(booker.get(TICKET.trade_id).detail)
    booked_file.write_text("sent downstream")
    assert booker.book([TICKET, bad]) == []
    assert booked_file.read_text() == "sent downstream"


# ---------- engine -> booker ----------


def test_each_fill_is_booked_before_the_caller_is_answered(oms_db, tmp_path, booker):
    engine = _engine(oms_db, booker)
    engine.start()
    try:
        _working_order(engine)
        assert booker.bookings() == []  # nothing is booked until something executes

        engine.submit(_fill(fill_id="F1", quantity=20_000.0, price=3.40))
        assert [(b.trade_id, b.status, b.quantity) for b in booker.bookings()] == [("ORD-1-F1", BOOKED, 20_000.0)]

        engine.submit(_fill(fill_id="F2", quantity=30_000.0, price=3.45))
        assert not engine.submit(_fill(fill_id="F3", quantity=1.0)).accepted  # order is filled: no trade
    finally:
        engine.stop()

    assert [(b.trade_id, b.price) for b in booker.bookings()] == [("ORD-1-F1", 3.40), ("ORD-1-F2", 3.45)]
    assert sorted(p.name for p in (tmp_path / "booked").iterdir()) == ["ORD-1-F1.json", "ORD-1-F2.json"]


def test_fills_missed_by_the_booker_are_booked_on_restart(oms_db, booker):
    # First run has no booker attached, as if the process died between logging and booking
    first = _engine(oms_db)
    first.start()
    _working_order(first)
    first.submit(_fill())
    first.stop()
    assert booker.bookings() == []

    second = _engine(oms_db, booker)
    second.start()
    second.stop()
    assert [(b.trade_id, b.status) for b in booker.bookings()] == [("ORD-1-F1", BOOKED)]

    # A further restart re-offers the fill; it is not booked twice
    updated_at = booker.get("ORD-1-F1").updated_at
    third = _engine(oms_db, booker)
    third.start()
    third.stop()
    assert booker.get("ORD-1-F1").updated_at == updated_at


def test_failing_trade_sink_does_not_stop_the_engine(oms_db):
    def broken_sink(tickets):
        raise RuntimeError("ETRM is down")

    engine = OrderEngine(oms_db, trade_sink=broken_sink)
    engine.start()
    try:
        _working_order(engine)
        assert engine.submit(_fill()).accepted
        assert engine.submit(_fill(fill_id="F2", quantity=10.0)).accepted
    finally:
        engine.stop()


# ---------- corrections and cancellations ----------

AMENDED = replace(TICKET, version=2, trade_type=AMEND, price=3.30, book="B2", changed_by="desk", change_reason="typo")
CANCELLED = replace(AMENDED, version=3, trade_type=CANCEL, change_reason="never traded")


def _message(booking) -> dict:
    return json.loads(Path(booking.detail).read_text())


def test_each_version_is_booked_to_its_own_file(booker):
    booked = booker.book([TICKET, AMENDED, CANCELLED])
    assert [Path(b.detail).name for b in booked] == ["ORD-1-F1.json", "ORD-1-F1~v2.json", "ORD-1-F1~v3.json"]

    new, amend, cancel = map(_message, booked)
    assert [m["messageHeader"]["messageType"] for m in (new, amend, cancel)] == [NEW, AMEND, CANCEL]
    headers = [m["tradeHeader"]["tradeHeader"] for m in (new, amend, cancel)]
    assert [h["partyTradeIdentifier"] for h in headers] == [{"tradeId": "ORD-1-F1", "version": v} for v in (1, 2, 3)]
    assert [h.get("changeReason") for h in headers] == [None, "typo", "never traded"]
    assert [h["book"]["internalBook"] for h in headers] == ["GAS-BOOK-1", "B2", "B2"]
    assert {h["tradeDate"] for h in headers} == {"2026-11-13"}
    assert amend["tradeEconomics"]["commoditySwap"]["fixedLeg"]["fixedPrice"]["price"] == 3.30

    assert booker.bookings() == [booker.get("ORD-1-F1")] == [booked[2]]
    assert booker.history("ORD-1-F1") == booked
    assert booker.book([TICKET, AMENDED, CANCELLED]) == []


def test_corrected_trade_keeps_its_place_in_the_list(booker):
    booker.book([TICKET, replace(TICKET, trade_id="ORD-1-F2", fill_id="F2"), AMENDED])
    assert [(b.trade_id, b.version) for b in booker.bookings()] == [("ORD-1-F1", 2), ("ORD-1-F2", 1)]


def test_correcting_a_trade_that_was_never_booked_books_it_as_new(booker):
    bad = replace(TICKET, unit="furlongs")
    assert booker.book([bad])[0].status == FAILED
    (corrected,) = booker.book([AMENDED])
    assert (corrected.status, corrected.version, corrected.trade_type) == (BOOKED, 2, NEW)
    # On a restart every ticket comes again; the first one is out of date, even if it could now be booked
    assert booker.book([TICKET, AMENDED]) == []
    assert booker.book([CANCELLED])[0].trade_type == CANCEL


def test_cancelling_a_trade_that_was_never_booked_sends_nothing(booker):
    booker.book([replace(TICKET, unit="furlongs")])
    (cancelled,) = booker.book([CANCELLED])
    assert (cancelled.status, cancelled.cancelled) == (NOT_NEEDED, True)
    assert booker.bookings(undelivered=True) == []
    assert booker.book([TICKET, CANCELLED]) == []


def test_trades_booked_before_versions_existed_are_kept(oms_db, tmp_path):
    db = get_database(oms_db)
    db.create(
        f"CREATE TABLE trade_bookings ({db.seq_column} trade_id TEXT PRIMARY KEY, order_id TEXT, fill_id TEXT, "
        "quantity DOUBLE PRECISION, price DOUBLE PRECISION, executed_at TEXT, status TEXT, detail TEXT, "
        "updated_at TEXT)",
        "CREATE TABLE trade_deliveries (trade_id TEXT PRIMARY KEY, status TEXT, attempts INTEGER, detail TEXT, "
        "updated_at TEXT)",
        "INSERT INTO trade_bookings (trade_id, order_id, fill_id, quantity, price, executed_at, status, detail, "
        "updated_at) VALUES ('ORD-1-F1', 'ORD-1', 'F1', 20000, 3.4, 'then', 'Booked', 'old.json', 'then')",
        "INSERT INTO trade_deliveries VALUES ('ORD-1-F1', 'Sent', 2, 'topic t', 'then')",
    )
    for _ in range(2):  # every start does this
        booker = TradeBooker(oms_db, str(tmp_path / "booked"), internal_party="OURCO")
        (kept,) = booker.history("ORD-1-F1")
    assert (kept.version, kept.detail, kept.delivery_status, kept.delivery_attempts) == (1, "old.json", SENT, 2)
    assert booker.book([TICKET]) == []
    kept = booker.get("ORD-1-F1")
    assert (kept.portfolio, kept.book) == ("GAS-TRADING", "GAS-BOOK-1")  # not kept before, so taken from the ticket
    assert booker.book([AMENDED])[0].trade_type == AMEND


@pytest.mark.parametrize("booked_live", [True, False])
def test_engine_books_corrections_and_cancellations(oms_db, booker, booked_live):
    engine = _engine(oms_db, booker if booked_live else None)
    engine.start()
    _working_order(engine)
    engine.submit(_fill())
    fill = {"order_id": "ORD-1", "user_id": "desk", "fill_id": "F1"}
    assert engine.submit(CorrectFill(**fill, quantity=15_000.0, reason="typo")).accepted
    assert engine.submit(CancelFill(**fill, reason="never traded")).accepted
    engine.stop()

    restarted = _engine(oms_db, booker)
    restarted.start()
    restarted.stop()
    history = booker.history("ORD-1-F1")
    assert [(b.version, b.trade_type, b.quantity, b.status) for b in history] == [
        (1, NEW, 20_000.0, BOOKED),
        (2, AMEND, 15_000.0, BOOKED),
        (3, CANCEL, 15_000.0, BOOKED),
    ]
    assert len({b.executed_at for b in history}) == 1
