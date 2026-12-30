"""Tests for counting what the whole firm holds against exchange position limits."""

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from hgraph_oms.booking import TradeBooker
from hgraph_oms.engine import OrderEngine
from hgraph_oms.firm_position import (
    FirmLimitsStore,
    FirmPositionStore,
    PositionReport,
    ReportedContract,
    contracts_by_name,
    firm_limits,
    held_elsewhere,
    parse_position_report,
)
from hgraph_oms.model import ContractLimits, FirmLimits, FirmPosition, HeldElsewhere
from hgraph_oms.order_book import process_messages
from hgraph_oms.position_limits import ListedPositions, with_firm_limits
from hgraph_oms.products import limited_with
from hgraph_oms.trade_replies import TradeReply
from hgraph_oms.trades import AMEND, CANCEL
from tests.hgraph_oms.test_options import LISTED
from tests.hgraph_oms.test_position_limits import CREDIT, JANUARY, MINI, NG, RULES, _filled, _new
from tests.hgraph_oms.test_trades import TICKET

NEEDED = replace(RULES, needs_firm_position=True)
FEBRUARY = "2027-02"


def _elsewhere(lots, month=FEBRUARY, instrument=NG.name, **terms):
    return HeldElsewhere(instrument=instrument, month=month, lots=float(lots), **terms)


def _last_reason(*messages, held=None):
    positions = ListedPositions(NEEDED.products, needs_firm=True)
    if held is not None:
        positions.set_firm(FirmPosition(as_of=JANUARY, elsewhere=tuple(held)))
    _, responses = process_messages({}, messages, CREDIT, {}, at=JANUARY, rules=NEEDED, positions=positions)
    return responses[-1].reason


def test_nothing_is_checked_against_a_position_that_has_not_arrived():
    assert _last_reason(_new("A", "Buy", 1)).startswith("The firm's position has not arrived from the ETRM yet")
    assert _last_reason(_new("A", "Buy", 1), held=[]) == ""


@pytest.mark.parametrize(
    "held,side,fits",
    [
        ([_elsewhere(40)], "Buy", 20),
        ([_elsewhere(-10)], "Buy", 70),
        ([_elsewhere(-10)], "Sell", 50),
        ([_elsewhere(20, instrument=MINI.name)], "Buy", 55),  # a mini is a quarter of the size
        ([_elsewhere(70, "2027-06")], "Buy", 30),  # the limit on all months together
        ([_elsewhere(10, instrument=LISTED.name, option_type="Put", strike=4.0)], "Sell", 50),
        ([_elsewhere(10, instrument=LISTED.name, option_type="Put", strike=4.0)], "Buy", 60),  # never an offset
        ([_elsewhere(10, instrument="No longer traded")], "Buy", 60),
    ],
)
def test_what_the_firm_holds_elsewhere_counts(held, side, fits):
    assert _last_reason(_new("A", side, fits), held=held) == ""
    assert "would be passed" in _last_reason(_new("A", side, fits + 1), held=held)


def test_it_adds_to_what_was_traded_here_and_a_new_report_replaces_the_last():
    assert _last_reason(*_filled("A", "Buy", 20), _new("B", "Buy", 30), held=[_elsewhere(10)]) == ""
    assert "61 lots long" in _last_reason(*_filled("A", "Buy", 20), _new("B", "Buy", 31), held=[_elsewhere(10)])
    positions = ListedPositions(NEEDED.products, needs_firm=True)
    for lots, reason in ((60, True), (0, False)):
        positions.set_firm(FirmPosition(as_of=JANUARY, elsewhere=(_elsewhere(lots),)))
        _, (answer,) = process_messages(
            {}, (_new("A", "Buy", 1),), CREDIT, {}, at=JANUARY, rules=NEEDED, positions=positions
        )
        assert bool(answer.reason) is reason


def _report(*contracts):
    return PositionReport(as_of=JANUARY, contracts=contracts)


def _row(name, lots, **terms):
    return ReportedContract(instrument=name, month=FEBRUARY, lots=float(lots), **terms)


def test_our_own_trades_are_taken_out_of_the_firms_position():
    names = {"NYMEX NG": "NG FUT", "NYMEX LN/option": "NG FUT"}  # an option may share its future's name
    contracts = contracts_by_name([NG, MINI, LISTED], names)
    call = {"option_type": "Call", "strike": 4.0}
    report = _report(_row("NG FUT", 30), _row("NG FUT", 12), _row("NG FUT", -5, **call), _row("COCOA", 9))
    ours = [
        (_new("A", "Buy", 50).details, 25.0),  # part filled
        (_new("B", "Sell", 5).details, 5.0),
        (_new("C", "Sell", 5, instrument=LISTED.name, **call).details, 5.0),
        (_new("D", "Buy", 3, "March 2027").details, 3.0),  # booked, but the report leaves it out
        (_new("E", "Buy", 3, instrument=MINI.name).details, 3.0),  # the ETRM has no name for this one
    ]
    position, unknown = held_elsewhere(report, contracts, ours)
    assert set(position.elsewhere) == {_elsewhere(22), _elsewhere(-3, "2027-03")}
    assert (position.as_of, unknown) == (JANUARY, ("COCOA",))


def test_contracts_are_known_by_exchange_and_code_without_a_mapping():
    assert set(contracts_by_name(RULES.products, None)) == {
        ("NYMEX NG", False),
        ("NYMEX QG", False),
        ("NYMEX LN/option", True),
    }
    with pytest.raises(ValueError, match="both called 'GAS'"):
        contracts_by_name([NG, MINI], {"NYMEX NG": "GAS", "NYMEX QG": "GAS"})


GOOD = {"instrument": "NYMEX NG", "contractMonth": FEBRUARY, "lots": 40}


def _message(*positions, **changes):
    return json.dumps({"asOf": "2027-01-04T12:00:00Z", "positions": list(positions), **changes}).encode()


def test_a_report_is_read():
    option = {**GOOD, "optionType": "Put", "strike": 4, "lots": -2.5}
    assert parse_position_report(_message(GOOD, option), now=JANUARY) == _report(
        _row("NYMEX NG", 40), _row("NYMEX NG", -2.5, option_type="Put", strike=4.0)
    )
    assert parse_position_report(_message(), now=JANUARY).contracts == ()


@pytest.mark.parametrize(
    "raw,problem",
    [
        (None, "not JSON"),
        (b"[]", "no list of positions"),
        (b'{"asOf": "2027-01-04T12:00:00Z"}', "no list of positions"),
        (_message(asOf="yesterday"), "no usable asOf"),
        (_message(asOf="2027-01-04T12:00:00"), "time zone"),
        (_message(asOf="2027-01-04T12:02:00Z"), "in the future"),
        (_message(GOOD, "x"), "Position 2: it is not an object"),
        (_message({**GOOD, "instrument": ""}), "no instrument"),
        (_message({**GOOD, "contractMonth": "Feb-27"}), "contractMonth"),
        (_message({**GOOD, "lots": "40"}), "lots must be a number"),
        (_message({**GOOD, "lots": True}), "lots must be a number"),
        (_message({**GOOD, "optionType": "Call"}), "strike must be a number"),
        (_message({**GOOD, "optionType": "C", "strike": 4}), "Call or Put"),
    ],
)
def test_a_report_that_is_not_understood_is_refused_whole(raw, problem):
    with pytest.raises(ValueError, match=problem):
        parse_position_report(raw, now=JANUARY)


def test_the_latest_position_is_kept(oms_db):
    store = FirmPositionStore(oms_db)
    assert store.latest() is None
    for lots in (5, 6):
        position = FirmPosition(
            as_of=JANUARY, elsewhere=(_elsewhere(lots), _elsewhere(1, option_type="Put", strike=4.0))
        )
        store.save(position)
        assert FirmPositionStore(oms_db).latest() == position


def test_only_trades_the_etrm_had_booked_by_then_are_in_its_position(oms_db, tmp_path):
    booker = TradeBooker(oms_db, str(tmp_path), internal_party="US")
    changed = {"changed_by": "desk", "change_reason": "Typo"}

    def answered(trade_id, *, accepted=True, version=1, **terms):
        ticket = replace(TICKET, trade_id=trade_id, order_id=f"ORD-{trade_id}", version=version, **terms)
        booker.book([ticket])
        booker.record_reply(
            TradeReply(trade_id=trade_id, version=version, accepted=accepted, deal_number="1" if accepted else "")
        )

    answered("A", quantity=5.0)
    answered("B", quantity=6.0)
    answered("C", quantity=7.0)
    answered("D", quantity=8.0, accepted=False)
    before = datetime.now(timezone.utc)
    answered("A", version=2, trade_type=AMEND, quantity=4.0, **changed)
    answered("B", version=2, trade_type=CANCEL, quantity=6.0, **changed)
    answered("C", version=2, trade_type=AMEND, quantity=1.0, accepted=False, **changed)
    booker.book([replace(TICKET, trade_id="E", order_id="ORD-E")])  # not answered yet

    assert sorted(booker.held_by_etrm(before)) == [("ORD-A", 5.0), ("ORD-B", 6.0), ("ORD-C", 7.0)]
    assert sorted(booker.held_by_etrm(datetime.now(timezone.utc))) == [("ORD-A", 4.0), ("ORD-C", 7.0)]
    assert booker.held_by_etrm(before - timedelta(days=1)) == []


def test_the_engine_uses_the_last_position_it_was_given(tmp_path):
    rules = replace(NEEDED, products=(replace(NG, spot_month_from=(("2090-06", "2090-05-20"),)),))
    engine = OrderEngine(str(tmp_path / "orders.db"), credit_rules=rules)
    engine.start()
    try:
        engine.set_credit(CREDIT["BROKER"])
        assert "has not arrived" in engine.submit(_new("A", "Buy", 1, "June 2090")).reason
        for order_id, lots, refused in (("B", 60, True), ("C", 59, False)):
            engine.set_firm_position(FirmPosition(as_of=JANUARY, elsewhere=(_elsewhere(lots, "2090-06"),)))
            reason = engine.submit(_new(order_id, "Buy", 1, "June 2090")).reason
            assert ("would be passed" in reason) is refused
    finally:
        engine.stop()


def _limits(*rows, **changes):
    return json.dumps({"asOf": "2027-01-04T12:00:00Z", "limits": list(rows), **changes})


CONTRACTS = contracts_by_name(RULES.products, None)


def test_the_firms_limits_are_read_and_replace_all_the_others():
    row = {"instrument": "NYMEX NG", "singleMonth": 30, "allMonths": 0}
    limits, unknown = firm_limits(_limits(row, {"instrument": "ICE B", "allMonths": 9}), CONTRACTS, now=JANUARY)
    contract = ContractLimits(instrument=NG.name, position_limits=(("single_month", 30.0), ("all_months", 0.0)))
    assert (limits, unknown) == (FirmLimits(as_of=JANUARY, contracts=(contract,)), ("ICE B",))
    products = {product.name: product for product in with_firm_limits(RULES.products, limits)}
    assert products[NG.name] == replace(NG, position_limits=contract.position_limits)  # its own spot month days stay
    assert limited_with(products[LISTED.name], products.values()) is products[NG.name]
    dated = {**row, "spotMonthFrom": {"2027-02": "2027-01-20"}}
    limits, _ = firm_limits(_limits(dated), CONTRACTS, now=JANUARY)
    assert with_firm_limits([NG], limits)[0].spot_month_from == (("2027-02", "2027-01-20"),)
    for nothing in (None, FirmLimits(as_of=JANUARY)):
        assert not any(product.position_limits for product in with_firm_limits(RULES.products, nothing))


@pytest.mark.parametrize(
    "rows,problem",
    [
        ([{"allMonths": 5}], "Limit 1: it has no instrument"),
        ([{"instrument": "NYMEX NG"}], "one or more of spotMonth, singleMonth, allMonths"),
        ([{"instrument": "NYMEX NG", "allMonths": -1}], "one or more of"),
        ([{"instrument": "NYMEX NG", "allMonths": "5"}], "allMonths must be a number"),
        ([{"instrument": "NYMEX NG", "allMonths": 5, "spotMonthFrom": {"2027-02": "soon"}}], "spotMonthFrom"),
        ([{"instrument": "NYMEX NG", "allMonths": 5, "spotMonthFrom": {"Feb": "2027-01-22"}}], "spotMonthFrom"),
        ([{"instrument": "NYMEX NG", "allMonths": 5}, {"instrument": "NYMEX QG", "allMonths": 5}], "the same limits"),
        ([{"instrument": "NYMEX NG", "allMonths": 5}, {"instrument": "NYMEX NG", "allMonths": 6}], "the same limits"),
    ],
)
def test_limits_that_are_not_understood_are_refused_whole(rows, problem):
    with pytest.raises(ValueError, match=problem):
        firm_limits(_limits(*rows), CONTRACTS, now=JANUARY)


def test_the_latest_limits_are_kept(oms_db):
    limits = FirmLimits(as_of=JANUARY, contracts=(ContractLimits(instrument="NG", position_limits=(("a", 1.0),)),))
    FirmLimitsStore(oms_db).save(limits)
    assert FirmLimitsStore(oms_db).latest() == limits
    assert FirmPositionStore(oms_db).latest() is None


def test_new_limits_count_the_trades_and_the_firms_position_already_known(tmp_path):
    rules = replace(NEEDED, needs_firm_limits=True, products=(NG, MINI))
    engine = OrderEngine(str(tmp_path / "orders.db"), credit_rules=rules)
    engine.start()
    june = "June 2090"

    def limit(instrument, lots):
        contract = ContractLimits(instrument=instrument, position_limits=(("all_months", float(lots)),))
        engine.set_firm_limits(FirmLimits(as_of=JANUARY, contracts=(contract,)))

    try:
        engine.set_credit(CREDIT["BROKER"])
        engine.set_firm_position(FirmPosition(as_of=JANUARY, elsewhere=(_elsewhere(4, "2090-06"),)))
        assert "limits have not arrived" in engine.submit(_new("A", "Buy", 1, june)).reason
        limit(NG.name, 10)
        for message in _filled("B", "Buy", 5, june):
            assert engine.submit(message).reason == ""
        assert "11 lots long" in engine.submit(_new("C", "Buy", 2, june)).reason
        limit(NG.name, 9)
        assert "10 lots long" in engine.submit(_new("D", "Buy", 1, june)).reason
        assert engine.submit(_new("E", "Sell", 9, june)).reason == ""
        limit(MINI.name, 39)  # the same 9 lots are 36 of the mini, which now has the limits
        assert "40 lots long" in engine.submit(_new("F", "Buy", 1, june)).reason
        engine.set_firm_position(FirmPosition(as_of=JANUARY, elsewhere=()))
        assert engine.submit(_new("G", "Buy", 4, june)).reason == ""
    finally:
        engine.stop()
