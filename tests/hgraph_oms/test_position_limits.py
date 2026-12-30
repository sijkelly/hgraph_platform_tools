"""Tests for checking futures and listed options against the exchange's position limits."""

import json
import random
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from hgraph_oms.engine import OrderEngine
from hgraph_oms.exposure import CreditRules
from hgraph_oms.model import (
    AcceptOrder,
    AmendOrder,
    CancelFill,
    CancelOrder,
    CorrectFill,
    CreditPosition,
    FillOrder,
    FirmPosition,
    HeldElsewhere,
    NewOrder,
    RequestCreditExtension,
)
from hgraph_oms.order_book import listed_positions, process_messages
from hgraph_oms.position_limits import ListedPositions
from hgraph_oms.products import DEFAULT_PRODUCTS, load_products, product_row
from tests.hgraph_oms.test_futures import FUTURE
from tests.hgraph_oms.test_options import LISTED
from tests.hgraph_oms.test_trades import DETAILS

LIMITS = (("spot_month", 20.0), ("single_month", 60.0), ("all_months", 100.0))
NG = replace(
    FUTURE,
    position_limits=LIMITS,
    spot_month_from=(("2027-02", "2027-01-22"), ("2027-03", "2027-02-20"), ("2027-04", "2027-03-22")),
    last_trading_days=(("2027-02", "2027-01-27"),),
)
MINI = replace(FUTURE, name="Mini Henry Hub", contract_code="QG", lot_size=2_500.0)
RULES = CreditRules(products=(*DEFAULT_PRODUCTS, NG, MINI, LISTED))
CREDIT = {"BROKER": CreditPosition(counterparty="BROKER", limit_amount=None)}
JANUARY = datetime(2027, 1, 4, 12, tzinfo=timezone.utc)


def _new(order_id, side, lots, month="February 2027", instrument=NG.name, **terms):
    details = replace(
        DETAILS,
        instrument=instrument,
        side=side,
        quantity=float(lots),
        unit="lots",
        price=3.0,
        counterparty="BROKER",
        delivery_period=month,
        **terms,
    )
    return NewOrder(order_id=order_id, user_id="sales", details=details)


def _filled(order_id, *args, **kwargs):
    new = _new(order_id, *args, **kwargs)
    fill = FillOrder(order_id=order_id, user_id="desk", fill_id="F", quantity=new.details.quantity, price=3.0)
    return new, AcceptOrder(order_id=order_id, user_id="desk"), fill


def _reasons(*messages, at=JANUARY, rules=RULES, credit=CREDIT, orders=None):
    _, responses = process_messages({} if orders is None else orders, messages, credit, {}, at=at, rules=rules)
    return [response.reason for response in responses]


def test_open_orders_and_trades_count_up_to_the_limit_of_a_month():
    *before, fits, over, short = _reasons(
        *_filled("A", "Buy", 40), _new("B", "Buy", 20), _new("C", "Buy", 1), _new("D", "Sell", 60)
    )
    assert [*before, fits, short] == [""] * 5
    assert over == (
        "Position limit for Henry Hub Future would be passed: with this order and others still open, up to "
        "61 lots long in 2027-02, and the limit is 60"
    )


def test_a_trade_the_other_way_makes_room_but_an_open_order_does_not():
    assert "61 lots long" in _reasons(_new("A", "Buy", 60), _new("B", "Sell", 5), _new("C", "Buy", 1))[-1]
    assert _reasons(_new("A", "Buy", 60), *_filled("B", "Sell", 5), _new("C", "Buy", 5))[-1] == ""


def test_all_months_are_netted_together():
    orders = {}
    assert not any(_reasons(_new("A", "Buy", 60), _new("B", "Buy", 40, "March 2027"), orders=orders))
    assert "101 lots long in all months" in _reasons(_new("C", "Buy", 1, "April 2027"), orders=orders)[0]
    assert not any(_reasons(*_filled("D", "Sell", 10, "June 2027"), orders=orders))
    assert _reasons(_new("E", "Buy", 10, "April 2027"), orders=orders) == [""]


@pytest.mark.parametrize("month,at,limit", [("February 2027", 21, 60), ("February 2027", 22, 20), ("May 2027", 4, 20)])
def test_the_spot_limit_starts_on_its_day_or_always_applies_if_none_is_given(month, at, limit):
    at = JANUARY.replace(day=at)
    assert _reasons(_new("A", "Buy", limit, month), at=at) == [""]
    (refused,) = _reasons(_new("A", "Buy", limit + 1, month), at=at)
    assert f"the limit is {limit}" in refused and ("spot period" in refused) == (limit == 20)


def test_an_order_waiting_when_the_spot_limit_starts_is_checked_again_when_accepted():
    orders = {}
    _reasons(_new("A", "Buy", 30), orders=orders)
    (refused,) = _reasons(AcceptOrder(order_id="A", user_id="desk"), at=JANUARY.replace(day=22), orders=orders)
    assert "30 lots long in 2027-02, which is in its spot period" in refused


def test_a_position_over_the_limit_can_always_be_brought_down():
    orders = {}
    _reasons(*_filled("A", "Buy", 50), orders=orders)
    spot = JANUARY.replace(day=25)
    assert _reasons(_new("B", "Sell", 45), orders=orders, at=spot) == [""]
    assert "limit is 20" in _reasons(_new("C", "Buy", 1), orders=orders, at=spot)[0]


def test_a_contract_that_has_stopped_trading_no_longer_counts():
    orders = {}
    _reasons(*_filled("A", "Buy", 60), orders=orders)
    march = _new("B", "Buy", 60, "March 2027")
    assert "in all months" in _reasons(march, orders=dict(orders))[0]
    assert _reasons(march, orders=orders, at=JANUARY.replace(day=28)) == [""]


def test_amending_is_checked_only_when_it_adds():
    amend = AmendOrder(order_id="A", user_id="sales", quantity=61.0)
    entered, over, up, down = _reasons(
        _new("A", "Buy", 50), amend, replace(amend, quantity=60.0), replace(amend, quantity=10.0)
    )
    assert (entered, up, down) == ("", "", "") and "61 lots long" in over


def test_a_mini_contract_counts_by_its_size():
    assert _reasons(_new("A", "Buy", 240, instrument=MINI.name)) == [""]
    assert "60.25 lots long" in _reasons(_new("A", "Buy", 241, instrument=MINI.name))[0]


@pytest.mark.parametrize(
    "side,option_type,way", [("Buy", "Call", "Buy"), ("Sell", "Put", "Buy"), ("Sell", "Call", "Sell")]
)
def test_an_option_counts_in_full_and_is_never_an_offset(side, option_type, way):
    option = {"instrument": LISTED.name, "option_type": option_type, "strike": 4.0}
    other = "Sell" if way == "Buy" else "Buy"
    held = _filled("A", side, 30, **option)
    assert _reasons(*held, _new("B", way, 30))[-1] == ""
    assert "61 lots" in _reasons(*held, _new("B", way, 31))[-1]
    # Its delta could be nothing, so it makes no room the other way
    assert _reasons(*held, _new("B", other, 60))[-1] == ""
    assert "61 lots" in _reasons(*held, _new("B", other, 61))[-1]
    # Trading the same option back closes it
    assert (
        _reasons(*held, *_filled("C", "Sell" if side == "Buy" else "Buy", 30, **option), _new("B", way, 60))[-1] == ""
    )


def test_without_a_limit_an_order_is_refused():
    rules = replace(RULES, products=(*DEFAULT_PRODUCTS, FUTURE))
    assert _reasons(_new("A", "Buy", 1), rules=rules) == ["No position limit is set for Henry Hub Future"]


def test_credit_is_used_only_with_a_clearing_broker():
    small = {"BROKER": CreditPosition(counterparty="BROKER", limit_amount=40_000.0)}  # one lot is 30,000
    messages = _new("A", "Buy", 2), RequestCreditExtension(order_id="A", user_id="sales", reason="Needed")
    entered, extension = _reasons(*messages, rules=replace(RULES, limit_extensions=True), credit=small)
    assert entered == "" and "not checked against credit" in extension
    (refused,) = _reasons(messages[0], rules=replace(RULES, clearing_broker_credit=True), credit=small)
    assert "would breach credit limit for BROKER" in refused
    assert "Unknown counterparty" in _reasons(messages[0], credit={})[0]


def test_a_future_takes_no_credit_from_the_same_counterpartys_swaps():
    swap = _new("B", "Buy", 1, instrument=DEFAULT_PRODUCTS[0].name)
    small = {"BROKER": CreditPosition(counterparty="BROKER", limit_amount=40_000.0)}
    assert _reasons(_new("A", "Buy", 2), swap, credit=small) == ["", ""]


def test_running_positions_match_adding_up_every_order():
    """Over many messages, including amendments, corrections and cancellations."""
    rng = random.Random(7)
    kept, orders = ListedPositions(RULES.products), {}
    refused = 0
    for number in range(3000):
        ref = f"O{rng.randrange(max(number // 12 - 3, 0), number // 12 + 1)}"
        lots = float(rng.randrange(1, 9))
        month = rng.choice(["February 2027", "March 2027", "June 2027"])
        option = {"instrument": LISTED.name, "option_type": rng.choice(["Call", "Put"]), "strike": 4.0}
        terms = rng.choice([{}, {"instrument": MINI.name}, option])
        fill = {"order_id": ref, "user_id": "desk", "fill_id": "F"}
        message = rng.choice(
            [
                _new(ref, rng.choice(["Buy", "Sell"]), lots, month, **terms),
                _new(ref, rng.choice(["Buy", "Sell"]), lots, month, **terms),
                AcceptOrder(order_id=ref, user_id="desk"),
                AcceptOrder(order_id=ref, user_id="desk"),
                FillOrder(**fill, quantity=lots, price=3.0),
                FillOrder(**fill, quantity=lots, price=3.0),
                AmendOrder(order_id=ref, user_id="sales", quantity=lots),
                CorrectFill(**fill, quantity=lots, reason="Typo"),
                CancelFill(**fill, reason="Wrong order"),
                CancelOrder(order_id=ref, user_id="sales"),
            ]
        )
        at = JANUARY + timedelta(minutes=15 * number)
        before = dict(orders)
        _, (full,) = process_messages(before, (message,), CREDIT, {}, at=at, rules=RULES)
        _, (running,) = process_messages(orders, (message,), CREDIT, {}, at=at, rules=RULES, positions=kept)
        assert running == full
        refused += "Position limit" in full.reason
    assert refused > 20 and sum(bool(order.fills) for order in orders.values()) > 25


def test_the_engine_keeps_the_position_over_a_restart(tmp_path):
    for order, expected in (
        (_filled("A", "Buy", 60, "June 2090"), ""),
        ((_new("B", "Buy", 1, "June 2090"),), "61 lots"),
    ):
        rules = replace(RULES, products=(replace(NG, spot_month_from=(("2090-06", "2090-05-20"),)),))
        engine = OrderEngine(str(tmp_path / "orders.db"), credit_rules=rules)
        engine.start()
        try:
            engine.set_credit(CREDIT["BROKER"])
            reasons = [engine.submit(message).reason for message in order]
        finally:
            engine.stop()
        assert expected in reasons[-1] and not any(reasons[:-1])


def _load(tmp_path, *rows):
    path = tmp_path / "products.json"
    path.write_text(json.dumps(rows))
    return load_products(str(path))


def test_limits_are_read_from_the_product_list(tmp_path):
    assert _load(tmp_path, product_row(NG), product_row(LISTED)) == (NG, LISTED)


@pytest.mark.parametrize(
    "changes,problem",
    [
        ({"position_limits": {"yearly": 5}}, "any of spot_month, single_month, all_months"),
        ({"position_limits": {"all_months": 0}}, "above zero"),
        ({"position_limits": {"all_months": True}}, "above zero"),
        ({"position_limits": {"all_months": 5}}, "needs a spot_month limit"),
        ({"spot_month_from": {"2027-2": "2027-01-22"}}, "spot_month_from: '2027-2'"),
    ],
)
def test_a_limit_that_is_not_understood_is_refused(tmp_path, changes, problem):
    with pytest.raises(ValueError, match=problem):
        _load(tmp_path, {**product_row(NG), **changes})


def test_a_contract_has_one_set_of_limits_and_a_swap_has_none(tmp_path):
    limits = {"all_months": 5}
    with pytest.raises(ValueError, match="Henry Hub Future already has the position_limits"):
        _load(tmp_path, product_row(NG), {**product_row(MINI), "position_limits": limits})
    with pytest.raises(ValueError, match="only for a future or a listed option"):
        _load(tmp_path, {**product_row(DEFAULT_PRODUCTS[0]), "position_limits": limits})


def _use(orders, firm=None, at=JANUARY):
    return listed_positions(orders.values(), RULES, firm=firm).against_limits(at=at)


def test_the_use_of_each_limit_is_what_the_check_goes_by():
    orders = {}
    _reasons(
        *_filled("A", "Buy", 12),
        _new("B", "Buy", 5),
        *_filled("C", "Sell", 30, "March 2027"),
        *_filled("D", "Buy", 7, "April 2027", LISTED.name, option_type="Call", strike=4.0),
        orders=orders,
    )
    elsewhere = HeldElsewhere(instrument=NG.name, month="2027-03", lots=-9.0)
    firm = FirmPosition(as_of=JANUARY, elsewhere=(elsewhere,))
    in_spot = JANUARY.replace(day=23)
    (used,) = _use(orders, firm, at=in_spot)
    assert used.instrument == NG.name
    assert [(m.month, m.net, m.most_long, m.most_short, m.limit, m.is_spot) for m in used.months] == [
        ("2027-02", 12, 17, -12, 20, True),
        ("2027-03", -39, -39, 39, 60, False),
        ("2027-04", 0, 7, 0, 60, False),
    ]
    every = used.all_months
    assert (every.net, every.most_long, every.most_short, every.limit) == (-27, -15, 27, 100)

    for month, side, room in (("February 2027", "Buy", 3), ("March 2027", "Sell", 21), ("April 2027", "Buy", 53)):
        for lots, fits in ((room, True), (room + 1, False)):
            positions = listed_positions(orders.values(), RULES, firm=firm)
            _, (answer,) = process_messages(
                dict(orders), (_new("N", side, lots, month),), CREDIT, {}, at=in_spot, rules=RULES, positions=positions
            )
            assert (answer.reason == "") is fits, answer.reason


def test_a_contract_with_nothing_held_still_shows_its_limit():
    (used,) = _use({})
    assert used.months == () and (used.all_months.net, used.all_months.limit) == (0, 100)
