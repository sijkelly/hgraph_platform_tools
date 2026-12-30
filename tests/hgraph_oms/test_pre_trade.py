"""Tests for valuing orders and checking them against a credit limit."""

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone

import pytest

from hgraph_oms.exposure import CreditRules, order_exposure, priced_quantity
from hgraph_oms.model import (
    AcceptOrder,
    AmendOrder,
    CancelOrder,
    CreditPosition,
    OrderDetails,
    OrderFill,
    OrderSnapshot,
    OrderStatus,
    RejectOrder,
    RequestCreditExtension,
)
from hgraph_oms.pre_trade import CreditRoom, check_credit, check_order_permission, check_override_decision, credit_room
from hgraph_oms.trades import find_product

NOW = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)
GAS = OrderDetails(
    instrument="Henry Hub Natural Gas",
    side="Buy",
    quantity=100.0,
    unit="MMBtu",
    price=10.0,
    counterparty="ACME",
    delivery_period="January 2027",
)
POWER = replace(
    GAS, instrument="PJM Western Hub Power", quantity=1_000.0, unit="MW", price=45.0, delivery_period="Cal 2027"
)
LIMIT = CreditPosition(counterparty="ACME", limit_amount=2_000.0)


def _order(details=GAS, order_id="NEW", status=OrderStatus.PENDING, **fields) -> OrderSnapshot:
    return OrderSnapshot(order_id=order_id, details=details, status=status, **fields)


def _check(details=GAS, position=LIMIT, others=(), rules=CreditRules(), **kwargs) -> str:
    return check_credit(_order(details), others, position, rules, at=NOW, **kwargs)


# ---------- what an order leaves ----------


def _room(details=GAS, position=LIMIT, orders=(), rules=CreditRules()) -> CreditRoom:
    return credit_room(_order(details), orders, position, rules, at=NOW)


def test_room_counts_the_report_and_our_other_orders_but_not_held_ones_or_the_order_itself():
    orders = [
        _order(order_id="NEW"),
        _order(order_id="OPEN", details=replace(GAS, quantity=20.0)),
        _order(order_id="HELD", credit_hold="No room"),
        _order(order_id="OTHER", details=replace(GAS, counterparty="BETA")),
    ]
    room = _room(position=replace(LIMIT, utilized_amount=500.0), orders=orders)
    assert (room.currency, room.limit, room.used, room.order_value, room.left) == ("USD", 2_000, 700, 1_000, 300)
    assert room.problem == ""


@pytest.mark.parametrize("utilized", [0.0, 999.0, 1_000.0, 1_001.0, 2_500.0])
def test_room_is_below_zero_exactly_when_the_check_refuses(utilized):
    position = replace(LIMIT, utilized_amount=utilized)
    room = _room(position=position)
    assert room.left is not None
    assert (room.left < 0) == bool(room.problem) == bool(_check(position=position))


def test_room_without_a_limit_still_gives_the_value():
    room = _room(position=replace(LIMIT, limit_amount=None))
    assert (room.order_value, room.currency, room.limit, room.left) == (1_000, "USD", None, None)
    assert "No credit limit" in room.problem


@pytest.mark.parametrize("position", [LIMIT, None])
def test_room_for_an_order_that_cannot_be_valued_gives_only_the_reason(position):
    room = _room(details=replace(GAS, instrument="Brent"), position=position)
    assert (room.order_value, room.left) == (None, None)
    assert room.problem


# ---------- valuing an order ----------


@pytest.mark.parametrize(
    "instrument,unit,period,expected",
    [
        ("Henry Hub Natural Gas", "MMBtu", "", 10.0),  # a volume is already the total
        ("Henry Hub Natural Gas", "mmbtu/day", "January 2027", 310.0),
        ("WTI Crude Oil", "barrels", "", 10.0),
        ("PJM Western Hub Power", "MWh", "", 10.0),
        ("PJM Western Hub Power", "MW", "Cal 2027", 87_600.0),
        ("PJM Western Hub Power", "MW", "Cal 2028", 87_840.0),  # leap year
        ("PJM Western Hub Power", "mw", "Q1 2027", 21_590.0),  # 90 days, less the hour lost in March
        ("TTF Natural Gas", "MW", "February 2027", 6_720.0),
        ("PJM Western Hub Power", "MW", "March 2027", 7_430.0),  # the clocks go forward
        ("TTF Natural Gas", "MW", "October 2027", 7_450.0),  # and back
        ("TTF Natural Gas", "MWh/day", "October 2027", 310.0),
        ("Henry Hub Natural Gas", "MMBtu/month", "Q1 2027", 30.0),
        ("Henry Hub Natural Gas", "lots", "January 2027", 100_000.0),
        ("Henry Hub Natural Gas", "Contracts", "Q1 2027", 300_000.0),  # a lot is per month
        ("TTF Natural Gas", "lot", "February 2027", 6_720.0),  # a lot is 1 MW
    ],
)
def test_priced_quantity(instrument, unit, period, expected):
    assert priced_quantity(10.0, unit, period, find_product(instrument)) == expected


@pytest.mark.parametrize(
    "instrument,unit,period,expected",
    [
        ("PJM Western Hub Power", "lots", "January 2027", "unit 'lots' cannot be used"),  # no lot size
        ("Henry Hub Natural Gas", "MW", "January 2027", "unit 'MW' cannot be used"),
        ("PJM Western Hub Power", "MMBtu", "January 2027", "use MWh, MWh/day, MWh/month or MW"),
        ("PJM Western Hub Power", "", "January 2027", "a unit is needed"),
        ("PJM Western Hub Power", "MW", "next winter", "is not understood"),
        ("PJM Western Hub Power", "MW", "", "Delivery period is required"),
    ],
)
def test_quantity_that_cannot_be_priced(instrument, unit, period, expected):
    with pytest.raises(ValueError, match=expected):
        priced_quantity(10.0, unit, period, find_product(instrument))


def test_exposure_is_the_open_part_plus_unreported_fills():
    order = _order(
        status=OrderStatus.PARTIALLY_FILLED,
        filled_quantity=60.0,
        fills=(
            OrderFill(quantity=40.0, price=9.0, at=NOW - timedelta(hours=2)),
            OrderFill(quantity=20.0, price=8.0, at=NOW),
        ),
    )
    assert order_exposure(order, CreditRules(), "USD") == 400.0 + 360.0 + 160.0
    assert order_exposure(order, CreditRules(), "USD", reported_to=NOW - timedelta(hours=1)) == 400.0 + 160.0
    assert order_exposure(order, CreditRules(), "USD", reported_to=NOW) == 400.0
    cancelled = replace(order, status=OrderStatus.CANCELLED)
    assert order_exposure(cancelled, CreditRules(), "USD", reported_to=NOW - timedelta(hours=1)) == 160.0


def test_filled_power_is_multiplied_by_hours_too():
    fill = OrderFill(quantity=1_000.0, price=45.0, at=NOW)
    order = _order(POWER, status=OrderStatus.FILLED, filled_quantity=1_000.0, fills=(fill,))
    assert order_exposure(order, CreditRules(), "USD") == 1_000 * 8_760 * 45


# ---------- zero and negative prices ----------

_GAS_REFERENCE = CreditRules(reference_prices=(("Henry Hub Natural Gas", 5.0),), market_order_buffer=0.2)


@pytest.mark.parametrize(
    "price,rules,expected",
    [
        (-2.0, CreditRules(), 200.0),
        (-2.0, _GAS_REFERENCE, 600.0),  # the reference is bigger
        (-8.0, _GAS_REFERENCE, 800.0),
        (0.0, _GAS_REFERENCE, 600.0),
        (2.0, _GAS_REFERENCE, 200.0),  # an ordinary price counts as it is
    ],
)
def test_a_price_of_zero_or_less_still_takes_credit(price, rules, expected):
    details = replace(GAS, quantity=100.0, price=price)
    assert order_exposure(_order(details), rules, "USD") == pytest.approx(expected)
    fill = OrderFill(quantity=100.0, price=price, at=NOW)
    filled = _order(details, status=OrderStatus.FILLED, filled_quantity=100.0, fills=(fill,))
    assert order_exposure(filled, rules, "USD") == pytest.approx(expected)


def test_a_price_of_zero_cannot_be_valued_without_a_reference_price():
    assert "price of zero needs a reference price" in _check(replace(GAS, price=0.0))


# ---------- the check ----------


@pytest.mark.parametrize(
    "limit,utilized,other_quantity,expect_pass",
    [
        (2_000.0, 0.0, 0.0, True),
        (1_000.0, 0.0, 0.0, True),  # exactly at the limit is allowed
        (999.0, 0.0, 0.0, False),
        (2_000.0, 1_500.0, 0.0, False),
        (2_000.0, 500.0, 60.0, False),  # other open orders count
        (2_000.0, 500.0, 50.0, True),
        (2_000.0, 2_000.0, 0.0, False),
        (0.0, 0.0, 0.0, False),
    ],
)
def test_check_credit_amounts(limit, utilized, other_quantity, expect_pass):
    position = replace(LIMIT, limit_amount=limit, utilized_amount=utilized)
    others = [
        _order(replace(GAS, quantity=other_quantity), "OTHER"),
        _order(replace(GAS, quantity=1e9, counterparty="GLOBEX"), "ELSEWHERE"),
    ]
    assert (_check(position=position, others=others) == "") is expect_pass


def test_power_order_is_refused_on_its_value_over_the_period():
    reason = _check(POWER, replace(LIMIT, limit_amount=35_000_000.0))
    assert "Order exposure 394,200,000 USD would breach credit limit for ACME" in reason


def test_unknown_or_missing_counterparty_is_refused():
    assert "Unknown counterparty 'acme'" in _check(replace(GAS, counterparty="acme"), position=None)
    assert "counterparty is required" in _check(replace(GAS, counterparty=" "), position=None)


def test_no_limit_is_refused():
    assert _check(position=replace(LIMIT, limit_amount=None)) == "No credit limit is set for ACME"


@pytest.mark.parametrize(
    "approval,held,expected",
    [
        ("compliance", {"approve_override_compliance"}, ""),
        ("credit", {"approve_override_compliance"}, "lacks permission 'approve_override_credit'"),
        ("compliance", {"execute_trade"}, "lacks permission 'approve_override_compliance'"),
        ("senior_management", {"approve_override_senior_management"}, "must be one of: compliance, credit"),
        (None, {"approve_override_credit"}, ""),  # any approver may decline
        (None, {"execute_trade"}, "lacks permission"),
    ],
)
def test_who_may_decide_an_override(approval, held, expected):
    rules = CreditRules(override_approvals=("compliance", "credit"))
    reason = check_override_decision("u1", approval, rules, {"u1": frozenset(held)})
    assert (expected in reason) if expected else reason == ""
    assert check_override_decision("u1", approval, CreditRules(), {"u1": frozenset(held)}) == (
        "Credit overrides are switched off"
    )


@pytest.mark.parametrize(
    "changes,expected",
    [
        ({"expiry_date": date(2026, 12, 28)}, "expired on 2026-12-28"),
        ({"expiry_date": date(2026, 12, 29)}, ""),  # the last day still counts
        ({"effective_date": date(2026, 12, 30)}, "does not start until 2026-12-30"),
        ({"effective_date": date(2026, 12, 29)}, ""),
        ({"status": "Suspended"}, "not active (status: Suspended)"),
        ({"status": "Breach"}, "not active (status: Breach)"),
        ({"limit_amount": 10.0}, "would breach credit limit"),
    ],
)
def test_limit_must_be_in_force(changes, expected):
    reason = _check(position=replace(LIMIT, **changes))
    assert (expected in reason) if expected else reason == ""


def test_market_order_needs_a_reference_price():
    market = replace(GAS, price=None)
    assert "no reference price for a market order" in _check(market)

    rules = CreditRules(reference_prices=(("henry hub natural gas", 10.0),), market_order_buffer=0.2)
    assert _check(market, replace(LIMIT, limit_amount=1_200.0), rules=rules) == ""
    assert "Order exposure 1,200" in _check(market, replace(LIMIT, limit_amount=1_199.0), rules=rules)


def test_currencies_are_converted_or_refused():
    ttf = replace(GAS, instrument="TTF Natural Gas", unit="MWh")
    assert "no exchange rate is configured from EUR to USD" in _check(ttf)
    for rates, exposure in (((("EUR/USD", 1.25),), "1,250"), ((("USD/EUR", 0.5),), "2,000")):
        reason = _check(ttf, replace(LIMIT, limit_amount=1_249.0), rules=CreditRules(fx_rates=rates))
        assert f"Order exposure {exposure} USD" in reason

    reason = _check(position=replace(LIMIT, utilized_amount=1.0, utilized_currency="GBP"))
    assert "Credit used by ACME cannot be compared with its limit" in reason


def test_unlisted_instrument_is_refused():
    assert "not in the product reference data" in _check(replace(GAS, instrument="Unobtainium"))


def test_existing_order_that_cannot_be_valued_blocks_new_ones_by_name():
    old = _order(replace(GAS, unit="tons"), "ORD-OLD")
    assert "Existing order ORD-OLD for ACME cannot be valued" in _check(others=[old])
    assert _check(others=[replace(old, status=OrderStatus.CANCELLED)]) == ""


_SALES = frozenset({"place_order"})
_TRADER = frozenset({"place_order", "execute_trade"})


@pytest.mark.parametrize(
    "message,user,actions,allowed",
    [
        (AmendOrder, "sales1", _SALES, True),
        (AmendOrder, "sales2", _SALES, False),
        (AmendOrder, "trader1", _TRADER, True),
        (CancelOrder, "sales2", _SALES, False),
        (CancelOrder, "desk1", {"execute_trade"}, True),
        (RequestCreditExtension, "sales1", _SALES, True),
        (RequestCreditExtension, "sales2", _SALES, False),
        (RequestCreditExtension, "trader1", _TRADER, True),
        (RequestCreditExtension, "desk1", {"execute_trade"}, False),
        (AcceptOrder, "sales1", _SALES, False),
        (AcceptOrder, "trader1", _TRADER, True),
        (RejectOrder, "sales1", _SALES, False),
    ],
)
def test_what_a_user_may_do_to_an_order_sales1_entered(message, user, actions, allowed):
    details = OrderDetails(instrument="Henry Hub Natural Gas", side="Buy", quantity=1.0, price=3.0)
    order = OrderSnapshot(order_id="O1", details=details, status=OrderStatus.PENDING, entered_by=("sales1",))
    extra = {"reason": "Client hedge"} if message is RequestCreditExtension else {}
    failure = check_order_permission(message(order_id="O1", user_id=user, **extra), order, {user: frozenset(actions)})
    assert (failure == "") is allowed, failure
