"""Tests for the desk's positions."""

from dataclasses import replace
from datetime import datetime, timezone

import pytest

from hgraph_oms.model import OrderDetails, OrderFill, OrderSnapshot, OrderStatus
from hgraph_oms.positions import desk_positions
from hgraph_oms.products import DEFAULT_PRODUCTS, find_product, priced_quantity

_NOW = datetime(2026, 12, 30, 12, tzinfo=timezone.utc)
_GAS = "Henry Hub Natural Gas"


def _order(order_id="O1", *, quantities=(10_000.0,), instrument=_GAS, side="Buy", unit="MMBtu", period="January 2027"):
    details = OrderDetails(
        instrument=instrument, side=side, quantity=sum(quantities), unit=unit, price=3.5, delivery_period=period
    )
    fills = tuple(OrderFill(quantity=q, price=3.5, fill_id=f"F{n}") for n, q in enumerate(quantities, 1))
    return OrderSnapshot(order_id=order_id, details=details, status=OrderStatus.FILLED, fills=fills)


def _positions(*orders, now=_NOW):
    positions, uncounted = desk_positions(orders, DEFAULT_PRODUCTS, now=now)
    assert uncounted == ()
    return positions


def test_buys_and_sells_are_netted_across_units_and_names():
    (position,) = _positions(
        _order("O1", quantities=(10_000.0, 5_000.0)),
        _order("O2", quantities=(2.0,), side="Sell", unit="lots", instrument="hh"),  # 20,000 MMBtu
    )
    assert (position.instrument, position.month, position.unit) == (_GAS, "2027-01", "MMBtu")
    assert (position.bought, position.sold, position.net, position.trades) == (15_000, 20_000, -5_000, 3)


@pytest.mark.parametrize(
    "instrument,quantity,unit,expected",
    [
        (_GAS, 5.0, "lots", [5, 5, 5]),
        (_GAS, 90_000.0, "MMBtu", [3.1, 2.8, 3.1]),  # a total over 90 days
        ("TTF", 3.0, "MW", [3, 3, 3]),  # however many hours the month has
        ("TTF", 744.0, "MWh/month", [1, 744 / 672, 744 / 743]),
        ("PJM West", 3.0, "MW", [None, None, None]),  # no lot size
    ],
)
def test_the_net_is_also_in_lots(instrument, quantity, unit, expected):
    for side, sign in (("Buy", 1), ("Sell", -1)):
        order = _order(quantities=(quantity,), instrument=instrument, unit=unit, side=side, period="Q1 2027")
        wanted = [lots and pytest.approx(sign * lots, abs=1e-6) for lots in expected]
        assert [p.net_lots for p in _positions(order)] == wanted


def test_opposite_trades_leave_exactly_nothing():
    (position,) = _positions(_order("O1", quantities=(0.1, 0.2)), _order("O2", quantities=(0.3,), side="Sell"))
    assert position.net == 0


@pytest.mark.parametrize(
    "instrument,unit,period,expected",
    [
        (_GAS, "MMBtu", "Q1 2027", [31 / 90, 28 / 90, 31 / 90]),  # a total, spread over the days
        (_GAS, "MMBtu/day", "Q1 2027", [31, 28, 31]),
        (_GAS, "MMBtu/month", "Q1 2027", [1, 1, 1]),
        (_GAS, "lots", "Q1 2027", [10_000, 10_000, 10_000]),
        ("TTF", "MW", "Q1 2027", [744, 672, 743]),  # the clocks go forward in March
    ],
)
def test_a_quarter_is_split_into_its_months(instrument, unit, period, expected):
    positions = _positions(_order(quantities=(1.0,), instrument=instrument, unit=unit, period=period))
    assert [p.month for p in positions] == ["2027-01", "2027-02", "2027-03"]
    assert [p.bought for p in positions] == pytest.approx(expected, abs=1e-6)


@pytest.mark.parametrize("period", ["February 2028", "Q4 2027", "Cal 2027"])
@pytest.mark.parametrize(
    "instrument,unit",
    [(_GAS, "MMBtu"), (_GAS, "MMBtu/day"), (_GAS, "lots"), ("TTF", "MW"), ("PJM West", "MW"), ("WTI", "lots")],
)
def test_the_months_add_up_to_what_the_credit_check_counts(instrument, unit, period):
    positions = _positions(_order(quantities=(7.0,), instrument=instrument, unit=unit, period=period))
    whole = priced_quantity(7.0, unit, period, find_product(instrument))
    assert sum(p.net for p in positions) == pytest.approx(whole, abs=1e-4)


def test_months_that_are_over_are_left_out():
    order = _order(unit="MMBtu/month", period="Q4 2026")
    assert [p.month for p in _positions(order)] == ["2026-12"]
    assert _positions(order, now=datetime(2027, 1, 2, tzinfo=timezone.utc)) == ()


def test_a_month_ends_where_the_product_is_delivered():
    just_after_midnight_in_amsterdam = datetime(2026, 12, 31, 23, 30, tzinfo=timezone.utc)
    orders = (
        _order("O1", instrument="TTF", unit="MW", period="December 2026"),
        _order("O2", instrument="PJM West", unit="MW", period="December 2026"),
    )
    assert [p.instrument for p in _positions(*orders, now=just_after_midnight_in_amsterdam)] == [
        "PJM Western Hub Power"
    ]


def test_cancelled_trades_do_not_count():
    order = _order(quantities=(10_000.0, 5_000.0))
    order = replace(order, fills=(replace(order.fills[0], cancelled=True), order.fills[1]))
    (position,) = _positions(order)
    assert (position.bought, position.trades) == (5_000, 1)
    assert _positions(replace(order, fills=order.fills[:1])) == ()


def test_positions_follow_the_product_list_then_the_month():
    positions = _positions(
        _order("O1", instrument="TTF", unit="MW"),
        _order("O2", period="March 2027"),
        _order("O3", period="January 2027"),
    )
    assert [(p.instrument, p.month) for p in positions] == [
        (_GAS, "2027-01"),
        (_GAS, "2027-03"),
        ("TTF Natural Gas", "2027-01"),
    ]


@pytest.mark.parametrize(
    "changes,reason",
    [
        ({"instrument": "Brent"}, "not in the product reference data"),
        ({"unit": "bbl"}, "cannot be used"),
        ({"period": "next winter"}, "not understood"),
        ({"side": "Both"}, "neither Buy nor Sell"),
    ],
)
def test_a_trade_that_cannot_be_counted_is_reported(changes, reason):
    positions, uncounted = desk_positions([_order(**changes), _order("O2")], DEFAULT_PRODUCTS, now=_NOW)
    assert [p.bought for p in positions] == [10_000]
    assert [trade.trade_id for trade in uncounted] == ["O1-F1"]
    assert reason in uncounted[0].reason
