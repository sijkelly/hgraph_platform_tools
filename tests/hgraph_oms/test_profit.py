"""Tests for what the desk has made or lost."""

from dataclasses import replace
from datetime import datetime, timezone

import pytest

from hgraph_oms.model import OrderDetails, OrderFill, OrderSnapshot, OrderStatus, StripMonth
from hgraph_oms.positions import desk_positions
from hgraph_oms.products import DEFAULT_PRODUCTS, find_product
from hgraph_oms.profit import desk_profit
from hgraph_oms.strips import with_months

_NOW = datetime(2026, 12, 30, 12, tzinfo=timezone.utc)
_GAS = "Henry Hub Natural Gas"
_TTF = "TTF Natural Gas"


def _order(*fills, instrument=_GAS, side="Buy", unit="MMBtu", period="January 2027", **details):
    """An order with a fill for each (quantity, price)."""
    terms = OrderDetails(
        instrument=instrument,
        side=side,
        quantity=sum(quantity for quantity, _price in fills),
        unit=unit,
        price=3.5,
        delivery_period=period,
        **details,
    )
    made = tuple(OrderFill(quantity=q, price=price, fill_id=f"F{n}") for n, (q, price) in enumerate(fills, 1))
    return OrderSnapshot(order_id="O1", details=terms, status=OrderStatus.FILLED, fills=made)


def _profit(*orders, prices=None, month_prices=None, products=DEFAULT_PRODUCTS, now=_NOW):
    return desk_profit(orders, products, prices=prices or {}, month_prices=month_prices or {}, now=now)


def _made(*orders, **options) -> dict[str, float | None]:
    months, not_valued = _profit(*orders, **options)
    assert not_valued == ()
    return {month.month: month.profit for month in months}


@pytest.mark.parametrize("side,expected", [("Buy", 2_000), ("Sell", -2_000)])
def test_a_buy_makes_what_the_price_rises_and_a_sell_loses_it(side, expected):
    assert _made(_order((10_000, 3.5), side=side), prices={_GAS: 3.7}) == {"2027-01": expected}


def test_what_was_bought_and_sold_again_is_made_whatever_the_price():
    orders = (_order((10_000, 3.5)), _order((10_000, 3.6), side="Sell"))
    for price in (1.0, 9.0):
        assert _made(*orders, prices={_GAS: price}) == {"2027-01": 1_000}


def test_a_month_uses_its_own_price_and_the_others_the_product_s():
    order = _order((1, 3.0), unit="lots", period="Q1 2027")
    months, _ = _profit(order, prices={_GAS: 3.1}, month_prices={(_GAS, "2027-02"): 2.5, (_GAS, "2028-02"): 9.0})
    assert [(m.month, m.price, m.is_month_price, m.profit) for m in months] == [
        ("2027-01", 3.1, False, 1_000),
        ("2027-02", 2.5, True, -5_000),
        ("2027-03", 3.1, False, 1_000),
    ]


def test_a_rate_is_worth_its_hours_in_the_product_s_currency():
    (month,), _ = _profit(_order((2, 30.0), instrument="TTF", unit="MW"), prices={_TTF: 31.0})
    assert (month.instrument, month.currency, month.profit) == (_TTF, "EUR", 2 * 744)


@pytest.mark.parametrize("own_prices,expected", [((3.0, 4.0, 3.5), [5_000, -10_000, 0]), ((None,) * 3, [0] * 3)])
def test_a_strip_uses_each_month_s_volume_and_price(own_prices, expected):
    """Without prices of their own, the months are all at the price of the fill."""
    strip = tuple(
        StripMonth(month=month, quantity=lots, price=price)
        for month, lots, price in zip(("2027-01", "2027-02", "2027-03"), (1, 2, 3), own_prices)
    )
    order = _order((1, 3.5), unit="lots", period="Q1 2027")
    details = with_months(order.details, strip, find_product(_GAS))
    order = replace(order, details=details, fills=(replace(order.fills[0], quantity=details.quantity),))
    assert list(_made(order, prices={_GAS: 3.5}).values()) == pytest.approx(expected, abs=0.01)


def test_without_a_price_the_month_is_there_but_not_valued():
    assert _made(_order((10_000, 3.5))) == {"2027-01": None}


def test_a_price_of_zero_or_less_paid_for_a_trade_counts():
    assert _made(_order((100, -5.0), instrument="PJM West", unit="MWh"), prices={"PJM Western Hub Power": 20.0}) == {
        "2027-01": 2_500
    }


def test_it_covers_the_same_months_as_the_position():
    order = _order((1, 3.5), unit="lots", period="Q4 2026")
    positions, _ = desk_positions([order], DEFAULT_PRODUCTS, now=_NOW)
    assert list(_made(order, prices={_GAS: 3.6})) == [p.month for p in positions] == ["2026-12"]
    assert _made(order, now=datetime(2027, 1, 2, tzinfo=timezone.utc)) == {}


def test_cancelled_trades_do_not_count():
    order = _order((10_000, 3.5), (10_000, 3.0))
    order = replace(order, fills=(order.fills[0], replace(order.fills[1], cancelled=True)))
    assert _made(order, prices={_GAS: 3.6}) == {"2027-01": 1_000}


@pytest.mark.parametrize(
    "instrument,details,reason",
    [
        ("Gas Option", {"option_type": "Call", "strike": 4.0}, "no option prices"),
        ("Gas at Index", {}, "index plus or minus"),
        ("Brent", {}, "not in the product reference data"),
    ],
)
def test_what_cannot_be_valued_is_named_once(instrument, details, reason):
    gas = find_product(_GAS)
    products = (
        *DEFAULT_PRODUCTS,
        replace(gas, name="Gas Option", pricing_instrument="option", aliases=(), tickers=()),
        replace(gas, name="Gas at Index", pricing_instrument="physical_index", aliases=(), tickers=()),
    )
    odd = _order((100, 0.05), instrument=instrument, **details)
    months, not_valued = _profit(
        odd, odd, _order((10_000, 3.5)), prices={_GAS: 3.6, instrument: 3.6}, products=products
    )
    assert [(month.instrument, month.profit) for month in months] == [(_GAS, 1_000)]
    assert [found.instrument for found in not_valued] == [instrument]
    assert reason in not_valued[0].reason
