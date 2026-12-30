"""Tests for strips whose volume or price varies by month: value, fills, position, booking and the ETRM request."""

import json
from dataclasses import replace
from pathlib import Path

import pytest

from hgraph_oms.etrm import deal_request, load_etrm_mapping
from hgraph_oms.event_log import LoggedEvent, message_from_dict, message_to_dict
from hgraph_oms.exposure import CreditRules, order_exposure
from hgraph_oms.model import (
    AcceptOrder,
    AmendOrder,
    CorrectFill,
    FillOrder,
    NewOrder,
    OrderSnapshot,
    OrderStatus,
    StripMonth,
)
from hgraph_oms.positions import desk_positions
from hgraph_oms.products import DEFAULT_PRODUCTS, find_product
from hgraph_oms.state_machine import apply_message
from hgraph_oms.strips import with_months
from hgraph_oms.trades import ticket_to_trade_data, tickets_from_events
from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model
from tests.hgraph_oms.test_trades import AT, DETAILS

EXAMPLE = Path(__file__).parents[2] / "docs" / "etrm-mapping.example.json"
WTI = replace(DETAILS, instrument="WTI Crude Oil", unit="bbl", price=70.0, delivery_period="Q1 2027")
VOLUMES = (10_000.0, 15_000.0, 25_000.0)
PRICES = (72.0, 71.0, 70.0)


def _months(quantities=VOLUMES, prices=(None, None, None)):
    return tuple(
        StripMonth(month=f"2027-{number:02d}", quantity=quantity, price=price)
        for number, (quantity, price) in enumerate(zip(quantities, prices), 1)
    )


def _strip(details=WTI, months=None):
    return with_months(details, months or _months(), find_product(details.instrument))


PRICED = _strip(months=_months(prices=PRICES))


def _traded(details, *fills):
    """The events and the order after it is entered, accepted and filled."""
    messages = [NewOrder(order_id="ORD-1", user_id="trader1", details=details), AcceptOrder(order_id="ORD-1"), *fills]
    order, events = None, []
    for message in messages:
        order, reason = apply_message(order, message, at=AT)
        assert reason == ""
        # As it is read back from the log after a restart
        events.append(LoggedEvent(message_from_dict(json.loads(json.dumps(message_to_dict(message)))), True, "", AT))
    return order, events


def _fill(quantity, price, fill_id="F1"):
    return FillOrder(order_id="ORD-1", fill_id=fill_id, quantity=quantity, price=price)


def test_volumes_alone_keep_the_one_price():
    strip = _strip()
    assert (strip.quantity, strip.price, strip.has_month_prices) == (50_000, 70.0, False)


def test_the_price_is_the_average_over_the_volume():
    assert PRICED.quantity == 50_000
    assert PRICED.price == pytest.approx((10 * 72 + 15 * 71 + 25 * 70) / 50)


@pytest.mark.parametrize(
    "instrument,unit,total",
    [
        ("WTI Crude Oil", "bbl", 50_000),
        ("WTI Crude Oil", "bbl/month", 50_000),
        ("WTI Crude Oil", "bbl/day", 10_000 * 31 + 15_000 * 28 + 25_000 * 31),
        ("PJM West", "MW", 10_000 * 744 + 15_000 * 672 + 25_000 * 743),  # the clocks go forward in March
    ],
)
def test_credit_counts_every_month_at_its_own_volume(instrument, unit, total):
    strip = _strip(replace(WTI, instrument=instrument, unit=unit, price=2.0))
    order = OrderSnapshot(order_id="O", details=strip, status=OrderStatus.PENDING)
    assert order_exposure(order, CreditRules(), "USD") == pytest.approx(2 * total)


def test_credit_counts_every_month_at_its_own_price():
    order = OrderSnapshot(order_id="O", details=PRICED, status=OrderStatus.PENDING)
    assert order_exposure(order, CreditRules(), "USD") == pytest.approx(sum(v * p for v, p in zip(VOLUMES, PRICES)))


@pytest.mark.parametrize(
    "months,changes,problem",
    [
        (_months()[:2], {}, "every month of Q1 2027 once, in order: 2027-01, 2027-02, 2027-03"),
        (_months()[::-1], {}, "in order"),
        (_months()[:1], {"delivery_period": "January 2027"}, "single month"),
        (_months((1.0, -1.0, 1.0)), {}, "zero or more"),
        (_months((1.0, float("nan"), 1.0)), {}, "zero or more"),
        (_months((0.0, 0.0, 0.0)), {}, "At least one month"),
        (_months(prices=(70.0, None, 70.0)), {}, "every month a price, or none"),
        (_months(prices=(70.0, -1.0, 70.0)), {}, "above zero"),
        (_months(), {"unit": "MW"}, "cannot be used"),
    ],
)
def test_what_is_not_a_strip_is_refused(months, changes, problem):
    with pytest.raises(ValueError, match=problem):
        _strip(replace(WTI, **changes), months)


def test_a_future_cannot_vary_by_month():
    future = replace(find_product("WTI Crude Oil"), pricing_instrument="future")
    with pytest.raises(ValueError, match="is a future"):
        with_months(WTI, _months(), future)


def test_a_fill_takes_the_same_share_of_every_month():
    order, events = _traded(PRICED, _fill(20_000.0, PRICED.price), _fill(30_000.0, PRICED.price, "F2"))
    assert order.status is OrderStatus.FILLED
    first, second = tickets_from_events(events)
    assert first.months == _months((4_000, 6_000, 10_000), PRICES)
    assert second.months == _months((6_000, 9_000, 15_000), PRICES)


def test_uneven_shares_still_fill_the_order():
    order, _ = _traded(_strip(replace(WTI, unit="bbl/day")))
    quantity = order.details.quantity
    order, reason = apply_message(order, _fill(quantity / 3, 70.0))
    assert reason == ""
    order, reason = apply_message(order, _fill(order.remaining_quantity, 70.0, "F2"))
    assert (reason, order.status) == ("", OrderStatus.FILLED)


def test_one_price_can_be_bettered_but_month_prices_cannot():
    order, events = _traded(_strip(), _fill(50_000.0, 69.5))
    (ticket,) = tickets_from_events(events)
    assert [month.price for month in ticket.months] == [69.5] * 3
    order, _ = _traded(PRICED)
    assert "varies by month" in apply_message(order, _fill(50_000.0, 69.5))[1]


@pytest.mark.parametrize(
    "details,change,refused",
    [
        (_strip(), {"quantity": 1.0}, True),
        (_strip(), {"price": 69.0}, False),
        (PRICED, {"quantity": 1.0}, True),
        (PRICED, {"price": 69.0}, True),
    ],
)
def test_what_varies_by_month_cannot_be_amended(details, change, refused):
    order, _ = _traded(details)
    after, reason = apply_message(order, AmendOrder(order_id="ORD-1", user_id="sam", **change))
    assert ("varies by month" in reason) is refused and (after is order) is refused


def test_a_corrected_quantity_is_shared_out_again_but_the_price_stays():
    order, events = _traded(
        PRICED,
        _fill(50_000.0, PRICED.price),
        CorrectFill(order_id="ORD-1", fill_id="F1", reason="Typed wrong", quantity=25_000.0),
    )
    assert tickets_from_events(events)[-1].months == _months((5_000, 7_500, 12_500), PRICES)
    wrong = CorrectFill(order_id="ORD-1", fill_id="F1", reason="Typed wrong", price=1.0)
    assert "varies by month" in apply_message(order, wrong)[1]


def test_the_position_has_each_month_at_its_own_volume():
    order, _ = _traded(_strip(months=_months((10_000.0, 0.0, 30_000.0))), _fill(20_000.0, 70.0))
    positions, uncounted = desk_positions([order], DEFAULT_PRODUCTS, now=AT)
    assert uncounted == ()
    assert [(p.month, p.net) for p in positions] == [("2027-01", 5_000), ("2027-03", 15_000)]


def test_the_etrm_is_sent_every_month():
    _, events = _traded(PRICED, _fill(25_000.0, PRICED.price))
    (ticket,) = tickets_from_events(events)
    (message,) = map_trade_to_model(ticket_to_trade_data(ticket, internal_party="OURCO"), fail_fast=True)
    request = deal_request(message, load_etrm_mapping(str(EXAMPLE)))
    assert (request["quantity"], request["totalQuantity"], request["fixedPrice"]) == (25_000, 25_000, PRICED.price)
    assert request["months"] == [
        {"month": "2027-01", "quantity": 5_000, "totalQuantity": 5_000, "price": 72.0},
        {"month": "2027-02", "quantity": 7_500, "totalQuantity": 7_500, "price": 71.0},
        {"month": "2027-03", "quantity": 12_500, "totalQuantity": 12_500, "price": 70.0},
    ]


def test_a_rate_is_sent_with_each_months_total():
    details = _strip(replace(WTI, instrument="PJM West", unit="MW"), _months((10.0, 20.0, 30.0)))
    _, events = _traded(details, _fill(details.quantity, 70.0))
    (ticket,) = tickets_from_events(events)
    data = ticket_to_trade_data(ticket, internal_party="OURCO")
    totals = [7_440, 13_440, 22_290]
    assert [month["totalQuantity"] for month in data["deliveryMonths"]] == totals
    assert data["fixedLeg.totalNotionalQuantity"] == sum(totals)


def test_an_even_trade_does_not_mention_months():
    _, events = _traded(WTI, _fill(WTI.quantity, 70.0))
    (ticket,) = tickets_from_events(events)
    (message,) = map_trade_to_model(ticket_to_trade_data(ticket, internal_party="OURCO"), fail_fast=True)
    assert "months" not in deal_request(message, load_etrm_mapping(str(EXAMPLE)))


def test_an_order_logged_before_strips_can_still_be_read():
    logged = message_to_dict(NewOrder(order_id="ORD-1", details=WTI))
    del logged["details"]["months"]
    assert message_from_dict(logged).details == WTI
