"""Tests for strips and custom dates: how much is delivered, in which months, and what cannot have them."""

from dataclasses import replace

import pytest

from hgraph_oms.model import StripMonth
from hgraph_oms.positions import _monthly_amounts
from hgraph_oms.products import DEMO_PRODUCTS, by_month, check_contract, find_product, priced_quantity
from hgraph_oms.strips import with_months
from hgraph_oms.trades import ticket_to_trade_data
from tests.hgraph_oms.test_trades import DETAILS, TICKET

GAS = find_product("HH", DEMO_PRODUCTS)
DATES = "12 Feb 2027 to 14 Nov 2027"


def test_a_period_is_split_at_the_ends_of_months():
    assert by_month("20 Feb 2027 to 2 Apr 2027") == (
        ("2027-02", "2027-02-20 to 2027-02-28"),
        ("2027-03", "2027-03"),
        ("2027-04", "2027-04-01 to 2027-04-02"),
    )


@pytest.mark.parametrize(
    "unit,period,expected",
    [
        ("lots", "Feb 2027 to Nov 2027", 1_000_000.0),
        ("lots", "15 Feb 2027 to 28 Feb 2027", 50_000.0),  # 14 of 28 days
        ("lots", "15 Feb 2027 to 31 Mar 2027", 150_000.0),
        ("MMBtu/day", DATES, 10.0 * 276),
        ("MMBtu", DATES, 10.0),
    ],
)
def test_part_of_a_month_counts_by_its_days(unit, period, expected):
    assert priced_quantity(10.0, unit, period, GAS) == pytest.approx(expected)


@pytest.mark.parametrize("product", ["HH", "TTF", "PJM West"])
def test_the_months_of_any_dates_add_up_to_the_whole(product):
    product = find_product(product, DEMO_PRODUCTS)
    for unit in (product.price_unit, f"{product.price_unit}/day", f"{product.price_unit}/month"):
        amounts = dict(_monthly_amounts(unit, DATES, product))
        assert list(amounts)[0] == "2027-02" and len(amounts) == 10
        assert sum(amounts.values()) == pytest.approx(priced_quantity(1.0, unit, DATES, product))


def test_the_trade_message_has_the_first_and_last_day():
    for period, start, end in ((DATES, "2027-02-12", "2027-11-14"), ("Feb27", "2027-02-01", "2027-02-28")):
        data = ticket_to_trade_data(replace(TICKET, delivery_period=period), internal_party="OURCO")
        assert (data["effective_date"], data["termination_date"]) == (start, end)


def test_volumes_cannot_vary_over_part_months():
    months = tuple(StripMonth(month=month, quantity=1.0) for month, _ in by_month(DATES))
    with pytest.raises(ValueError, match="not whole months"):
        with_months(replace(DETAILS, delivery_period=DATES), months, GAS)


@pytest.mark.parametrize("period", ["12 Feb 2027 to 28 Feb 2027", "Feb 2027 to Mar 2027"])
def test_an_exchange_contract_is_for_one_whole_month(period):
    with pytest.raises(ValueError, match="one contract month"):
        check_contract(1.0, "lots", period, find_product("Henry Hub Future", DEMO_PRODUCTS))


def test_the_book_is_the_portfolio_unless_it_has_its_own():
    for portfolio, book, sent in (("GAS", "", "GAS"), ("GAS", "B1", "B1")):
        data = ticket_to_trade_data(replace(TICKET, portfolio=portfolio, book=book), internal_party="OURCO")
        assert (data["portfolio"]["internal"], data["book"]["internal"]) == (portfolio, sent)


def test_a_month_with_nothing_delivered_needs_no_price():
    """January and March without February, each at its own price."""
    months = tuple(
        StripMonth(month=f"2027-0{n}", quantity=q, price=p)
        for n, q, p in ((1, 10.0, 3.0), (2, 0.0, None), (3, 10.0, 4.0))
    )
    strip = with_months(replace(DETAILS, unit="lots", delivery_period="Jan 2027 to Mar 2027"), months, GAS)
    assert (strip.price, strip.quantity) == (3.5, pytest.approx(20 / 3))
    with pytest.raises(ValueError, match="Give every month a price"):
        with_months(strip, (*months[:2], replace(months[2], price=None)), GAS)
