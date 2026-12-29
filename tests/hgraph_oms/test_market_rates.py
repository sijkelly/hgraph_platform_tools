"""Tests for reference prices and exchange rates set while the system runs."""

import math

import pytest

from hgraph_oms.exposure import CreditRules, assumed_price, convert, with_market_rates
from hgraph_oms.market_rates import FX, PRICE, MarketRateStore
from hgraph_oms.model import MarketRates, OrderDetails

_HH = "Henry Hub Natural Gas"
_RULES = CreditRules(reference_prices=((_HH, 3.0),), fx_rates=(("EUR/USD", 1.0),), market_order_buffer=0.0)
_MARKET = OrderDetails(
    instrument=_HH, side="Buy", quantity=1.0, unit="MMBtu", price=None, counterparty="ACME", delivery_period="2027-01"
)


def test_stored_values_replace_the_settings():
    rules = with_market_rates(_RULES, MarketRates(reference_prices=(("HH", 4.0),), fx_rates=(("USD/EUR", 0.5),)))
    assert assumed_price(_MARKET, rules) == 4.0
    assert convert(1.0, "EUR", "USD", rules) == 2.0
    assert convert(1.0, "USD", "EUR", rules) == 0.5


def test_without_stored_values_the_settings_apply():
    assert with_market_rates(_RULES, None) is _RULES
    assert assumed_price(_MARKET, with_market_rates(_RULES, MarketRates())) == 3.0


def test_a_price_for_a_product_no_longer_traded_is_ignored():
    rules = with_market_rates(_RULES, MarketRates(reference_prices=(("Coal", 9.0),)))
    assert assumed_price(_MARKET, rules) == 3.0


def test_store_keeps_who_set_a_value(oms_db):
    store = MarketRateStore(oms_db)
    store.set(PRICE, _HH, 3.0, set_by="Rae")
    store.set(PRICE, _HH, 4.0, set_by="Kim")
    (rate,) = store.all()
    assert (rate.value, rate.set_by) == (4.0, "Kim")
    assert rate.updated_at
    assert store.current() == MarketRates(reference_prices=((_HH, 4.0),))


def test_a_pair_replaces_its_inverse(oms_db):
    store = MarketRateStore(oms_db)
    store.set(FX, "EUR/USD", 1.1, set_by="Rae")
    store.set(FX, "usd/eur", 0.9, set_by="Rae")
    assert store.current().fx_rates == (("USD/EUR", 0.9),)
    assert store.remove(FX, "USD/EUR")
    assert not store.remove(FX, "USD/EUR")


@pytest.mark.parametrize(
    "kind,name,value", [(PRICE, _HH, 0.0), (PRICE, _HH, math.inf), (FX, "EURUSD", 1.1), ("x", "y", 1)]
)
def test_values_that_make_no_sense_are_refused(oms_db, kind, name, value):
    with pytest.raises(ValueError):
        MarketRateStore(oms_db).set(kind, name, value, set_by="Rae")
