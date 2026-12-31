"""Shared test fixtures for hgraph_platform_tools test suite."""

import os
import uuid

import pytest

from hgraph_oms.db import close_databases


@pytest.fixture(autouse=True)
def local_demo(monkeypatch):
    """Let the test client call an API without sign-in: it does not look like this computer."""
    monkeypatch.setenv("LOCAL_DEMO", "true")


@pytest.fixture(params=["sqlite", "postgres"])
def oms_db(request, tmp_path):
    """A fresh, empty database for the order core, as a target the stores accept.

    Runs each test on SQLite and, when ``TEST_POSTGRES_URL`` points at a PostgreSQL database the
    tests may create schemas in, on PostgreSQL too (each test in a schema of its own).
    """
    if request.param == "sqlite":
        yield str(tmp_path / "oms.db")
        return

    url = os.getenv("TEST_POSTGRES_URL")
    if not url:
        pytest.skip("TEST_POSTGRES_URL is not set")
    psycopg = pytest.importorskip("psycopg")

    schema = f"test_{uuid.uuid4().hex}"
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(f'CREATE SCHEMA "{schema}"')
    try:
        yield f"{url}{'&' if '?' in url else '?'}options=-csearch_path%3D{schema}"
    finally:
        close_databases()
        with psycopg.connect(url, autocommit=True) as connection:
            connection.execute(f'DROP SCHEMA "{schema}" CASCADE')


@pytest.fixture
def postgres_schemas():
    """Returns ``(url, [schema, ...])``: a PostgreSQL URL and unused schema names, dropped afterwards.

    Skipped unless ``TEST_POSTGRES_URL`` is set.  The schemas are not created; code under test does that.
    """
    url = os.getenv("TEST_POSTGRES_URL")
    if not url:
        pytest.skip("TEST_POSTGRES_URL is not set")
    psycopg = pytest.importorskip("psycopg")

    run = uuid.uuid4().hex[:12]
    schemas = [f"tenant_{run}_{name}" for name in ("a", "b")]
    try:
        yield url, schemas
    finally:
        close_databases()
        with psycopg.connect(url, autocommit=True) as connection:
            for schema in schemas:
                connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


@pytest.fixture
def base_trade_data():
    return {
        "trade_id": "TEST-001",
        "trade_date": "2024-11-20",
        "buy_sell": "Buy",
        "qty": 10000,
        "unit": "MMBTU",
        "currency": "USD",
        "effective_date": "2024-12-01",
        "termination_date": "2025-12-01",
        "internal_party": "InternalCo",
        "external_party": "ExternalCo",
        "internal_portfolio": "PortfolioA",
        "external_portfolio": "PortfolioB",
        "internal_trader": "TraderX",
        "external_trader": "TraderY",
        "tradeType": "newTrade",
        "instrument": "outright",
        "counterparty": {"internal": "InternalCo", "external": "ExternalCo"},
        "portfolio": {"internal": "PortfolioA", "external": "PortfolioB"},
        "traders": {"internal": "TraderX", "external": "TraderY"},
    }


@pytest.fixture
def swap_fixed_float_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "outright",
        "fixedLeg.payerPartyReference": "InternalCo",
        "fixedLeg.receiverPartyReference": "ExternalCo",
        "fixedLeg.price": 3.50,
        "fixedLeg.priceCurrency": "USD",
        "fixedLeg.priceUnit": "MMBTU",
        "fixedLeg.quantityUnit": "MMBTU",
        "fixedLeg.quantityFrequency": "PerCalendarDay",
        "fixedLeg.quantity": 10000,
        "floatingLeg.payerPartyReference": "ExternalCo",
        "floatingLeg.receiverPartyReference": "InternalCo",
        "floatingLeg.instrumentId": "NATURAL_GAS-HENRY_HUB",
        "floatingLeg.specifiedPrice": "Settlement",
        "floatingLeg.quantityUnit": "MMBTU",
        "floatingLeg.quantityFrequency": "PerCalendarDay",
        "floatingLeg.quantity": 10000,
        "settlementCurrency": "USD",
    }


@pytest.fixture
def swap_float_float_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "crack_spread",
        "floatLeg1.payerPartyReference": "InternalCo",
        "floatLeg1.receiverPartyReference": "ExternalCo",
        "floatLeg1.instrumentId": "CRUDE_OIL-WTI",
        "floatLeg1.specifiedPrice": "Settlement",
        "floatLeg1.quantityUnit": "BBL",
        "floatLeg1.quantityFrequency": "PerCalendarDay",
        "floatLeg1.quantity": 5000,
        "floatLeg2.payerPartyReference": "ExternalCo",
        "floatLeg2.receiverPartyReference": "InternalCo",
        "floatLeg2.instrumentId": "HEATING_OIL-NYH",
        "floatLeg2.specifiedPrice": "Settlement",
        "floatLeg2.quantityUnit": "BBL",
        "floatLeg2.quantityFrequency": "PerCalendarDay",
        "floatLeg2.quantity": 5000,
        "floatLeg2.spreadCurrency": "USD",
        "floatLeg2.spreadAmount": 0.50,
        "settlementCurrency": "USD",
    }


@pytest.fixture
def option_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "option",
        "option_type": "European",
        "strike_price": 4.00,
        "premium_payment_date": "2024-12-05",
        "premium_per_unit": 0.25,
        "commodity": "NaturalGas",
        "expirationDate": "2025-11-30",
    }


@pytest.fixture
def forward_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "forward",
        "fixed_price": 75.50,
        "delivery_location": "Houston",
        "commodity": "CrudeOil",
    }


@pytest.fixture
def future_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "future",
        "contract_price": 76.25,
        "expiry_date": "2025-12-19",
        "exchange": "NYMEX",
        "delivery_location": "Cushing",
        "commodity": "CrudeOil",
    }


@pytest.fixture
def fx_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "fx",
        "settlement_date": "2024-12-03",
        "currency_pair": "EUR/USD",
        "notional_amount": 1000000,
        "rate": 1.0850,
    }


@pytest.fixture
def swaption_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "swaption",
        "option_type": "European",
        "premium_payment_date": "2024-12-05",
        "premium_per_unit": 0.15,
        "expiration_date": "2025-06-01",
        "swap_effective_date": "2025-06-15",
        "swap_termination_date": "2026-06-15",
        "settlement_currency": "USD",
        "fixedLeg.payerPartyReference": "InternalCo",
        "fixedLeg.receiverPartyReference": "ExternalCo",
        "fixedLeg.price": 3.50,
        "fixedLeg.priceCurrency": "USD",
        "fixedLeg.priceUnit": "MMBTU",
        "fixedLeg.quantityUnit": "MMBTU",
        "fixedLeg.quantityFrequency": "PerCalendarDay",
        "fixedLeg.quantity": 10000,
        "floatingLeg.payerPartyReference": "ExternalCo",
        "floatingLeg.receiverPartyReference": "InternalCo",
        "floatingLeg.instrumentId": "NATURAL_GAS-HENRY_HUB",
        "floatingLeg.specifiedPrice": "Settlement",
        "floatingLeg.quantityUnit": "MMBTU",
        "floatingLeg.quantityFrequency": "PerCalendarDay",
        "floatingLeg.quantity": 10000,
    }


@pytest.fixture
def cash_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "cash",
        "payment_date": "2024-12-15",
        "payment_amount": 50000,
        "payment_currency": "USD",
        "cash_flow_type": "FeePayment",
        "payer_party": "InternalCo",
        "receiver_party": "ExternalCo",
        "description": "Monthly clearing fee",
    }


@pytest.fixture
def physical_gas_data(base_trade_data):
    return {
        **base_trade_data,
        "instrument": "physical",
        "sub_instrument_type": "gasPhysical",
        "payerPartyReference": "InternalCo",
        "receiverPartyReference": "ExternalCo",
        "settlementCurrency": "USD",
        "quantityUnit": "MMBTU",
        "quantityFrequency": "PerCalendarDay",
        "quantity": 10000,
        "gasType": "NaturalGas",
        "deliveryPoint": "Henry Hub",
        "hasFixedLeg": True,
        "fixedLeg.payerPartyReference": "ExternalCo",
        "fixedLeg.receiverPartyReference": "InternalCo",
        "fixedLeg.price": 3.50,
        "fixedLeg.priceCurrency": "USD",
        "fixedLeg.priceUnit": "MMBTU",
        "fixedLeg.quantityReference": "deliveryQuantity",
    }
