"""Tests for reading and checking a customer file."""

import copy
import io

import pytest

from hgraph_admin.customer_file import EXAMPLE, CustomerFileError, KnownNames, parse_customer, read_customer_file
from hgraph_oms.products import DEFAULT_PRODUCTS


def _parse(data, **kwargs):
    return parse_customer(data, products=DEFAULT_PRODUCTS, **kwargs)


def _example(**changes):
    return {**copy.deepcopy(EXAMPLE), **changes}


def test_the_example_is_valid():
    customer = _parse(EXAMPLE)
    assert customer.users["terry.trader@example.com"] == "Trader"
    assert [limit.limit_amount for limit in customer.limits] == [50_000_000.0]
    assert customer.relationships[0].external_party.name == "ACME Energy Corp"


def test_an_alias_is_stored_under_the_product_name():
    assert _parse({"reference_prices": {"HH": 4}}).reference_prices == {"Henry Hub Natural Gas": 4.0}


@pytest.mark.parametrize(
    "data,problem",
    [
        ({"user": []}, "unknown section user"),
        ({"users": {}}, "users must be a list"),
        ({"users": ["bob"]}, "users, entry 1: must be an object"),
        ({"users": [{"user_id": "bob"}]}, "users, entry 1 (bob): role must be given"),
        ({"users": [{"user_id": "bob", "role": "trader"}]}, "role 'trader' does not exist"),
        ({"users": [{"user_id": "bob ", "role": "Trader"}]}, "no spaces around it"),
        ({"users": [{"user_id": "bob", "role": "Trader", "rôle": "Sales"}]}, "unknown field rôle"),
        ({"users": [{"user_id": "bob", "role": "Trader"}, {"user_id": "bob", "role": "Sales"}]}, "twice"),
        ({"legal_entities": [{"symbol": "ACME", "name": "ACME", "classification": "X"}]}, "Unknown classification"),
        ({"trading_relationships": [{"internal_party_symbol": "A", "external_party_symbol": "B"}]}, "not found"),
        (
            {"portfolios": [{"symbol": "P", "name": "P", "portfolio_type": "Trading", "parent_portfolio_symbol": "Q"}]},
            "Q",
        ),
        (
            {"books": [{"symbol": "B", "name": "B", "book_type": "Trading", "portfolio_symbol": "GAS"}]},
            "'GAS' is not one",
        ),
        ({"reference_prices": {"Coal": 4}}, "'Coal' is not in the product reference data"),
        ({"reference_prices": {"HH": 4, "Henry Hub": 5}}, "twice, under another name"),
        ({"reference_prices": {"HH": 0}}, "must be a number above zero"),
        ({"reference_prices": {"HH": True}}, "must be a number above zero"),
        ({"fx_rates": {"EURUSD": 1.1}}, "pair of currency codes"),
        ({"fx_rates": {"EUR/USD": 1.1, "USD/EUR": 0.9}}, "not both"),
        ({"tenant_id": 5}, "tenant_id must be text"),
    ],
)
def test_mistakes_are_reported(data, problem):
    with pytest.raises(CustomerFileError) as error:
        _parse(data)
    assert problem in str(error.value)


@pytest.mark.parametrize(
    "change,problem",
    [
        ({"counterparty_symbol": "acme"}, "'acme' is not one of the legal entities"),
        ({"limit_amount": -1}, "limit_amount must be a number, zero or more"),
        ({"limit_amount": "50m"}, "limit_amount must be a number"),
        ({"limit_amount": float("nan")}, "limit_amount must be a number"),
        ({"limit_currency": "usd"}, "limit_currency must be a code"),
        ({"expiry_date": "31/12/2027"}, "Invalid isoformat string"),
        ({"approved_by": None}, "approved_by must be text"),
    ],
)
def test_mistakes_in_a_limit_are_reported(change, problem):
    data = _example()
    data["credit_limits"][0].update(change)
    with pytest.raises(CustomerFileError, match="credit_limits, entry 1") as error:
        _parse(data)
    assert problem in str(error.value)


def test_a_limit_must_say_who_approved_it():
    data = _example()
    del data["credit_limits"][0]["approved_by"]
    with pytest.raises(CustomerFileError, match="who approved the limit"):
        _parse(data)


def test_agreement_terms_that_would_not_be_stored_are_refused():
    data = _example()
    data["trading_relationships"][0]["naesb"] = {"version": "2006", "threshold_amount": 5}
    with pytest.raises(CustomerFileError, match="naesb: unknown field threshold_amount"):
        _parse(data)


def test_every_mistake_is_reported_at_once():
    with pytest.raises(CustomerFileError) as error:
        _parse({"users": [{"user_id": "a", "role": "x"}], "fx_rates": {"q": 1}, "other": 1})
    assert len(error.value.problems) == 3


def test_what_is_stored_already_can_be_referred_to():
    known = KnownNames(portfolios=frozenset({"GAS"}))
    books = [{"symbol": "B", "name": "B", "book_type": "Trading", "portfolio_symbol": "GAS"}]
    assert _parse({"books": books}, known=known).books[0].symbol == "B"


@pytest.mark.parametrize(
    "text,problem",
    [
        ('{"users": [], "users": []}', "users given more than once"),
        ('{"credit_limits": [{"limit_amount": NaN}]}', "NaN is not a number"),
        ("[]", "one JSON object"),
        ("{", "cannot be read"),
    ],
)
def test_unreadable_files(tmp_path, text, problem):
    path = tmp_path / "customer.json"
    path.write_text(text)
    with pytest.raises(CustomerFileError, match=problem):
        read_customer_file(str(path))


def test_a_file_can_come_from_standard_input(monkeypatch):
    monkeypatch.setattr("sys.stdin", io.StringIO('{"users": []}'))
    assert read_customer_file("-") == {"users": []}
