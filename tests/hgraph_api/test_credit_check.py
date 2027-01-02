"""The credit check through the API: orders that must be refused, and the settings that shape it."""

from datetime import date, datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from hg_oap.credit.credit_limit import CreditLimitType, CreditStatus, CreditUtilization
from hg_oap.parties.party import LegalEntity, PartyClassification
from hgraph_api.app import create_app
from hgraph_api.services.credit_rules import credit_rules_from_settings
from hgraph_oms.exposure import CreditRules
from hgraph_oms.products import DEMO_PRODUCTS
from hgraph_static_admin.credit_store import upsert_credit_utilization
from hgraph_static_admin.party_store import init_party_db, upsert_legal_entity
from tests.credit_lines import grant_credit

_TRADER = {"X-User-Id": "trader1"}
_LAPSED = date.today() - timedelta(days=2)
_SETTINGS = ("CREDIT_OVERRIDE_APPROVALS", "CREDIT_REFERENCE_PRICES", "CREDIT_MARKET_ORDER_BUFFER", "CREDIT_FX_RATES")


@pytest.fixture(autouse=True)
def default_settings(monkeypatch):
    for name in _SETTINGS:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture()
def db(tmp_path):
    """The credit store. ACME has 35m of a 50m limit left, reported two hours ago; NOLIMIT is known but has none."""
    path = str(tmp_path / "credit_data.db")
    grant_credit(path, "ACME", 50_000_000.0)
    _report(path, 15_000_000.0, as_of=datetime.now(timezone.utc) - timedelta(hours=2))
    parties = str(tmp_path / "party_data.db")
    init_party_db(parties)
    upsert_legal_entity(
        parties, LegalEntity(symbol="NOLIMIT", name="No Limit Ltd", classification=PartyClassification.SWAP_DEALER)
    )
    return path


@pytest.fixture()
def api(tmp_path, db):
    app = create_app()
    app.state.db_dir = str(tmp_path)
    with TestClient(app, headers=_TRADER) as client:
        yield client


def _report(db, utilized, *, as_of, counterparty="ACME", currency="USD"):
    upsert_credit_utilization(
        db,
        CreditUtilization(
            counterparty_symbol=counterparty,
            utilized_amount=utilized,
            utilization_currency=currency,
            as_of_timestamp=as_of.isoformat() if isinstance(as_of, datetime) else as_of,
        ),
    )


def _order(**overrides):
    return {
        "instrument": "Henry Hub Natural Gas",
        "side": "Buy",
        "quantity": "10000000",
        "unit": "MMBtu",
        "price": "3",
        "counterparty": "ACME",
        "delivery_period": "January 2027",
        "order_type": "Limit",
        **overrides,
    }


def _submit(api, headers=_TRADER, **overrides):
    return api.post("/api/v1/orders", json=_order(**overrides), headers=headers)


def _fill(api, order_id, quantity="10000000", price="3"):
    assert api.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"}).status_code == 200
    r = api.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": quantity, "price": price})
    assert r.status_code == 200


def _refused(response, *expected, status=422):
    assert response.status_code == status, response.text
    for text in expected:
        assert text in response.json()["detail"]


def _terms(**overrides) -> dict[str, str]:
    terms = {"instrument": "HH", "side": "Buy", "quantity": "1000000", "unit": "MMBtu", "price": "4"}
    return {**terms, "counterparty": "ACME", "delivery_period": "January 2028", **overrides}


def test_credit_can_be_seen_before_an_order_is_entered(api):
    found = api.get("/api/v1/credit/check", params=_terms(), headers={"X-User-Id": "sales1"})
    assert found.json() == {
        "counterparty": "ACME",
        "currency": "USD",
        "checked": True,
        "limit": 50_000_000,
        "used": 15_000_000,
        "order_value": 4_000_000,
        "left": 31_000_000,
        "problem": "",
    }
    assert api.get("/api/v1/orders").json() == []  # nothing was entered

    order_id = api.post("/api/v1/orders", json=_terms()).json()["order_id"]
    assert (
        api.get(f"/api/v1/credit/orders/{order_id}", headers={"X-User-Id": "sales1"}).json() == found.json()
    )  # it is not counted twice
    assert (
        api.get("/api/v1/credit/check", params=_terms(), headers={"X-User-Id": "sales1"}).json()["left"] == 27_000_000
    )


@pytest.mark.parametrize("changes", [{"quantity": "10000000"}, {"counterparty": "NOLIMIT"}, {"counterparty": "Acme"}])
def test_the_figures_give_the_reason_the_order_would_be_refused_for(api, changes):
    problem = api.get("/api/v1/credit/check", params=_terms(**changes), headers={"X-User-Id": "sales1"}).json()[
        "problem"
    ]
    assert problem
    assert api.post("/api/v1/orders", json=_terms(**changes)).json()["detail"] == problem


def test_figures_for_what_is_not_an_order(api):
    assert (
        api.get("/api/v1/credit/check", params=_terms(quantity="lots"), headers={"X-User-Id": "sales1"}).status_code
        == 400
    )
    assert api.get("/api/v1/credit/orders/ORD-NONE", headers={"X-User-Id": "sales1"}).status_code == 404


def test_credit_is_not_recycled_by_filling_orders(api):
    first = _submit(api)
    assert first.status_code == 201
    _fill(api, first.json()["order_id"])

    _refused(_submit(api), "Order exposure 30,000,000 USD would breach credit limit for ACME", "45,000,000 of")


def test_fills_stop_counting_once_the_credit_system_has_reported_them(api, db):
    _fill(api, _submit(api).json()["order_id"])

    # A newer report that covers the fill: 30m of 50m used, so 20m fits and 21m does not
    _report(db, 30_000_000.0, as_of=datetime.now(timezone.utc))
    _refused(_submit(api, quantity="7000000"), "30,000,000 of 50,000,000")
    assert _submit(api, quantity="6000000").status_code == 201


@pytest.mark.parametrize("as_of", [None, "yesterday", datetime.now(timezone.utc) + timedelta(days=1)])
def test_fills_keep_counting_if_the_report_has_no_believable_time(api, db, as_of):
    _fill(api, _submit(api).json()["order_id"])
    _report(db, 15_000_000.0, as_of=as_of)
    _refused(_submit(api), "45,000,000 of 50,000,000")


@pytest.mark.parametrize(
    "overrides,expected",
    [
        ({"order_type": "Market", "price": "", "quantity": "1000000000"}, "no reference price for a market order"),
        (
            {
                "instrument": "PJM Western Hub Power",
                "quantity": "1000",
                "unit": "MW",
                "price": "45",
                "delivery_period": "Cal 2027",
            },
            "Order exposure 394,200,000 USD",
        ),
        ({"counterparty": "acme"}, "Unknown counterparty 'acme'"),
        ({"counterparty": ""}, "A counterparty is required"),
        ({"counterparty": "NOLIMIT"}, "No credit limit is set for NOLIMIT"),
        ({"instrument": "TTF Natural Gas", "unit": "MWh"}, "no exchange rate is configured from EUR to USD"),
        ({"unit": "tons", "quantity": "10"}, "unit 'tons' cannot be used"),
    ],
)
def test_order_that_must_be_refused(api, overrides, expected):
    _refused(_submit(api, **overrides), expected)
    (order,) = api.get("/api/v1/orders").json()
    assert order["status"] == "Rejected"


@pytest.mark.parametrize(
    "limits,expected",
    [
        ([{"expiry_date": _LAPSED}], "expired on"),
        ([{"status": CreditStatus.SUSPENDED}], "not active (status: Suspended)"),
        ([{"effective_date": date.today() + timedelta(days=2)}], "does not start until"),
        ([{"limit_type": CreditLimitType.CLEARED}], "No credit limit is set"),
        # Every applicable limit must be in force...
        ([{"limit_type": CreditLimitType.TOTAL, "expiry_date": _LAPSED}, {}], "expired on"),
        ([{"limit_type": CreditLimitType.TOTAL}, {"status": CreditStatus.SUSPENDED}], "not active"),
        # ...and then the Total limit sets the amount
        ([{"limit_type": CreditLimitType.TOTAL, "amount": 29_999_999.0}, {}], "29,999,999"),
        ([{"limit_type": CreditLimitType.TOTAL}, {"amount": 1.0}], ""),
        ([{"limit_type": CreditLimitType.CLEARED, "expiry_date": _LAPSED}, {}], ""),
    ],
)
def test_which_limit_applies(api, db, limits, expected):
    for limit in limits:
        grant_credit(db, "GLOBEX", **limit)
    response = _submit(api, counterparty="GLOBEX")
    if expected:
        _refused(response, expected)
    else:
        assert response.status_code == 201


def test_utilisation_without_a_limit_is_not_a_limit(api, db):
    _report(db, 0.0, as_of=None, counterparty="NOLIMIT")
    _refused(_submit(api, counterparty="NOLIMIT"), "No credit limit is set")


def test_credit_is_checked_again_when_the_order_is_accepted(api, db):
    order_id = _submit(api).json()["order_id"]
    grant_credit(db, "ACME", status=CreditStatus.SUSPENDED)
    _refused(api.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"}), "not active (status: Suspended)")
    assert api.get(f"/api/v1/orders/{order_id}").json()["status"] == "Pending"


# ---------- settings ----------


def test_default_settings():
    assert credit_rules_from_settings() == CreditRules(products=DEMO_PRODUCTS)


def test_settings_reach_the_check(tmp_path, db, monkeypatch):
    monkeypatch.setenv("CREDIT_REFERENCE_PRICES", "Henry Hub Natural Gas=4; TTF Natural Gas = 30")
    monkeypatch.setenv("CREDIT_MARKET_ORDER_BUFFER", "0.25")
    monkeypatch.setenv("CREDIT_FX_RATES", "eur/usd=1.10")
    app = create_app()
    app.state.db_dir = str(tmp_path)
    market = {"order_type": "Market", "price": ""}
    with TestClient(app, headers=_TRADER) as api:
        _refused(_submit(api, **market), "Order exposure 50,000,000 USD")
        ttf = {"instrument": "TTF Natural Gas", "unit": "MWh", "quantity": "1000000"}
        _refused(_submit(api, **ttf, **market), "Order exposure 41,250,000 USD")


@pytest.mark.parametrize(
    "name,value",
    [
        ("CREDIT_OVERRIDE_APPROVALS", "compliance,ceo"),
        ("CREDIT_OVERRIDE_APPROVALS", "credit,credit"),
        ("CREDIT_REFERENCE_PRICES", "Henry Hub Natural Gas"),
        ("CREDIT_REFERENCE_PRICES", "Henry Hub Natural Gas=cheap"),
        ("CREDIT_REFERENCE_PRICES", "Henry Hub Natural Gas=0"),
        ("CREDIT_REFERENCE_PRICES", "Hennry Hub=4"),
        ("CREDIT_MARKET_ORDER_BUFFER", "-0.1"),
        ("CREDIT_FX_RATES", "EURUSD=1.1"),
        ("CREDIT_FX_RATES", "EUR/USD=nan"),
    ],
)
def test_bad_setting_stops_the_app_starting(monkeypatch, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(RuntimeError, match=name):
        create_app()
