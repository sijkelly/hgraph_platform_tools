"""The credit check through the API: orders that must be refused, and the settings that shape it."""

import json
from datetime import date, datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from hg_oap.credit.credit_limit import CreditLimitType, CreditStatus, CreditUtilization
from hg_oap.parties.party import LegalEntity, PartyClassification
from hgraph_api.app import create_app
from hgraph_api.services.credit_rules import credit_rules_from_settings
from hgraph_oms.exposure import CreditRules
from hgraph_static_admin.credit_store import upsert_credit_utilization
from hgraph_static_admin.party_store import init_party_db, upsert_legal_entity
from tests.credit_lines import grant_credit

_AGENT = {"X-User-Id": "ai-agent"}
_TRADER = {"X-User-Id": "trader1"}
_MANAGER = {"X-User-Id": "manager1"}
_LAPSED = date.today() - timedelta(days=2)
_SETTINGS = ("CREDIT_REQUIRE_LIMIT", "CREDIT_REFERENCE_PRICES", "CREDIT_MARKET_ORDER_BUFFER", "CREDIT_FX_RATES")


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
def api(tmp_path, db, monkeypatch):
    monkeypatch.setattr(
        "hgraph_entitlements.example_code.get_user_role",
        lambda conn, user_id: {"trader1": "Trader", "manager1": "Trading Manager"}.get(user_id),
    )
    monkeypatch.setenv("ENTITLEMENTS_DB_PATH", str(tmp_path / "entitlements.db"))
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
        ({"unit": "lots", "quantity": "10"}, "unit 'lots' cannot be used"),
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


# ---------- the override ----------


def test_only_a_trading_manager_can_override_a_missing_limit(api):
    override = {"counterparty": "NOLIMIT", "credit_override_reason": "Approved by credit, ticket 42"}
    _refused(_submit(api, **override), "User 'trader1' lacks permission 'override_credit'", status=403)

    accepted = _submit(api, headers=_MANAGER, **override)
    assert (accepted.status_code, accepted.json()["created_by"]) == (201, "manager1")

    # Growing the order needs the override again; shrinking it does not
    url = f"/api/v1/orders/{accepted.json()['order_id']}"
    _refused(api.patch(url, json={"quantity": "20000000"}, headers=_MANAGER), "No credit limit is set")
    grown = {"quantity": "20000000", "credit_override_reason": "Approved again"}
    assert api.patch(url, json=grown, headers=_MANAGER).status_code == 200
    assert api.patch(url, json={"quantity": "5000000"}).status_code == 200


def test_override_does_not_lift_a_limit_or_admit_an_unknown_counterparty(api):
    reason = {"credit_override_reason": "Approved by phone"}
    _refused(_submit(api, headers=_MANAGER, quantity="20000000", **reason), "would breach credit limit")
    _refused(_submit(api, headers=_MANAGER, counterparty="nolimit", **reason), "Unknown counterparty")


def test_override_reason_is_in_the_event_log(api, tmp_path):
    from hgraph_oms.event_log import read_events

    _submit(api, headers=_MANAGER, counterparty="NOLIMIT", credit_override_reason="Approved, ticket 42")
    (event,) = read_events(str(tmp_path / "order_events.db"))
    assert (event.accepted, event.message.credit_override_reason) == (True, "Approved, ticket 42")


def test_a_proposal_cannot_carry_an_override_but_the_person_confirming_can_give_one(api):
    draft = _order(counterparty="NOLIMIT", credit_override_reason="Trust me", rationale="client asked")

    def propose():
        proposal = api.post("/api/v1/proposals", json=draft, headers=_AGENT)
        assert "Trust me" not in json.dumps(proposal.json())
        return f"/api/v1/proposals/{proposal.json()['proposal_id']}/confirm"

    _refused(api.post(propose(), headers=_MANAGER), "No credit limit is set for NOLIMIT")
    body = {"credit_override_reason": "Approved, ticket 42"}
    assert api.post(propose(), json=body, headers=_MANAGER).status_code == 201


# ---------- settings ----------


def test_default_settings():
    assert credit_rules_from_settings() == CreditRules()


def test_settings_reach_the_check(tmp_path, db, monkeypatch):
    monkeypatch.setenv("CREDIT_REQUIRE_LIMIT", "false")
    monkeypatch.setenv("CREDIT_REFERENCE_PRICES", "Henry Hub Natural Gas=4; TTF Natural Gas = 30")
    monkeypatch.setenv("CREDIT_MARKET_ORDER_BUFFER", "0.25")
    monkeypatch.setenv("CREDIT_FX_RATES", "eur/usd=1.10")
    app = create_app()
    app.state.db_dir = str(tmp_path)
    market = {"order_type": "Market", "price": ""}
    with TestClient(app, headers=_TRADER) as api:
        assert _submit(api, counterparty="NOLIMIT", quantity="999999999").status_code == 201
        _refused(_submit(api, counterparty="acme"), "Unknown counterparty")
        _refused(_submit(api, **market), "Order exposure 50,000,000 USD")
        ttf = {"instrument": "TTF Natural Gas", "unit": "MWh", "quantity": "1000000"}
        _refused(_submit(api, **ttf, **market), "Order exposure 41,250,000 USD")


@pytest.mark.parametrize(
    "name,value",
    [
        ("CREDIT_REQUIRE_LIMIT", "maybe"),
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
