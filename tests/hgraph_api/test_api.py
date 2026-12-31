"""Tests for the hgraph OMS API endpoints."""

import json
from datetime import date

import pytest
from fastapi.testclient import TestClient

from hg_oap.credit.credit_limit import (
    CreditLimit,
    CreditLimitType,
    CreditStatus,
    CreditUtilization,
)
from hg_oap.parties.party import LegalEntity, PartyClassification
from hg_oap.parties.agreement import MasterAgreement, MasterAgreementType
from hg_oap.parties.relationship import ClearingStatus, TradingRelationship
from hg_oap.portfolio.portfolio_info import (
    BookInfo,
    BookType,
    PortfolioInfo,
    PortfolioStatus,
    PortfolioType,
)

from hgraph_api.services.language_model import ModelUnavailableError
from hgraph_api.app import create_app
from hgraph_oms.trade_replies import TradeReply
from tests.credit_lines import grant_credit
from hgraph_oms.exposure import CreditRules
from hgraph_static_admin.credit_store import (
    init_credit_db,
    upsert_credit_limit,
    upsert_credit_utilization,
)
from hgraph_static_admin.party_store import (
    init_party_db,
    upsert_legal_entity,
    upsert_trading_relationship,
)
from hgraph_static_admin.portfolio_store import (
    init_portfolio_db,
    upsert_book,
    upsert_portfolio,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def db_dir(tmp_path):
    """Create and initialise all databases in a temp directory."""
    credit_db = str(tmp_path / "credit_data.db")
    party_db = str(tmp_path / "party_data.db")
    portfolio_db = str(tmp_path / "portfolio_data.db")
    init_credit_db(credit_db)
    init_party_db(party_db)
    init_portfolio_db(portfolio_db)
    return str(tmp_path)


@pytest.fixture()
def client(db_dir, empty_client):
    """A TestClient whose default counterparty, ACME, has a credit limit."""
    grant_credit(f"{db_dir}/credit_data.db")
    return empty_client


@pytest.fixture()
def empty_client(db_dir):
    """Create a FastAPI TestClient with empty databases in the temp dir."""
    app = create_app()
    app.state.db_dir = db_dir
    app.state.credit_rules = CreditRules(reference_prices=(("Henry Hub Natural Gas", 3.5),))  # for market orders
    # The context manager starts the order engine, and stops its thread at the end
    with TestClient(app, headers={"X-User-Id": "test-user"}) as test_client:
        yield test_client


@pytest.fixture()
def seeded_credit_db(db_dir):
    """Seed credit database with test data."""
    import os

    db = os.path.join(db_dir, "credit_data.db")
    upsert_credit_limit(
        db,
        CreditLimit(
            counterparty_symbol="ACME",
            limit_type=CreditLimitType.BILATERAL,
            limit_amount=50_000_000.0,
            limit_currency="USD",
            effective_date=date(2025, 1, 1),
            expiry_date=date(2099, 1, 1),
            status=CreditStatus.ACTIVE,
            approved_by="Credit Committee",
            last_review_date=date(2025, 6, 15),
        ),
    )
    upsert_credit_limit(
        db,
        CreditLimit(
            counterparty_symbol="ACME",
            limit_type=CreditLimitType.CLEARED,
            limit_amount=100_000_000.0,
        ),
    )
    upsert_credit_limit(
        db,
        CreditLimit(
            counterparty_symbol="BIGCO",
            limit_type=CreditLimitType.TOTAL,
            limit_amount=200_000_000.0,
        ),
    )
    upsert_credit_utilization(
        db,
        CreditUtilization(
            counterparty_symbol="ACME",
            utilized_amount=15_000_000.0,
            limit_amount=50_000_000.0,
            available_amount=35_000_000.0,
            utilization_percentage=30.0,
            as_of_timestamp="2025-07-01T14:30:00+00:00",
        ),
    )
    return db_dir


@pytest.fixture()
def seeded_party_db(db_dir):
    """Seed party database with test data."""
    import os

    db = os.path.join(db_dir, "party_data.db")
    dealer = LegalEntity(
        symbol="HGDEALER",
        name="HGraph Dealer Corp",
        classification=PartyClassification.SWAP_DEALER,
        lei="529900HGDEALER00LEI",
        jurisdiction="US",
    )
    counterparty = LegalEntity(
        symbol="ACME",
        name="ACME Energy Corp",
        classification=PartyClassification.NON_FINANCIAL_END_USER,
        lei="529900ACMEENERGY0LEI",
        jurisdiction="US",
    )
    upsert_legal_entity(db, dealer)
    upsert_legal_entity(db, counterparty)

    relationship = TradingRelationship(
        internal_party=dealer,
        external_party=counterparty,
        clearing_status=ClearingStatus.BILATERAL,
        isda=MasterAgreement(
            agreement_type=MasterAgreementType.ISDA,
            version="2002",
            credit_support_annex=True,
            governing_law="New York",
        ),
        dropcopy_enabled=False,
        internal_portfolio="GAS-BOOK-1",
    )
    upsert_trading_relationship(db, relationship)
    return db_dir


@pytest.fixture()
def seeded_portfolio_db(db_dir):
    """Seed portfolio database with test data."""
    import os

    db = os.path.join(db_dir, "portfolio_data.db")
    upsert_portfolio(
        db,
        PortfolioInfo(
            symbol="GAS-TRADING",
            name="Gas Trading Portfolio",
            portfolio_type=PortfolioType.TRADING,
            owner="Gas Desk",
            base_currency="USD",
            legal_entity_symbol="HGDEALER",
            status=PortfolioStatus.ACTIVE,
        ),
    )
    upsert_book(
        db,
        BookInfo(
            symbol="GAS-BOOK-1",
            name="Gas Trading Book 1",
            book_type=BookType.TRADING,
            owner="Gas Desk",
            base_currency="USD",
            portfolio_symbol="GAS-TRADING",
            status=PortfolioStatus.ACTIVE,
        ),
    )
    return db_dir


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------


def test_health(client):
    client.get("/api/v1/orders")  # starts the order engine
    r = client.get("/api/v1/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "checks": {"order_engine": "ok", "database": "ok"}}


# ---------------------------------------------------------------------------
# Credit endpoints
# ---------------------------------------------------------------------------


def test_credit_limits_empty(empty_client):
    r = empty_client.get("/api/v1/credit/limits")
    assert r.status_code == 200
    assert r.json() == []


def test_credit_limits_all(client, seeded_credit_db):
    r = client.get("/api/v1/credit/limits")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 3
    symbols = {(d["counterparty_symbol"], d["limit_type"]) for d in data}
    assert ("ACME", "Bilateral") in symbols
    assert ("ACME", "Cleared") in symbols
    assert ("BIGCO", "Total") in symbols


def test_credit_limits_by_counterparty(client, seeded_credit_db):
    r = client.get("/api/v1/credit/limits", params={"counterparty": "ACME"})
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 2
    assert all(d["counterparty_symbol"] == "ACME" for d in data)


def test_credit_limits_by_counterparty_empty(client, seeded_credit_db):
    r = client.get("/api/v1/credit/limits", params={"counterparty": "NONEXISTENT"})
    assert r.status_code == 200
    assert r.json() == []


def test_credit_limit_detail(client, seeded_credit_db):
    r = client.get("/api/v1/credit/limits/ACME/Bilateral")
    assert r.status_code == 200
    data = r.json()
    assert data["counterparty_symbol"] == "ACME"
    assert data["limit_type"] == "Bilateral"
    assert data["limit_amount"] == 50_000_000.0
    assert data["effective_date"] == "2025-01-01"
    assert data["approved_by"] == "Credit Committee"
    assert data["status"] == "Active"


def test_credit_limit_detail_not_found(client, seeded_credit_db):
    r = client.get("/api/v1/credit/limits/NONEXISTENT/Bilateral")
    assert r.status_code == 404


def test_credit_utilizations_all(client, seeded_credit_db):
    r = client.get("/api/v1/credit/utilizations")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 1
    assert data[0]["counterparty_symbol"] == "ACME"
    assert data[0]["utilization_percentage"] == 30.0


def test_credit_utilization_detail(client, seeded_credit_db):
    r = client.get("/api/v1/credit/utilizations/ACME")
    assert r.status_code == 200
    data = r.json()
    assert data["utilized_amount"] == 15_000_000.0
    assert data["available_amount"] == 35_000_000.0
    assert data["as_of_timestamp"] == "2025-07-01T14:30:00+00:00"


def test_credit_utilization_not_found(client, seeded_credit_db):
    r = client.get("/api/v1/credit/utilizations/NONEXISTENT")
    assert r.status_code == 404


# ---------------------------------------------------------------------------
# Party endpoints
# ---------------------------------------------------------------------------


def test_entities_empty(client):
    r = client.get("/api/v1/parties/entities")
    assert r.status_code == 200
    assert r.json() == []


def test_entities_all(client, seeded_party_db):
    r = client.get("/api/v1/parties/entities")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 2
    symbols = {d["symbol"] for d in data}
    assert symbols == {"HGDEALER", "ACME"}


def test_entity_detail(client, seeded_party_db):
    r = client.get("/api/v1/parties/entities/ACME")
    assert r.status_code == 200
    data = r.json()
    assert data["name"] == "ACME Energy Corp"
    assert data["classification"] == "NFEU"
    assert data["lei"] == "529900ACMEENERGY0LEI"


def test_entity_not_found(client, seeded_party_db):
    r = client.get("/api/v1/parties/entities/NONEXISTENT")
    assert r.status_code == 404


def test_relationships_all(client, seeded_party_db):
    r = client.get("/api/v1/parties/relationships")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 1
    rel = data[0]
    assert rel["internal_party_symbol"] == "HGDEALER"
    assert rel["external_party_symbol"] == "ACME"
    assert rel["clearing_status"] == "Bilateral"
    assert rel["isda"] is not None
    assert rel["isda"]["version"] == "2002"
    assert rel["isda"]["credit_support_annex"] is True
    assert rel["isda"]["governing_law"] == "New York"


def test_relationship_detail(client, seeded_party_db):
    r = client.get("/api/v1/parties/relationships/HGDEALER/ACME")
    assert r.status_code == 200
    data = r.json()
    assert data["internal_party_symbol"] == "HGDEALER"
    assert data["internal_portfolio"] == "GAS-BOOK-1"


def test_relationship_not_found(client, seeded_party_db):
    r = client.get("/api/v1/parties/relationships/X/Y")
    assert r.status_code == 404


# ---------------------------------------------------------------------------
# Portfolio endpoints
# ---------------------------------------------------------------------------


def test_portfolios_empty(client):
    r = client.get("/api/v1/portfolios")
    assert r.status_code == 200
    assert r.json() == []


def test_portfolios_all(client, seeded_portfolio_db):
    r = client.get("/api/v1/portfolios")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 1
    assert data[0]["symbol"] == "GAS-TRADING"
    assert data[0]["portfolio_type"] == "Trading"
    assert data[0]["status"] == "Active"


def test_portfolio_detail(client, seeded_portfolio_db):
    r = client.get("/api/v1/portfolios/GAS-TRADING")
    assert r.status_code == 200
    data = r.json()
    assert data["name"] == "Gas Trading Portfolio"
    assert data["owner"] == "Gas Desk"
    assert data["legal_entity_symbol"] == "HGDEALER"


def test_portfolio_not_found(client, seeded_portfolio_db):
    r = client.get("/api/v1/portfolios/NONEXISTENT")
    assert r.status_code == 404


def test_books_empty(client):
    r = client.get("/api/v1/books")
    assert r.status_code == 200
    assert r.json() == []


def test_books_all(client, seeded_portfolio_db):
    r = client.get("/api/v1/books")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 1
    assert data[0]["symbol"] == "GAS-BOOK-1"
    assert data[0]["book_type"] == "Trading"


def test_book_detail(client, seeded_portfolio_db):
    r = client.get("/api/v1/books/GAS-BOOK-1")
    assert r.status_code == 200
    data = r.json()
    assert data["name"] == "Gas Trading Book 1"
    assert data["portfolio_symbol"] == "GAS-TRADING"


def test_book_not_found(client, seeded_portfolio_db):
    r = client.get("/api/v1/books/NONEXISTENT")
    assert r.status_code == 404


# ---------------------------------------------------------------------------
# Entitlements endpoints
# ---------------------------------------------------------------------------


def test_list_roles(client):
    r = client.get("/api/v1/entitlements/")
    assert r.status_code == 200
    data = r.json()
    assert "roles" in data
    assert isinstance(data["roles"], dict)


def test_entitlements_user_not_found(client):
    r = client.get("/api/v1/entitlements/nonexistent_user")
    assert r.status_code == 404


def test_check_permission_user_not_found(client):
    r = client.get("/api/v1/entitlements/nonexistent_user/check/execute_trade")
    assert r.status_code == 200
    data = r.json()
    assert data["allowed"] is False


# ---------------------------------------------------------------------------
# NLP order parsing endpoints (Phase 1c)
# ---------------------------------------------------------------------------


def test_parse_nlp_empty_text(client):
    r = client.post("/api/v1/orders/parse-nlp", json={"text": ""})
    assert r.status_code == 400
    assert "empty" in r.json()["detail"].lower()


def test_parse_nlp_whitespace_text(client):
    r = client.post("/api/v1/orders/parse-nlp", json={"text": "   "})
    assert r.status_code == 400


class _FakeModel:
    """Stands in for whichever AI model is set up: returns a canned reply and records the request."""

    name = "fake"

    def __init__(self, reply=None, problem="", error=None):
        self.requests = []
        self._reply, self._problem, self._error = reply or {}, problem, error

    def complete_json(self, system, prompt, schema):
        from hgraph_api.services.language_model import ModelReply

        self.requests.append((system, prompt, schema))
        if self._error:
            raise self._error
        full = {**{name: None for name in schema["required"]}, **self._reply}
        return ModelReply(text=json.dumps(full), problem=self._problem)


def _field(value, confidence=0.9):
    return {"value": value, "confidence": confidence}


_PARSED_ORDER = {
    "instrument": _field("Henry Hub Natural Gas", 0.95),
    "side": _field("Buy", 1.0),
    "quantity": _field("50000"),
    "unit": _field("MMBtu"),
    "price": _field("3.45", 0.95),
    "counterparty": _field("ACME", 0.8),
    "delivery_period": _field("January 2027"),
    "order_type": _field("Limit", 1.0),
}


def _use_fake_model(monkeypatch, **kwargs) -> _FakeModel:
    fake = _FakeModel(**kwargs)
    monkeypatch.setenv("AI_PROVIDER", "openai-compatible")
    monkeypatch.setattr("hgraph_api.services.nlp_order_parser.configured_model", lambda: fake)
    return fake


def test_parse_nlp_success(client, monkeypatch):
    _use_fake_model(monkeypatch, reply=_PARSED_ORDER)

    r = client.post(
        "/api/v1/orders/parse-nlp",
        json={"text": "Buy 50k MMBtu Henry Hub gas Jan 27 at 3.45 with ACME if you can"},
    )
    assert r.status_code == 200
    data = r.json()
    assert data["instrument"] == {"value": "Henry Hub Natural Gas", "confidence": 0.95}
    assert data["side"]["value"] == "Buy"
    assert data["quantity"]["value"] == "50000"
    assert data["portfolio"] is None  # not mentioned in the text
    assert data["warnings"] == []
    assert data["raw_text"] == "Buy 50k MMBtu Henry Hub gas Jan 27 at 3.45 with ACME if you can"
    assert client.get("/api/v1/orders").json() == []  # parsing never submits anything


def test_parse_nlp_gives_the_model_the_schema_and_reference_data(client, monkeypatch, seeded_party_db):
    from hgraph_api.services.nlp_order_parser import OUTPUT_SCHEMA

    fake = _use_fake_model(monkeypatch, reply=_PARSED_ORDER)

    client.post("/api/v1/orders/parse-nlp", json={"text": "sell 10 lots", "context": "counterparty is BIGCO"})

    ((system, prompt, schema),) = fake.requests
    assert schema == OUTPUT_SCHEMA
    assert "Henry Hub Natural Gas" in system  # products the desk can book
    assert "counterparty is BIGCO" in prompt
    assert "sell 10 lots" in prompt
    assert "Known counterparties: " in prompt and "ACME" in prompt
    assert "Today's date: " in prompt


def test_parse_nlp_warns_about_what_would_not_submit_or_book(client, monkeypatch):
    reply = {
        "instrument": _field("Unobtainium"),
        "side": _field("Buy"),
        "quantity": _field("lots"),
        "delivery_period": _field("next winter"),
        "order_type": _field("Limit"),
        "notes": "Quantity was not given as a number",
    }
    _use_fake_model(monkeypatch, reply=reply)

    data = client.post("/api/v1/orders/parse-nlp", json={"text": "buy lots of unobtainium next winter"}).json()

    warnings = " | ".join(data["warnings"])
    assert "Unobtainium' is not in the product reference data" in warnings
    assert "Quantity must be a number" in warnings
    assert "Delivery period 'next winter' is not understood" in warnings
    assert "No counterparty was found" in warnings
    assert "A Limit order needs a price" in warnings
    assert data["notes"] == "Quantity was not given as a number"


@pytest.mark.parametrize(
    "fake_kwargs,expected",
    [
        ({"problem": "The model declined to answer"}, "declined"),
        ({"error": ModelUnavailableError("The AI model is unavailable")}, "unavailable"),
        ({"reply": {"side": "Buy"}}, "could not be read"),
    ],
)
def test_parse_nlp_falls_back_to_the_rules_when_the_model_fails(client, monkeypatch, fake_kwargs, expected):
    _use_fake_model(monkeypatch, **fake_kwargs)

    data = client.post("/api/v1/orders/parse-nlp", json={"text": "Buy 50k HH basis Feb 27"}).json()
    assert data["quantity"]["value"] == "50000"
    assert data["quantity"]["confidence"] < 0.7
    assert any(warning.startswith("Read without AI") and expected in warning for warning in data["warnings"])


def test_parse_nlp_with_no_model_set_up(client, monkeypatch):
    monkeypatch.delenv("AI_PROVIDER", raising=False)
    data = client.post("/api/v1/orders/parse-nlp", json={"text": "Buy 50k HH basis Feb 27"}).json()
    assert data["instrument"]["value"] == "Henry Hub Natural Gas"
    assert "Not understood: basis" in data["warnings"]


def test_parse_nlp_does_not_ask_the_model_about_a_plain_order(client, monkeypatch, seeded_party_db):
    fake = _use_fake_model(monkeypatch, reply=_PARSED_ORDER)

    data = client.post("/api/v1/orders/parse-nlp", json={"text": "sell 50k HH Feb 2035 @ 3.42 to ACME"}).json()

    assert fake.requests == []
    assert {name: data[name]["value"] for name in ("side", "quantity", "price", "counterparty", "delivery_period")} == {
        "side": "Sell",
        "quantity": "50000",
        "price": "3.42",
        "counterparty": "ACME",
        "delivery_period": "February 2035",
    }
    assert data["warnings"] == []
    assert client.get("/api/v1/orders").json() == []


# ---------------------------------------------------------------------------
# Order proposals: drafted by an agent, confirmed by a person
# ---------------------------------------------------------------------------

_AGENT = {"X-User-Id": "ai-agent"}
_TRADER = {"X-User-Id": "trader1"}


def _propose(client, **overrides):
    payload = _create_order_payload(
        counterparty="ACME",
        source_text="pls buy 50k HH Jan at 3.45 w/ ACME",
        rationale="Read HH as Henry Hub; Jan as January 2026",
        **overrides,
    )
    return client.post("/api/v1/proposals", json=payload, headers=_AGENT)


def test_proposal_does_not_touch_the_order_book(client):
    r = _propose(client)

    assert r.status_code == 201
    proposal = r.json()
    assert proposal["proposal_id"].startswith("PRP-")
    assert (proposal["status"], proposal["proposed_by"], proposal["order_id"]) == ("Proposed", "ai-agent", "")
    assert proposal["order"]["instrument"] == "Henry Hub Natural Gas"
    assert proposal["source_text"] == "pls buy 50k HH Jan at 3.45 w/ ACME"
    assert client.get("/api/v1/orders").json() == []
    assert client.get(f"/api/v1/proposals/{proposal['proposal_id']}").json() == proposal


def test_malformed_proposal_is_refused(client):
    r = _propose(client, quantity="lots")
    assert r.status_code == 400
    assert client.get("/api/v1/proposals").json() == []


def test_confirming_a_proposal_submits_the_order_as_the_confirming_user(client):
    proposal_id = _propose(client).json()["proposal_id"]

    r = client.post(f"/api/v1/proposals/{proposal_id}/confirm", headers=_TRADER)

    assert r.status_code == 201
    order = r.json()
    assert (order["status"], order["created_by"], order["counterparty"]) == ("Pending", "trader1", "ACME")
    proposal = client.get(f"/api/v1/proposals/{proposal_id}").json()
    assert (proposal["status"], proposal["decided_by"], proposal["order_id"]) == (
        "Confirmed",
        "trader1",
        order["order_id"],
    )
    assert [o["order_id"] for o in client.get("/api/v1/orders").json()] == [order["order_id"]]


def _confirm_as(client, proposal, headers=_TRADER, **changes):
    body = {"order": {**proposal["order"], **changes}}
    return client.post(f"/api/v1/proposals/{proposal['proposal_id']}/confirm", json=body, headers=headers)


def test_a_person_can_change_the_terms_as_they_confirm(client):
    draft = _propose(client).json()
    assert draft["confirmed_order"] is None

    order = _confirm_as(client, draft, price="3.5", side="Sell").json()

    assert (order["side"], order["price"], order["created_by"]) == ("Sell", "3.5", "trader1")
    decided = client.get(f"/api/v1/proposals/{draft['proposal_id']}").json()
    assert decided["order"] == draft["order"]  # what the agent drafted stays on record
    assert decided["confirmed_order"] == {**draft["order"], "price": "3.5", "side": "Sell"}


def test_confirming_with_the_same_terms_is_not_a_change(client):
    draft = _propose(client).json()
    assert _confirm_as(client, draft).status_code == 201
    assert client.get(f"/api/v1/proposals/{draft['proposal_id']}").json()["confirmed_order"] is None


def test_changed_terms_that_cannot_be_ordered_leave_the_proposal_open(client):
    draft = _propose(client).json()
    assert _confirm_as(client, draft, quantity="lots").status_code == 400
    assert client.get(f"/api/v1/proposals/{draft['proposal_id']}").json() == draft
    assert client.get("/api/v1/orders").json() == []


def test_changing_the_terms_does_not_let_an_author_or_agent_confirm(client):
    draft = _propose(client).json()
    for agent in ("ai-agent", "ai-agent-2"):
        assert _confirm_as(client, draft, headers={"X-User-Id": agent}, price="3.5").status_code == 403
    assert client.get("/api/v1/orders").json() == []


def test_changed_terms_still_go_through_the_credit_check(client, seeded_credit_db):
    draft = _propose(client).json()
    assert _confirm_as(client, draft, quantity="20000000", price="2.0").status_code == 422
    decided = client.get(f"/api/v1/proposals/{draft['proposal_id']}").json()
    assert (decided["status"], decided["confirmed_order"]["quantity"]) == ("Confirmed", "20000000")


def test_author_cannot_confirm_their_own_proposal(client):
    drafted = client.post("/api/v1/proposals", json=_create_order_payload(counterparty="ACME"), headers=_TRADER)
    proposal_id = drafted.json()["proposal_id"]

    r = client.post(f"/api/v1/proposals/{proposal_id}/confirm", headers=_TRADER)

    assert r.status_code == 403
    assert "someone other than its author" in r.json()["detail"]
    assert client.get(f"/api/v1/proposals/{proposal_id}").json()["status"] == "Proposed"
    assert client.get("/api/v1/orders").json() == []


def test_proposal_can_only_be_decided_once(client):
    proposal_id = _propose(client).json()["proposal_id"]
    assert client.post(f"/api/v1/proposals/{proposal_id}/confirm", headers=_TRADER).status_code == 201

    assert client.post(f"/api/v1/proposals/{proposal_id}/confirm", headers=_TRADER).status_code == 409
    assert client.post(f"/api/v1/proposals/{proposal_id}/dismiss", headers=_TRADER).status_code == 409
    assert len(client.get("/api/v1/orders").json()) == 1
    assert client.post("/api/v1/proposals/PRP-NONE/confirm", headers=_TRADER).status_code == 404


def test_dismissed_proposal_submits_nothing(client):
    proposal_id = _propose(client).json()["proposal_id"]

    r = client.post(f"/api/v1/proposals/{proposal_id}/dismiss", json={"reason": "client withdrew"}, headers=_TRADER)

    assert r.status_code == 200
    assert (r.json()["status"], r.json()["decided_by"], r.json()["reason"]) == (
        "Dismissed",
        "trader1",
        "client withdrew",
    )
    assert client.get("/api/v1/orders").json() == []
    assert [p["proposal_id"] for p in client.get("/api/v1/proposals", params={"status": "Dismissed"}).json()] == [
        proposal_id
    ]
    assert client.get("/api/v1/proposals", params={"status": "Proposed"}).json() == []


def test_confirmed_proposal_still_goes_through_the_credit_check(client, seeded_credit_db):
    """ACME has 35M of headroom; a 40M proposal is confirmed by a person but refused by the engine."""
    proposal_id = _propose(client, quantity="20000000", price="2.0").json()["proposal_id"]

    r = client.post(f"/api/v1/proposals/{proposal_id}/confirm", headers=_TRADER)

    assert r.status_code == 422
    proposal = client.get(f"/api/v1/proposals/{proposal_id}").json()
    assert proposal["status"] == "Confirmed"
    rejected = client.get(f"/api/v1/orders/{proposal['order_id']}").json()
    assert rejected["status"] == "Rejected"
    assert "would breach credit limit" in rejected["reason"]


def test_proposal_stays_open_if_the_order_could_not_be_submitted_at_all(client, monkeypatch):
    proposal_id = _propose(client).json()["proposal_id"]

    def _boom(db_path, counterparty_symbol):
        raise RuntimeError("disk I/O error")

    monkeypatch.setattr("hgraph_static_admin.credit_store.get_credit_utilization", _boom)
    assert client.post(f"/api/v1/proposals/{proposal_id}/confirm", headers=_TRADER).status_code == 503
    assert client.get(f"/api/v1/proposals/{proposal_id}").json()["status"] == "Proposed"

    monkeypatch.undo()
    assert client.post(f"/api/v1/proposals/{proposal_id}/confirm", headers=_TRADER).status_code == 201


# ---------------------------------------------------------------------------
# WebSocket credit endpoint (Phase 1b)
# ---------------------------------------------------------------------------


def test_websocket_credit_initial_snapshot(client, seeded_credit_db):
    """Test that connecting to /ws/credit sends initial limit and utilization snapshots."""
    with client.websocket_connect("/ws/credit") as ws:
        # First message should be limits
        msg1 = json.loads(ws.receive_text())
        assert msg1["type"] == "credit.limits"
        assert len(msg1["data"]) == 3

        # Second message should be utilizations
        msg2 = json.loads(ws.receive_text())
        assert msg2["type"] == "credit.utilizations"
        assert len(msg2["data"]) == 1
        assert msg2["data"][0]["counterparty_symbol"] == "ACME"

        # Tell the server to close the loop cleanly
        ws.send_text("close")


def test_websocket_credit_empty_db(empty_client):
    """Test WebSocket with empty database sends empty snapshots."""
    with empty_client.websocket_connect("/ws/credit") as ws:
        msg1 = json.loads(ws.receive_text())
        assert msg1["type"] == "credit.limits"
        assert msg1["data"] == []

        msg2 = json.loads(ws.receive_text())
        assert msg2["type"] == "credit.utilizations"
        assert msg2["data"] == []

        ws.send_text("close")


# ---------------------------------------------------------------------------
# Order CRUD endpoints
# ---------------------------------------------------------------------------


def _create_order_payload(**overrides):
    """Build a valid CreateOrderRequest payload with sensible defaults."""
    payload = {
        "instrument": "Henry Hub Natural Gas",
        "side": "Buy",
        "quantity": "50000",
        "unit": "MMBtu",
        "price": "3.45",
        "counterparty": "ACME",
        "delivery_period": "January 2026",
        "order_type": "Limit",
        "portfolio": "GAS-TRADING",
        "book": "GAS-BOOK-1",
    }
    payload.update(overrides)
    return payload


def test_create_order(client):
    r = client.post("/api/v1/orders", json=_create_order_payload())
    assert r.status_code == 201
    data = r.json()
    assert data["instrument"] == "Henry Hub Natural Gas"
    assert data["side"] == "Buy"
    assert data["quantity"] == "50000"
    assert data["status"] == "Pending"
    assert data["order_id"].startswith("ORD-")
    assert data["created_at"]
    assert data["updated_at"]
    assert data["created_by"] == "test-user"


def test_create_order_empty_instrument(client):
    r = client.post("/api/v1/orders", json=_create_order_payload(instrument=""))
    assert r.status_code == 400
    assert "instrument" in r.json()["detail"].lower()


def test_create_order_invalid_side(client):
    r = client.post("/api/v1/orders", json=_create_order_payload(side="Hold"))
    assert r.status_code == 400
    assert "side" in r.json()["detail"].lower()


def test_create_order_empty_quantity(client):
    r = client.post("/api/v1/orders", json=_create_order_payload(quantity=""))
    assert r.status_code == 400
    assert "quantity" in r.json()["detail"].lower()


def test_list_orders_empty(client):
    r = client.get("/api/v1/orders")
    assert r.status_code == 200
    assert r.json() == []


def test_list_orders(client):
    client.post("/api/v1/orders", json=_create_order_payload())
    client.post("/api/v1/orders", json=_create_order_payload(side="Sell", instrument="WTI Crude"))
    r = client.get("/api/v1/orders")
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 2


def test_get_order(client):
    create_r = client.post("/api/v1/orders", json=_create_order_payload())
    order_id = create_r.json()["order_id"]

    r = client.get(f"/api/v1/orders/{order_id}")
    assert r.status_code == 200
    assert r.json()["order_id"] == order_id


def test_get_order_not_found(client):
    r = client.get("/api/v1/orders/ORD-NONEXIST")
    assert r.status_code == 404


def test_update_order_status(client):
    create_r = client.post("/api/v1/orders", json=_create_order_payload())
    order_id = create_r.json()["order_id"]

    r = client.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"})
    assert r.status_code == 200
    assert r.json()["status"] == "Working"


def test_update_order_filled(client):
    create_r = client.post("/api/v1/orders", json=_create_order_payload())
    order_id = create_r.json()["order_id"]
    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"})

    r = client.patch(
        f"/api/v1/orders/{order_id}",
        json={"status": "Partially Filled", "filled_quantity": "25000"},
    )
    assert r.status_code == 200
    assert r.json()["status"] == "Partially Filled"
    assert r.json()["filled_quantity"] == "25000"
    assert r.json()["average_price"] == "3.45"  # defaults to the limit price


def test_update_order_invalid_status(client):
    create_r = client.post("/api/v1/orders", json=_create_order_payload())
    order_id = create_r.json()["order_id"]

    r = client.patch(f"/api/v1/orders/{order_id}", json={"status": "Bogus"})
    assert r.status_code == 400
    assert "invalid status" in r.json()["detail"].lower()


def test_update_order_not_found(client):
    r = client.patch("/api/v1/orders/ORD-NONEXIST", json={"status": "Working"})
    assert r.status_code == 404


def test_cancel_order(client):
    create_r = client.post("/api/v1/orders", json=_create_order_payload())
    order_id = create_r.json()["order_id"]

    r = client.post(f"/api/v1/orders/{order_id}/cancel")
    assert r.status_code == 200
    assert r.json()["status"] == "Cancelled"


def test_cancel_order_already_filled(client):
    create_r = client.post("/api/v1/orders", json=_create_order_payload())
    order_id = create_r.json()["order_id"]

    # Accept, then fill in full
    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"})
    assert client.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"}).json()["status"] == "Filled"

    # Attempt cancel
    r = client.post(f"/api/v1/orders/{order_id}/cancel")
    assert r.status_code == 409
    assert "cannot cancel" in r.json()["detail"].lower()


def test_cancel_order_not_found(client):
    r = client.post("/api/v1/orders/ORD-NONEXIST/cancel")
    assert r.status_code == 404


def test_create_order_with_credit_check(client, seeded_credit_db):
    """Order with counterparty at <100% utilization should succeed."""
    r = client.post(
        "/api/v1/orders",
        json=_create_order_payload(counterparty="ACME"),
    )
    assert r.status_code == 201
    assert r.json()["counterparty"] == "ACME"


def test_create_order_credit_exceeded(client, seeded_credit_db):
    """Order with counterparty at >=100% utilization should be rejected."""
    import os

    db = os.path.join(seeded_credit_db, "credit_data.db")
    upsert_credit_utilization(
        db,
        CreditUtilization(
            counterparty_symbol="BIGCO",
            utilized_amount=200_000_000.0,
            limit_amount=200_000_000.0,
            available_amount=0.0,
            utilization_percentage=100.0,
            as_of_timestamp="2025-07-01T14:30:00+00:00",
        ),
    )
    r = client.post(
        "/api/v1/orders",
        json=_create_order_payload(counterparty="BIGCO"),
    )
    assert r.status_code == 422
    assert "credit limit exceeded" in r.json()["detail"].lower()


def test_create_order_exposure_breaches_limit(client, seeded_credit_db):
    """An order whose quantity x price exceeds remaining credit should be rejected."""
    # ACME: 15M utilized of 50M limit -> 35M available; 20M @ 2.0 = 40M exposure
    r = client.post(
        "/api/v1/orders",
        json=_create_order_payload(counterparty="ACME", quantity="20000000", price="2.0"),
    )
    assert r.status_code == 422
    assert "would breach credit limit" in r.json()["detail"].lower()


def test_create_order_exposure_within_limit(client, seeded_credit_db):
    """An order whose exposure fits within remaining credit should succeed."""
    # ACME: 35M available; 1M @ 3.0 = 3M exposure
    r = client.post(
        "/api/v1/orders",
        json=_create_order_payload(counterparty="ACME", quantity="1000000", price="3.0"),
    )
    assert r.status_code == 201


def test_create_order_credit_store_unavailable(client, monkeypatch):
    """If the credit store cannot be read, orders with a counterparty are rejected (fail closed)."""

    def _boom(db_path, counterparty_symbol):
        raise RuntimeError("disk I/O error")

    monkeypatch.setattr("hgraph_static_admin.credit_store.get_credit_utilization", _boom)
    r = client.post(
        "/api/v1/orders",
        json=_create_order_payload(counterparty="ACME"),
    )
    assert r.status_code == 503
    assert "credit check unavailable" in r.json()["detail"].lower()


def _working_order(client, **overrides) -> str:
    order_id = client.post("/api/v1/orders", json=_create_order_payload(**overrides)).json()["order_id"]
    assert client.patch(f"/api/v1/orders/{order_id}", json={"status": "Working"}).status_code == 200
    return order_id


@pytest.mark.parametrize(
    "overrides,expected",
    [
        ({"quantity": "lots"}, "quantity must be a number"),
        ({"quantity": "-5"}, "quantity must be greater than zero"),
        ({"price": ""}, "limit order needs a price"),
        ({"order_type": "Market"}, "market order must not have a price"),
        ({"order_type": "Iceberg"}, "order type must be"),
    ],
)
def test_create_order_malformed_is_refused_and_not_recorded(client, overrides, expected):
    r = client.post("/api/v1/orders", json=_create_order_payload(**overrides))
    assert r.status_code == 400
    assert expected in r.json()["detail"].lower()
    assert client.get("/api/v1/orders").json() == []


def test_a_product_goes_by_its_other_names_and_in_lots(client):
    order_id = _working_order(client, counterparty="ACME", instrument="hh", quantity="5", unit="lots")
    order = client.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"}).json()
    assert order["instrument"] == "Henry Hub Natural Gas"
    (trade,) = client.get("/api/v1/trades").json()
    with open(trade["detail"]) as file:
        fixed = json.load(file)["tradeEconomics"]["commoditySwap"]["fixedLeg"]
    assert fixed["notionalQuantity"] == {"quantityUnit": "MMBtu", "quantityFrequency": "PerMonth", "quantity": 50_000.0}


def test_a_deployment_trades_its_own_products(db_dir, tmp_path, monkeypatch):
    products = tmp_path / "products.json"
    brent = {"name": "Brent", "commodity_reference": "OIL-BRENT-IPE", "currency": "USD", "price_unit": "bbl"}
    products.write_text(json.dumps([brent]))
    monkeypatch.setenv("PRODUCTS_FILE", str(products))
    monkeypatch.setenv("CREDIT_REFERENCE_PRICES", "Brent=70")
    grant_credit(f"{db_dir}/credit_data.db")
    app = create_app()
    app.state.db_dir = db_dir
    with TestClient(app, headers={"X-User-Id": "test-user"}) as c:
        (listed,) = c.get("/api/v1/products").json()
        assert (listed["instrument"], listed["units"]) == ("Brent", ["bbl", "bbl/day", "bbl/month"])
        order_id = _working_order(c, counterparty="ACME", instrument="Brent", unit="bbl")
        c.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})
        assert c.get("/api/v1/trades").json()[0]["status"] == "Booked"
        refused = c.post("/api/v1/orders", json=_create_order_payload(counterparty="ACME"))
        assert refused.status_code == 422 and "not in the product reference data" in refused.json()["detail"]
        read = c.post("/api/v1/orders/parse-nlp", json={"text": "buy 5000 bbl Brent Jan 2028 @ 70"}).json()
        assert read["instrument"]["value"] == "Brent"


def test_a_bad_product_list_stops_the_start(tmp_path, monkeypatch):
    (tmp_path / "products.json").write_text("[]")
    monkeypatch.setenv("PRODUCTS_FILE", str(tmp_path / "products.json"))
    with pytest.raises(RuntimeError, match="PRODUCTS_FILE: .*at least one product"):
        create_app()


def test_a_negative_price_goes_from_order_to_booked_trade(client):
    order_id = _working_order(client, counterparty="ACME", side="Sell", price="-1.25")
    worse = client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "100", "price": "-1.30"})
    assert worse.status_code == 422 and "at least -1.25" in worse.json()["detail"]
    better = client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "100", "price": "-1.20"})
    assert better.json()["average_price"] == "-1.2"
    (trade,) = client.get("/api/v1/trades").json()
    assert (trade["price"], trade["status"]) == ("-1.2", "Booked")


def test_create_market_order(client):
    r = client.post("/api/v1/orders", json=_create_order_payload(order_type="Market", price=""))
    assert r.status_code == 201
    assert (r.json()["order_type"], r.json()["price"]) == ("Market", "")


def test_quantity_accepts_thousands_separators(client):
    r = client.post("/api/v1/orders", json=_create_order_payload(quantity="50,000"))
    assert r.json()["quantity"] == "50000"


@pytest.mark.parametrize(
    "setup_statuses,target,expected_code",
    [
        ([], "Partially Filled", 409),  # must be accepted before it can fill
        ([], "Filled", 409),
        ([], "Pending", 409),
        (["Working"], "Working", 409),
        (["Working"], "Rejected", 409),  # only a Pending order can be rejected
        (["Working", "Filled"], "Working", 409),  # a filled order cannot be reopened
        (["Cancelled"], "Working", 409),
        ([], "Rejected", 200),
        (["Working"], "Cancelled", 200),
    ],
)
def test_update_order_only_allows_lifecycle_transitions(client, setup_statuses, target, expected_code):
    order_id = client.post("/api/v1/orders", json=_create_order_payload()).json()["order_id"]
    for status in setup_statuses:
        assert client.patch(f"/api/v1/orders/{order_id}", json={"status": status}).status_code == 200

    body = {"status": target, "filled_quantity": "100"} if target == "Partially Filled" else {"status": target}
    r = client.patch(f"/api/v1/orders/{order_id}", json=body)
    assert r.status_code == expected_code


def test_successive_fills_accumulate(client):
    order_id = _working_order(client)

    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Partially Filled", "filled_quantity": "20000"})
    r = client.patch(
        f"/api/v1/orders/{order_id}",
        json={"status": "Filled", "filled_quantity": "50000", "fill_price": "3.35"},
    )

    assert r.status_code == 200
    assert (r.json()["status"], r.json()["filled_quantity"]) == ("Filled", "50000")
    assert float(r.json()["average_price"]) == pytest.approx((20000 * 3.45 + 30000 * 3.35) / 50000)


@pytest.mark.parametrize(
    "body,expected",
    [
        ({"status": "Partially Filled"}, "needs a filled_quantity"),
        ({"status": "Partially Filled", "filled_quantity": "50000"}, "below the order quantity"),
        ({"status": "Filled", "filled_quantity": "100"}, "equal the order quantity"),
        ({"status": "Partially Filled", "filled_quantity": "abc"}, "must be a number"),
        ({"status": "Working", "quantity": "10"}, "separately"),
        ({}, "provide a status"),
    ],
)
def test_update_order_bad_request(client, body, expected):
    order_id = _working_order(client)
    r = client.patch(f"/api/v1/orders/{order_id}", json=body)
    assert r.status_code == 400
    assert expected in r.json()["detail"].lower()


def test_fill_endpoint_records_executions(client):
    order_id = _working_order(client)

    first = client.post(
        f"/api/v1/orders/{order_id}/fills", json={"quantity": "10000", "price": "3.40", "fill_id": "X1"}
    )
    duplicate = client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "10000", "fill_id": "X1"})
    overfill = client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "45000"})
    rest = client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "40000"})

    assert (first.status_code, first.json()["status"]) == (200, "Partially Filled")
    assert duplicate.status_code == 409
    assert overfill.status_code == 422
    assert (rest.json()["status"], rest.json()["filled_quantity"]) == ("Filled", "50000")
    assert client.post("/api/v1/orders/ORD-NONEXIST/fills", json={"quantity": "1"}).status_code == 404


def test_fill_on_market_order_needs_price(client):
    order_id = _working_order(client, order_type="Market", price="")

    assert client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "100"}).status_code == 400
    r = client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "100", "price": "3.50"})
    assert r.status_code == 200


def test_amend_order(client):
    order_id = _working_order(client)

    r = client.patch(f"/api/v1/orders/{order_id}", json={"quantity": "60000", "price": "3.50"})
    assert r.status_code == 200
    assert (r.json()["quantity"], r.json()["price"], r.json()["status"]) == ("60000", "3.5", "Working")

    client.post(f"/api/v1/orders/{order_id}/cancel")
    assert client.patch(f"/api/v1/orders/{order_id}", json={"price": "3.60"}).status_code == 409


def test_cancel_keeps_partial_fill(client):
    order_id = _working_order(client)
    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Partially Filled", "filled_quantity": "25000"})

    r = client.post(f"/api/v1/orders/{order_id}/cancel")
    assert (r.json()["status"], r.json()["filled_quantity"]) == ("Cancelled", "25000")


def test_credit_rejection_is_recorded_as_rejected_order(client, seeded_credit_db):
    r = client.post(
        "/api/v1/orders",
        json=_create_order_payload(counterparty="ACME", quantity="20000000", price="2.0"),
    )
    assert r.status_code == 422

    orders = client.get("/api/v1/orders").json()
    assert [(o["status"], o["counterparty"]) for o in orders] == [("Rejected", "ACME")]
    assert "would breach credit limit" in orders[0]["reason"]


def test_open_orders_reserve_credit(client, seeded_credit_db):
    """ACME has 35M of headroom: two 20M orders cannot both be accepted, until one is cancelled."""
    payload = _create_order_payload(counterparty="ACME", quantity="10000000", price="2.0")

    first = client.post("/api/v1/orders", json=payload)
    assert first.status_code == 201
    assert client.post("/api/v1/orders", json=payload).status_code == 422

    client.post(f"/api/v1/orders/{first.json()['order_id']}/cancel")
    assert client.post("/api/v1/orders", json=payload).status_code == 201


def test_amend_is_credit_checked(client, seeded_credit_db):
    payload = _create_order_payload(counterparty="ACME", quantity="10000000", price="2.0")
    order_id = client.post("/api/v1/orders", json=payload).json()["order_id"]

    assert client.patch(f"/api/v1/orders/{order_id}", json={"quantity": "20000000"}).status_code == 422
    assert client.patch(f"/api/v1/orders/{order_id}", json={"quantity": "15000000"}).status_code == 200


def test_orders_survive_api_restart(db_dir):
    grant_credit(f"{db_dir}/credit_data.db")

    def _client():
        app = create_app()
        app.state.db_dir = db_dir
        return TestClient(app, headers={"X-User-Id": "test-user"})

    with _client() as first:
        order_id = _working_order(first)
        before = first.get(f"/api/v1/orders/{order_id}").json()

    with _client() as second:
        assert second.get(f"/api/v1/orders/{order_id}").json() == before
        assert second.post(f"/api/v1/orders/{order_id}/cancel").json()["status"] == "Cancelled"


def test_list_orders_most_recent_first(client):
    ids = [client.post("/api/v1/orders", json=_create_order_payload()).json()["order_id"] for _ in range(3)]
    assert [o["order_id"] for o in client.get("/api/v1/orders").json()] == ids[::-1]


# ---------------------------------------------------------------------------
# Trades booked from fills
# ---------------------------------------------------------------------------


def test_fill_books_a_trade_through_the_pipeline(client, db_dir):
    import os

    order_id = _working_order(client, counterparty="ACME")
    assert client.get(f"/api/v1/orders/{order_id}/trades").json() == []

    client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "20000", "price": "3.40"})
    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})

    trades = client.get(f"/api/v1/orders/{order_id}/trades").json()
    assert [(t["trade_id"], t["status"], t["quantity"], t["price"]) for t in trades] == [
        (f"{order_id}-F1", "Booked", "20000", "3.4"),
        (f"{order_id}-F2", "Booked", "30000", "3.45"),
    ]
    assert trades[0]["detail"] == os.path.join(db_dir, "booked_trades", f"{order_id}-F1.json")
    with open(trades[0]["detail"]) as fh:
        message = json.load(fh)
    assert message["tradeHeader"]["tradeHeader"]["parties"][1] == {"externalParty": "ACME"}
    assert message["tradeEconomics"]["commoditySwap"]["fixedLeg"]["notionalQuantity"]["quantity"] == 20000.0

    assert client.get("/api/v1/trades").json() == trades
    assert client.get("/api/v1/trades", params={"status": "Failed"}).json() == []
    assert client.get("/api/v1/orders/ORD-NONEXIST/trades").status_code == 404


def test_positions_follow_the_trades(client):
    """They count a fill at once, follow a correction, and say which trades they leave out."""
    order_id = _working_order(client, delivery_period="February 2090")
    unclear = _working_order(client, delivery_period="next winter")
    assert client.get("/api/v1/positions").json() == {"positions": [], "options": [], "uncounted": []}

    client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "20000", "price": "3.40"})
    client.post(f"/api/v1/orders/{unclear}/fills", json={"quantity": "100", "price": "3.40"})
    found = client.get("/api/v1/positions").json()
    assert found["positions"] == [
        {
            "instrument": "Henry Hub Natural Gas",
            "month": "2090-02",
            "unit": "MMBtu",
            "bought": 20000,
            "sold": 0,
            "net": 20000,
            "net_lots": 2,
            "trades": 1,
        }
    ]
    (left_out,) = found["uncounted"]
    assert left_out["trade_id"] == f"{unclear}-F1"
    assert "not understood" in left_out["reason"]

    corrected = client.post(f"/api/v1/trades/{order_id}-F1/correct", json={"quantity": "12000", "reason": "Typo"})
    assert corrected.status_code == 200
    assert client.get("/api/v1/positions").json()["positions"][0]["net"] == 12000


def test_profit_follows_the_prices(client, users):
    users(admin="Super User", sales1="Sales", fincon="FinCon")
    order_id = _working_order(client, delivery_period="Q1 2090")
    client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "20000", "price": "3.40"})

    def months(**headers):
        found = client.get("/api/v1/positions/profit", headers=headers)
        assert found.status_code == 200, found.text
        assert found.json()["not_valued"] == []
        return found.json()["months"]

    def price(path, **body):
        body = {"name": "Henry Hub Natural Gas", **body}
        assert client.post(f"/api/v1/settings/{path}", json=body, headers={"X-User-Id": "admin"}).status_code == 200

    # The deployment's settings give a price, which does not say how old it is
    assert [(m["month"], m["price"], m["price_set_at"]) for m in months()] == [
        ("2090-01", 3.5, None),
        ("2090-02", 3.5, None),
        ("2090-03", 3.5, None),
    ]
    price("prices", value=3.6)
    price("month-prices", month="2090-02", value=3.3)
    january, february, _march = months(**{"X-User-Id": "fincon"})
    assert (january["price"], january["is_month_price"], january["currency"]) == (3.6, False, "USD")
    assert (february["price"], february["is_month_price"]) == (3.3, True)
    assert february["price_set_at"] > january["price_set_at"]
    # The 20,000 MMBtu are spread over 90 days
    assert january["profit"] == pytest.approx(20_000 * 31 / 90 * 0.2, abs=0.01)
    assert february["profit"] == pytest.approx(-20_000 * 28 / 90 * 0.1, abs=0.01)

    for user in ("sales1", "ai-agent"):
        assert client.get("/api/v1/positions/profit", headers={"X-User-Id": user}).status_code == 403


@pytest.mark.parametrize("setting,refused", [("correct", "cancel"), ("cancel", "correct")])
def test_a_customer_can_keep_trade_changes_in_the_etrm(client, setting, refused):
    setattr(client.app.state, f"trade_{refused}_allowed", False)
    order_id = _working_order(client, counterparty="ACME")
    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})
    trade = f"/api/v1/trades/{order_id}-F1"
    body = {"price": "3.1", "reason": "Typo"}

    denied = client.post(f"{trade}/{refused}", json=body)
    assert (denied.status_code, len(client.get(f"{trade}/history").json())) == (409, 1)
    assert "in the ETRM here, not on this platform" in denied.json()["detail"]
    assert client.post(f"{trade}/{setting}", json=body).status_code == 200


def test_a_trade_the_etrm_never_took_can_always_be_cancelled(client):
    client.app.state.trade_cancel_allowed = False
    order_id = _working_order(client, counterparty="ACME")
    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})
    trade_id = f"{order_id}-F1"
    client.app.state.trade_booker.record_reply(
        TradeReply(trade_id=trade_id, version=1, accepted=False, reason="No template")
    )
    assert client.post(f"/api/v1/trades/{trade_id}/cancel", json={"reason": "Not wanted"}).status_code == 200


def test_fill_that_cannot_be_booked_is_still_filled_and_reported_as_failed(client):
    """The execution happened, so the order fills; the booking failure is visible, not swallowed."""
    order_id = _working_order(client, delivery_period="next winter")

    r = client.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})
    assert r.json()["status"] == "Filled"

    (trade,) = client.get("/api/v1/trades", params={"status": "Failed"}).json()
    assert trade["order_id"] == order_id
    assert "Delivery period 'next winter' is not understood" in trade["detail"]


def test_fill_id_must_be_safe_for_a_trade_id(client):
    order_id = _working_order(client)
    r = client.post(f"/api/v1/orders/{order_id}/fills", json={"quantity": "1", "fill_id": "../escape"})
    assert r.status_code == 400
    assert "fill_id" in r.json()["detail"]


def test_booked_trades_are_published_when_a_topic_is_configured(db_dir, monkeypatch):
    import threading

    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "trades.booked")
    published, arrived = [], threading.Event()

    def _send(topic, trade_id, message):
        published.append((topic, trade_id, message["tradeHeader"]["tradeHeader"]["parties"][1]))
        arrived.set()

    grant_credit(f"{db_dir}/credit_data.db")
    app = create_app()
    app.state.db_dir = db_dir
    app.state.trade_sender = _send

    with TestClient(app, headers={"X-User-Id": "test-user"}) as c:
        order_id = _working_order(c, counterparty="ACME")
        c.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})
        assert arrived.wait(timeout=5)

    assert published == [("trades.booked", f"{order_id}-F1", {"externalParty": "ACME"})]

    with TestClient(app, headers={"X-User-Id": "test-user"}) as c:  # restart: nothing is sent twice
        (trade,) = c.get("/api/v1/trades").json()
        assert c.get("/api/v1/trades", params={"undelivered": True}).json() == []
    assert (trade["delivery_status"], trade["delivery_detail"]) == ("Sent", "topic trades.booked")
    assert len(published) == 1


def test_undelivered_trades_show_as_pending_with_the_error(db_dir, monkeypatch):
    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "trades.booked")
    attempted = __import__("threading").Event()

    def _send(topic, trade_id, message):
        attempted.set()
        raise ConnectionError("broker unavailable")

    grant_credit(f"{db_dir}/credit_data.db")
    app = create_app()
    app.state.db_dir = db_dir
    app.state.trade_sender = _send

    with TestClient(app, headers={"X-User-Id": "test-user"}) as c:
        order_id = _working_order(c, counterparty="ACME")
        filled = c.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})
        assert filled.json()["status"] == "Filled"  # a broker outage does not hold up the order
        assert attempted.wait(timeout=5)
        (trade,) = c.get("/api/v1/trades", params={"undelivered": True}).json()

    assert (trade["status"], trade["delivery_status"]) == ("Booked", "Pending")


def _app_delivering_to(db_dir, send):
    app = create_app()
    app.state.db_dir = db_dir
    app.state.trade_sender = send
    return app


def test_trades_waiting_at_a_restart_are_sent_without_any_request(db_dir, monkeypatch):
    import threading

    monkeypatch.setenv("TRADE_KAFKA_TOPIC", "trades.booked")
    published, arrived = [], threading.Event()

    def _broker_down(topic, trade_id, message):
        raise ConnectionError("broker unavailable")

    def _broker_up(topic, trade_id, message):
        published.append(trade_id)
        arrived.set()

    grant_credit(f"{db_dir}/credit_data.db")
    with TestClient(_app_delivering_to(db_dir, _broker_down), headers={"X-User-Id": "test-user"}) as c:
        order_id = _working_order(c, counterparty="ACME")
        c.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})

    with TestClient(_app_delivering_to(db_dir, _broker_up)):
        assert arrived.wait(timeout=5)
    assert published == [f"{order_id}-F1"]


def test_the_api_starts_without_the_order_engine_and_keeps_trying(db_dir, monkeypatch):
    import time

    from hgraph_api import app as app_module

    monkeypatch.setattr(app_module, "_ENGINE_CHECK_INTERVAL", 0.05)
    app = create_app()
    app.state.db_dir = db_dir
    app.state.order_engine = None

    real, attempts = app_module.get_order_engine, []

    def _fails_twice(started):
        attempts.append(started)
        if len(attempts) <= 2:
            raise RuntimeError("Another order engine is already running")
        return real(started)

    monkeypatch.setattr(app_module, "get_order_engine", _fails_twice)
    with TestClient(app) as c:
        assert c.get("/api/v1/health").status_code == 503
        assert c.get("/api/v1/health/live").status_code == 200
        deadline = time.monotonic() + 5
        while app.state.order_engine is None and time.monotonic() < deadline:
            time.sleep(0.02)
        assert app.state.order_engine.is_running
    assert app.state.order_engine is None  # stopped with the app


def test_delivery_status_is_blank_when_no_topic_is_configured(client):
    order_id = _working_order(client, counterparty="ACME")
    client.patch(f"/api/v1/orders/{order_id}", json={"status": "Filled"})

    (trade,) = client.get("/api/v1/trades").json()
    assert (trade["status"], trade["delivery_status"]) == ("Booked", "")


# ---------------------------------------------------------------------------
# WebSocket orders endpoint
# ---------------------------------------------------------------------------


def test_websocket_orders_initial_snapshot(client):
    """Test that connecting to /ws/orders sends initial snapshot."""
    # Create an order first
    client.post("/api/v1/orders", json=_create_order_payload())

    with client.websocket_connect("/ws/orders") as ws:
        msg = json.loads(ws.receive_text())
        assert msg["type"] == "orders.snapshot"
        assert len(msg["data"]) == 1
        assert msg["data"][0]["instrument"] == "Henry Hub Natural Gas"
        ws.send_text("close")


def test_websocket_orders_empty(client):
    """Test orders WebSocket with no orders sends empty snapshot."""
    with client.websocket_connect("/ws/orders") as ws:
        msg = json.loads(ws.receive_text())
        assert msg["type"] == "orders.snapshot"
        assert msg["data"] == []
        ws.send_text("close")


def test_websocket_orders_pushes_changes(client):
    """A change made through the REST API is pushed to connected clients."""
    with client.websocket_connect("/ws/orders") as ws:
        assert json.loads(ws.receive_text())["data"] == []

        order_id = client.post("/api/v1/orders", json=_create_order_payload()).json()["order_id"]
        created = json.loads(ws.receive_text())
        assert [(o["order_id"], o["status"]) for o in created["data"]] == [(order_id, "Pending")]

        client.post(f"/api/v1/orders/{order_id}/cancel")
        assert json.loads(ws.receive_text())["data"][0]["status"] == "Cancelled"
        ws.send_text("close")
