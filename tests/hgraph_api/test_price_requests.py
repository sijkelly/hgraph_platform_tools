"""Price requests through the API: Sales asks, a trader quotes, Sales orders at that price."""

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from hgraph_api.routers import price_requests
from hgraph_oms.price_requests import PriceRequestStore
from tests.credit_lines import grant_credit

_URL = "/api/v1/price-requests"
_TERMS = {
    "instrument": "HH",
    "side": "Buy",
    "quantity": "10000",
    "unit": "MMBtu",
    "counterparty": "ACME",
    "delivery_period": "January 2027",
}


@pytest.fixture()
def api(tmp_path, users):
    users(sales1="Sales", sales2="Sales", trader2="Trader", viewer="Read_only")
    grant_credit(str(tmp_path / "credit_data.db"), amount=1_000_000.0)
    app = create_app()
    app.state.db_dir = str(tmp_path)
    with TestClient(app) as client:
        yield client


def _as(user):
    return {"X-User-Id": user}


def _ask(api, user="sales1", **changes):
    return api.post(_URL, json={**_TERMS, **changes}, headers=_as(user))


def _quote(api, request_id, user="trader1", price="3.45", valid_minutes=5):
    body = {"price": price, "valid_minutes": valid_minutes}
    return api.post(f"{_URL}/{request_id}/quote", json=body, headers=_as(user))


def _order(api, request_id, user="sales1", price="3.45"):
    return api.post(f"{_URL}/{request_id}/order", json={"price": price}, headers=_as(user))


def _get(api, request_id):
    return api.get(f"{_URL}/{request_id}", headers=_as("viewer")).json()


@pytest.fixture()
def quoted(api):
    request_id = _ask(api).json()["request_id"]
    assert _quote(api, request_id).status_code == 200
    return request_id


def test_a_quote_becomes_a_limit_order_at_its_price(api):
    asked = _ask(api, note="client is on the phone").json()
    assert (asked["status"], asked["asked_by"], asked["note"]) == ("Asked", "sales1", "client is on the phone")
    assert asked["terms"]["instrument"] == "Henry Hub Natural Gas"
    assert api.get("/api/v1/orders", headers=_as("viewer")).json() == []

    answered = _quote(api, asked["request_id"]).json()
    assert (answered["status"], answered["price"], answered["expired"]) == ("Quoted", "3.45", False)

    order = _order(api, asked["request_id"])
    assert order.status_code == 201, order.text
    placed = order.json()
    assert (placed["price"], placed["order_type"], placed["status"]) == ("3.45", "Limit", "Pending")
    after = _get(api, asked["request_id"])
    assert (after["status"], after["order_id"], after["closed_by"]) == ("Ordered", placed["order_id"], "sales1")
    assert _order(api, asked["request_id"]).status_code == 409


@pytest.mark.parametrize("changes", [{"side": "buy"}, {"quantity": "lots"}, {"quantity": "0"}, {"instrument": " "}])
def test_terms_that_could_never_be_an_order_are_refused(api, changes):
    assert _ask(api, **changes).status_code == 400
    assert api.get(_URL, headers=_as("sales1")).json() == []


@pytest.mark.parametrize(
    "answer,status", [({"price": "cheap"}, 400), ({"price": ""}, 400), ({"valid_minutes": 0}, 422)]
)
def test_an_unusable_quote_is_refused(api, answer, status):
    request_id = _ask(api).json()["request_id"]
    assert _quote(api, request_id, **answer).status_code == status
    assert _get(api, request_id)["status"] == "Asked"


def test_nobody_answers_or_takes_their_own_price(api, quoted):
    own = _ask(api, user="trader1").json()["request_id"]
    assert _quote(api, own, user="trader1").status_code == 403
    assert _order(api, quoted, user="trader1").status_code == 403
    assert _get(api, quoted)["status"] == "Quoted"


def test_a_price_the_user_has_not_seen_is_never_taken(api, quoted):
    _quote(api, quoted, user="trader2", price="3.60")
    refused = _order(api, quoted, price="3.45")
    assert refused.status_code == 409 and "changed the price to 3.60" in refused.json()["detail"]
    assert _order(api, quoted, price="3.60").status_code == 201


def test_an_expired_quote_is_refused(api, quoted, tmp_path):
    store = PriceRequestStore(str(tmp_path / price_requests.PRICE_REQUESTS_DB))
    store.quote(quoted, price="3.45", valid_minutes=0, quoted_by="trader1")
    assert _get(api, quoted)["expired"] is True
    refused = _order(api, quoted)
    assert refused.status_code == 409 and "expired" in refused.json()["detail"]


def test_sales_can_ask_again(api, quoted):
    assert api.post(f"{_URL}/{quoted}/ask-again", headers=_as("ai-agent")).status_code == 403
    again = api.post(f"{_URL}/{quoted}/ask-again", headers=_as("sales1")).json()
    assert (again["status"], again["price"], again["expired"]) == ("Asked", "", False)
    assert "not been priced" in _order(api, quoted).json()["detail"]
    assert _quote(api, quoted, price="3.40").json()["price"] == "3.40"


def test_an_order_at_a_quote_still_goes_through_the_credit_check(api):
    request_id = _ask(api, quantity="1000000").json()["request_id"]  # $3.45m against a $1m limit
    _quote(api, request_id)
    assert _order(api, request_id).status_code == 422
    after = _get(api, request_id)
    assert after["status"] == "Ordered"
    rejected = api.get(f"/api/v1/orders/{after['order_id']}", headers=_as("viewer")).json()
    assert rejected["status"] == "Rejected"


def test_the_quote_is_given_back_if_the_order_could_not_be_submitted(api, quoted, monkeypatch):
    def _unavailable(*args, **kwargs):
        raise HTTPException(status_code=503, detail="Order engine unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(price_requests, "submit_new_order", _unavailable)
        assert _order(api, quoted).status_code == 503
    assert _get(api, quoted)["status"] == "Quoted"
    assert _order(api, quoted).status_code == 201


@pytest.mark.parametrize(
    "action,user,status", [("decline", "trader1", "Declined"), ("withdraw", "sales1", "Withdrawn")]
)
def test_a_request_can_be_closed_with_a_reason(api, quoted, action, user, status):
    closed = api.post(f"{_URL}/{quoted}/{action}", json={"reason": "market moved"}, headers=_as(user)).json()
    assert (closed["status"], closed["reason"], closed["closed_by"]) == (status, "market moved", user)
    for late in (
        _quote(api, quoted),
        _order(api, quoted),
        api.post(f"{_URL}/{quoted}/decline", headers=_as("trader1")),
    ):
        assert late.status_code == 409 and f"already {status.lower()}" in late.json()["detail"]


def test_an_unknown_request_is_not_found(api):
    assert _quote(api, "PRQ-NONE").status_code == 404
    assert _order(api, "PRQ-NONE").status_code == 404


def test_only_traders_quote_and_agents_only_read(api, quoted):
    for refused in (
        _quote(api, quoted, user="sales2"),
        api.post(f"{_URL}/{quoted}/decline", headers=_as("sales2")),
        _ask(api, user="viewer"),
        _ask(api, user="ai-agent"),
        _quote(api, quoted, user="ai-agent"),
        _order(api, quoted, user="ai-agent"),
        api.post(f"{_URL}/{quoted}/withdraw", headers=_as("ai-agent")),
    ):
        assert refused.status_code == 403, refused.text
    assert api.get(_URL, headers=_as("ai-agent")).status_code == 200
    assert _get(api, quoted)["status"] == "Quoted"
