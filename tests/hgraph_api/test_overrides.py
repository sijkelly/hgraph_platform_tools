"""Credit overrides through the API: held orders, their approvals, and the report to the credit system."""

import threading

import pytest
from fastapi.testclient import TestClient

from hg_oap.credit.credit_limit import CreditStatus
from hg_oap.parties.party import LegalEntity, PartyClassification
from hgraph_api.app import create_app
from hgraph_entitlements.example_code import STATIC_ROLES
from hgraph_static_admin.party_store import init_party_db, upsert_legal_entity
from tests.credit_lines import grant_credit

_ROLES = {
    "sales1": "Sales",
    "trader1": "Trader",
    "trader2": "Trader",
    "compliance1": "Compliance",
    "credit1": "Credit Manager",
    "senior1": "Senior Management",
    "senior2": "Senior Management",
    "admin": "Super User",
}
_ALL = "compliance,credit,senior_management"
_APPROVERS = {"compliance": "compliance1", "credit": "credit1", "senior_management": "senior1"}
_TOPIC = "credit.messages"


class _CreditSystem:
    """Stands in for the broker the credit system reads from."""

    def __init__(self):
        self.up = True
        self.received: list[tuple] = []
        self.tried = threading.Event()
        self.arrived = threading.Event()

    def send(self, topic, key, message):
        self.tried.set()
        if not self.up:
            raise ConnectionError("broker unavailable")
        self.received.append((topic, key, message))
        self.arrived.set()


@pytest.fixture()
def credit_system():
    return _CreditSystem()


@pytest.fixture()
def start(tmp_path, monkeypatch, oms_db, credit_system):
    """Returns a function that starts the API; NOLIMIT is a known counterparty with no limit."""
    for module in ("example_code", "checker"):
        monkeypatch.setattr(f"hgraph_entitlements.{module}.get_user_role", lambda conn, user_id: _ROLES.get(user_id))
    monkeypatch.setenv("ENTITLEMENTS_DB_PATH", str(tmp_path / "entitlements.db"))
    monkeypatch.setenv("CREDIT_SYSTEM_KAFKA_TOPIC", _TOPIC)
    init_party_db(oms_db)
    upsert_legal_entity(
        oms_db, LegalEntity(symbol="NOLIMIT", name="No Limit Ltd", classification=PartyClassification.SWAP_DEALER)
    )

    def _start(approvals=_ALL, enforce=True) -> TestClient:
        monkeypatch.setenv("CREDIT_OVERRIDE_APPROVALS", approvals)
        app = create_app()
        app.state.db_dir = str(tmp_path)
        app.state.database_url = oms_db
        app.state.enforce_entitlements = enforce
        app.state.credit_sender = credit_system.send
        return TestClient(app)

    return _start


def _as(user):
    return {"X-User-Id": user}


def _submit(api, user="trader1", **overrides):
    order = {
        "instrument": "Henry Hub Natural Gas",
        "side": "Buy",
        "quantity": "10000",
        "unit": "MMBtu",
        "price": "3",
        "counterparty": "NOLIMIT",
        "delivery_period": "January 2027",
        "order_type": "Limit",
        **overrides,
    }
    return api.post("/api/v1/orders", json=order, headers=_as(user))


def _held(api, **overrides) -> str:
    response = _submit(api, **overrides)
    assert response.status_code == 201, response.text
    assert response.json()["credit_hold"]
    return response.json()["order_id"]


def _approve(api, order_id, approval, user=None, reason="Checked"):
    body = {"approval": approval, "reason": reason}
    return api.post(f"/api/v1/overrides/{order_id}/approve", json=body, headers=_as(user or _APPROVERS[approval]))


def _approve_all(api, order_id):
    for approval in _APPROVERS:
        assert _approve(api, order_id, approval).status_code == 200


def _patch(api, order_id, user="trader2", **body):
    return api.patch(f"/api/v1/orders/{order_id}", json=body, headers=_as(user))


def _accept(api, order_id):
    return _patch(api, order_id, status="Working")


def _refused(response, expected, status):
    assert (response.status_code, expected in response.json()["detail"]) == (status, True), response.text


@pytest.mark.parametrize("enforce", [True, False])
def test_overrides_are_off_by_default(start, enforce):
    with start(approvals="", enforce=enforce) as api:
        _refused(_submit(api), "No credit limit is set for NOLIMIT", 422)
        (order,) = api.get("/api/v1/orders", headers=_as("trader1")).json()
        assert (order["status"], order["credit_hold"]) == ("Rejected", "")
        _refused(_approve(api, order["order_id"], "credit"), "Credit overrides are switched off", 409)
        assert api.get("/api/v1/overrides", headers=_as("sales1")).json() == {
            "required_approvals": [],
            "limit_extensions": False,
            "messages": [],
        }


def test_order_waits_for_every_approval_and_is_then_reported(start, credit_system):
    with start() as api:
        order_id = _held(api)
        _refused(_accept(api, order_id), "Still needs override approval from: compliance, credit, senior_man", 422)
        _approve(api, order_id, "credit", reason="Limit agreed, not loaded yet")
        _approve(api, order_id, "senior_management")
        _refused(_accept(api, order_id), "Still needs override approval from: compliance", 422)
        held = _approve(api, order_id, "compliance").json()
        assert (held["status"], held["credit_hold"]) == (
            "Pending",
            "No credit limit is set for NOLIMIT (order value 30,000 USD)",
        )
        assert credit_system.received == []

        accepted = _accept(api, order_id).json()
        assert (accepted["status"], accepted["credit_override"], accepted["credit_hold"]) == ("Working", True, "")
        assert credit_system.arrived.wait(5)

    ((topic, key, message),) = credit_system.received
    assert (topic, key) == (_TOPIC, order_id)
    assert (message["counterparty_symbol"], message["value"], message["currency"]) == ("NOLIMIT", 30_000.0, "USD")
    assert (message["entered_by"], message["accepted_by"]) == ("trader1", "trader2")
    assert [(a["approval"], a["user_id"], a["reason"]) for a in message["approvals"]] == [
        ("credit", "credit1", "Limit agreed, not loaded yet"),
        ("senior_management", "senior1", "Checked"),
        ("compliance", "compliance1", "Checked"),
    ]


@pytest.mark.parametrize("enforce", [True, False])
@pytest.mark.parametrize(
    "approval,user",
    [("compliance", "trader2"), ("compliance", "credit1"), ("credit", "admin"), ("credit", "ai-agent")],
)
def test_each_approval_needs_its_own_role(start, enforce, approval, user):
    with start(enforce=enforce) as api:
        order_id = _held(api)
        _refused(_approve(api, order_id, approval, user), "lacks permission", 403)
        decline = api.post(f"/api/v1/overrides/{order_id}/decline", json={"reason": "No"}, headers=_as("trader2"))
        _refused(decline, "lacks permission", 403)


def test_approvers_are_different_people_and_not_the_one_who_entered_the_order(start, monkeypatch):
    monkeypatch.setitem(_ROLES, "senior1", "Everything")
    everything = {"place_order", "execute_trade", *(f"approve_override_{a}" for a in _APPROVERS)}
    monkeypatch.setitem(STATIC_ROLES, "Everything", everything)
    with start() as api:
        own = _held(api, user="senior1")
        _refused(_approve(api, own, "senior_management"), "someone other than the person who entered", 403)
        order_id = _held(api)
        assert _approve(api, order_id, "senior_management").status_code == 200
        _refused(_approve(api, order_id, "compliance", "senior1"), "must come from a different person", 403)
        _refused(_approve(api, order_id, "senior_management", "senior2"), "Cannot approve twice", 409)
        _refused(_approve(api, order_id, "credit", reason=" "), "A reason is required", 422)
        _refused(_approve(api, order_id, "ceo", "senior1"), "Approval must be one of", 422)


def test_any_approver_can_decline(start):
    with start() as api:
        order_id = _held(api)
        _approve(api, order_id, "compliance")
        url = f"/api/v1/overrides/{order_id}/decline"
        declined = api.post(url, json={"reason": "Poor rating"}, headers=_as("credit1")).json()
        assert (declined["status"], declined["reason"]) == ("Rejected", "Credit override declined: Poor rating")
        _refused(_approve(api, order_id, "credit"), "Cannot decide a credit override", 409)


def test_the_credit_system_has_the_last_word_on_an_approved_order(start, oms_db, credit_system):
    with start() as api:
        order_id, other = _held(api), _held(api, quantity="1000")
        _approve_all(api, order_id)

        # A limit has arrived since: it decides, and the approvals do not count against it
        grant_credit(oms_db, "NOLIMIT", 5_000.0)
        _refused(_accept(api, order_id), "would breach credit limit", 422)
        _refused(_approve(api, other, "credit"), "the counterparty has a credit limit", 409)
        grant_credit(oms_db, "NOLIMIT", 1_000_000.0, status=CreditStatus.SUSPENDED)
        _refused(_accept(api, order_id), "not active", 422)

        # Within a limit it goes ahead as an ordinary order, so there is no override to report
        grant_credit(oms_db, "NOLIMIT", 1_000_000.0)
        accepted = _accept(api, order_id).json()
        assert (accepted["status"], accepted["credit_override"]) == ("Working", False)
        assert api.get("/api/v1/overrides", headers=_as("sales1")).json()["messages"] == []
    assert credit_system.received == []


def test_an_approved_order_cannot_be_made_bigger_without_approval(start):
    with start() as api:
        order_id = _held(api)
        _approve_all(api, order_id)
        smaller = _patch(api, order_id, quantity="9000").json()
        assert len(smaller["credit_approvals"]) == 3
        bigger = _patch(api, order_id, quantity="20000").json()
        assert (bigger["credit_approvals"], "order value 60,000 USD" in bigger["credit_hold"]) == ([], True)

        _approve_all(api, order_id)
        assert _accept(api, order_id).status_code == 200
        _refused(_patch(api, order_id, quantity="30000"), "accepted cannot be made bigger", 422)
        assert _patch(api, order_id, quantity="10000").status_code == 200


def test_only_a_missing_limit_can_be_overridden(start, oms_db):
    grant_credit(oms_db, "ACME", 1_000.0)
    grant_credit(oms_db, "GLOBEX", status=CreditStatus.SUSPENDED)
    with start() as api:
        _refused(_submit(api, counterparty="ACME"), "would breach credit limit", 422)
        _refused(_submit(api, counterparty="GLOBEX"), "not active", 422)
        _refused(_submit(api, counterparty="nolimit"), "Unknown counterparty", 422)
        _refused(_submit(api, order_type="Market", price=""), "cannot be valued for an override", 422)


def test_approvals_and_reports_survive_a_restart(start, credit_system):
    credit_system.up = False
    with start() as api:
        order_id, waiting = _held(api), _held(api)
        _approve_all(api, order_id)
        _approve(api, waiting, "credit")
        assert _accept(api, order_id).status_code == 200  # a broker outage does not hold up the order
        assert credit_system.tried.wait(5)
        before = {o["order_id"]: o for o in api.get("/api/v1/orders", headers=_as("trader1")).json()}
        (report,) = api.get("/api/v1/overrides", headers=_as("sales1")).json()["messages"]
        assert (report["order_id"], report["status"]) == (order_id, "Pending")

    # Switched off now: what is owed to the credit system still goes, and nothing more is let through
    credit_system.up = True
    with start(approvals="") as api:
        assert {o["order_id"]: o for o in api.get("/api/v1/orders", headers=_as("trader1")).json()} == before
        assert credit_system.arrived.wait(5)
        _refused(_accept(api, waiting), "No credit limit is set", 422)
    assert [key for _topic, key, _message in credit_system.received] == [order_id]

    with start():
        pass
    with start() as api:
        (report,) = api.get("/api/v1/overrides", headers=_as("sales1")).json()["messages"]
    assert (report["status"], len(credit_system.received)) == ("Sent", 1)


def test_an_override_missed_by_the_report_store_is_reported_after_a_restart(start, credit_system, monkeypatch):
    with monkeypatch.context() as broken:
        broken.setattr("hgraph_oms.credit_messages.CreditMessageStore.add", lambda *_: 1 / 0)
        with start() as api:
            order_id = _held(api)
            _approve_all(api, order_id)
            assert _accept(api, order_id).status_code == 200
    assert credit_system.received == []

    with start() as api:
        api.get("/api/v1/orders", headers=_as("trader1"))  # starts the engine
        assert credit_system.arrived.wait(5)
    assert [key for _topic, key, _message in credit_system.received] == [order_id]


def test_one_approval_can_be_enough_if_configured(start):
    with start(approvals="senior_management") as api:
        order_id = _held(api)
        assert _approve(api, order_id, "senior_management").status_code == 200
        assert _accept(api, order_id).json()["credit_override"]


def test_overrides_need_somewhere_to_report_to(start, monkeypatch):
    monkeypatch.setenv("CREDIT_SYSTEM_KAFKA_TOPIC", "")
    with pytest.raises(RuntimeError, match="CREDIT_SYSTEM_KAFKA_TOPIC"):
        start()
