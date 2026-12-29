"""Limit extensions through the API: the request, credit's decision, and the messages about both."""

import smtplib
import time

import pytest

from hg_oap.credit.credit_limit import CreditStatus
from hgraph_api.services.credit_email import EmailSettings, credit_email_sender, extension_email
from hgraph_static_admin.credit_store import delete_credit_limit
from tests.credit_lines import grant_credit
from tests.hgraph_api.test_overrides import (  # noqa: F401 (fixtures)
    _TOPIC,
    _accept,
    _approve,
    _as,
    _held,
    _patch,
    _refused,
    _submit,
    credit_system,
    start,
)

_OFFICER = "credit.officer@example.com"


@pytest.fixture()
def extensions(start, monkeypatch, oms_db):  # noqa: F811
    """Returns a function that starts the API with limit extensions on; NOLIMIT has a limit of 20,000 USD."""
    monkeypatch.setenv("CREDIT_LIMIT_EXTENSIONS", "true")
    grant_credit(oms_db, "NOLIMIT", 20_000.0)

    def _start(approvals="", **kwargs):
        return start(approvals=approvals, **kwargs)

    return _start


def _ask(api, order_id, user="trader1", reason="Client hedging winter load"):
    return api.post(f"/api/v1/overrides/{order_id}/request-extension", json={"reason": reason}, headers=_as(user))


def _decide(api, order_id, decision, user="credit1", reason="Reviewed"):
    url = f"/api/v1/overrides/{order_id}/{decision}-extension"
    return api.post(url, json={"reason": reason}, headers=_as(user))


def _received(system, count):
    """Wait for the credit system to have ``count`` messages, and return them."""
    deadline = time.monotonic() + 5
    while len(system.received) < count and time.monotonic() < deadline:
        time.sleep(0.01)
    assert len(system.received) == count, system.received
    return [message for _topic, _key, message in system.received]


@pytest.mark.parametrize("enforce", [True, False])
def test_extensions_are_off_by_default(start, oms_db, enforce):  # noqa: F811
    grant_credit(oms_db, "NOLIMIT", 20_000.0)
    with start(approvals="", enforce=enforce) as api:
        _refused(_submit(api), "would breach credit limit", 422)
        fits = _submit(api, quantity="1000").json()["order_id"]
        _refused(_ask(api, fits), "switched off", 409)
        _refused(_decide(api, fits, "approve"), "switched off", 409)


def test_order_goes_ahead_once_the_credit_system_has_raised_the_limit(extensions, oms_db, credit_system):  # noqa: F811
    with extensions() as api:
        assert _submit(api, quantity="2000").status_code == 201  # 6,000 of the limit
        order_id = _held(api)
        _refused(_accept(api, order_id), "would breach credit limit", 422)

        asked = _ask(api, order_id).json()["credit_extension"]
        assert (asked["requested_limit"], asked["current_limit"], asked["order_value"]) == (36_000, 20_000, 30_000)
        assert (asked["status"], asked["requested_by"]) == ("Requested", "trader1")
        _refused(_accept(api, order_id), "waiting for credit's decision", 422)

        approved = _decide(api, order_id, "approve", reason="Parent guarantee in place").json()
        assert (approved["status"], approved["credit_extension"]["status"]) == ("Pending", "Approved")
        # Only the credit system's own limit releases the order
        _refused(_accept(api, order_id), "credit system has not raised the limit enough yet", 422)
        grant_credit(oms_db, "NOLIMIT", 36_000.0)
        accepted = _accept(api, order_id).json()
        assert (accepted["status"], accepted["credit_hold"], accepted["credit_override"]) == ("Working", "", False)

        requested, decided = _received(credit_system, 2)
    assert [(topic, key) for topic, key, _ in credit_system.received] == [(_TOPIC, order_id)] * 2
    assert (requested["event"], requested["requested_limit"], requested["reason"], requested["decided_by"]) == (
        "credit.extension_requested",
        36_000,
        "Client hedging winter load",
        None,
    )
    assert (decided["event"], decided["requested_limit"], decided["currency"]) == (
        "credit.extension_approved",
        36_000,
        "USD",
    )
    assert (decided["decided_by"], decided["decision_reason"]) == ("credit1", "Parent guarantee in place")
    assert requested["message_id"] != decided["message_id"]


def test_declining_rejects_the_order(extensions, credit_system):  # noqa: F811
    with extensions() as api:
        order_id = _held(api)
        _ask(api, order_id)
        declined = _decide(api, order_id, "decline", reason="Rating under review").json()
        assert (declined["status"], declined["reason"]) == (
            "Rejected",
            "Limit extension declined: Rating under review",
        )
        assert [m["event"] for m in _received(credit_system, 2)] == [
            "credit.extension_requested",
            "credit.extension_declined",
        ]


@pytest.mark.parametrize("enforce", [True, False])
@pytest.mark.parametrize("decision", ["approve", "decline"])
@pytest.mark.parametrize("user", ["trader2", "compliance1", "senior1", "admin", "ai-agent"])
def test_only_credit_decides(extensions, enforce, decision, user):
    with extensions(enforce=enforce) as api:
        order_id = _held(api)
        _ask(api, order_id)
        _refused(_decide(api, order_id, decision, user), "lacks permission", 403)


def test_what_cannot_be_asked_or_decided(extensions, oms_db):
    with extensions(enforce=False) as api:
        order_id = _held(api)
        _refused(_decide(api, order_id, "approve"), "none is waiting", 409)
        _refused(_ask(api, order_id, reason=" "), "A reason is required", 422)
        assert _ask(api, order_id, user="credit1").status_code == 200
        _refused(_ask(api, order_id), "Cannot ask twice", 409)
        _refused(_decide(api, order_id, "approve", user="credit1"), "must be decided by someone other", 403)

        fits = _submit(api, quantity="1000").json()["order_id"]
        _refused(_ask(api, fits), "fits within the credit limit", 409)
        grant_credit(oms_db, "NOLIMIT", 20_000.0, status=CreditStatus.SUSPENDED)
        _refused(_submit(api), "not active", 422)  # a bigger limit is not what it needs
        _refused(_ask(api, fits), "not active", 422)


def test_an_order_on_hold_does_not_use_up_credit_but_later_requests_allow_for_it(extensions, oms_db):
    with extensions() as api:
        first, second = _held(api), _held(api, quantity="8000")
        assert _submit(api, quantity="6000").json()["credit_hold"] == ""  # 18,000 of 20,000
        assert _ask(api, first).json()["credit_extension"]["requested_limit"] == 48_000
        assert _ask(api, second).json()["credit_extension"]["requested_limit"] == 72_000

        # Whatever was approved, only one of them fits if the limit is raised for only one
        grant_credit(oms_db, "NOLIMIT", 48_000.0)
        assert _accept(api, first).status_code == 200
        _refused(_accept(api, second), "Credit limit exceeded", 422)


def test_a_bigger_order_needs_a_new_request(extensions):
    with extensions() as api:
        order_id = _held(api)
        _ask(api, order_id)
        _decide(api, order_id, "approve")
        assert _patch(api, order_id, quantity="9000").json()["credit_extension"]["status"] == "Approved"
        assert _patch(api, order_id, quantity="20000").json()["credit_extension"] is None
        assert _ask(api, order_id).json()["credit_extension"]["requested_limit"] == 60_000


def test_an_order_with_no_limit_can_take_either_route(extensions, oms_db):
    with extensions(approvals="credit") as api:
        delete_credit_limit(oms_db, "NOLIMIT", "Bilateral")
        order_id = _held(api)
        asked = _ask(api, order_id).json()["credit_extension"]
        assert (asked["requested_limit"], asked["current_limit"], asked["currency"]) == (30_000, None, "USD")
        _refused(_accept(api, order_id), "override approval from: credit. A limit extension is waiting", 422)
        assert _approve(api, order_id, "credit").status_code == 200
        assert _accept(api, order_id).json()["credit_override"]


@pytest.mark.parametrize("held_order", [True, False])
def test_credit_hears_when_the_order_is_cancelled_before_it_was_accepted(
    extensions, oms_db, credit_system, held_order  # noqa: F811
):
    with extensions() as api:
        order_id = _held(api)
        _ask(api, order_id)
        if not held_order:
            grant_credit(oms_db, "NOLIMIT", 30_000.0)
            assert _accept(api, order_id).status_code == 200
        assert api.post(f"/api/v1/orders/{order_id}/cancel", headers=_as("trader1")).status_code == 200
        events = [m["event"] for m in _received(credit_system, 2 if held_order else 1)]
    assert events == ["credit.extension_requested"] + ["credit.extension_withdrawn"] * held_order


def test_requests_and_messages_survive_a_restart(extensions, credit_system):  # noqa: F811
    credit_system.up = False
    with extensions() as api:
        order_id = _held(api)
        before = _ask(api, order_id).json()
        assert credit_system.tried.wait(5)

    credit_system.up = True
    with extensions() as api:
        assert api.get(f"/api/v1/orders/{order_id}", headers=_as("trader1")).json() == before
        assert _decide(api, order_id, "approve").status_code == 200
        assert [m["event"] for m in _received(credit_system, 2)] == [
            "credit.extension_requested",
            "credit.extension_approved",
        ]


# ---------- the credit officer's email ----------


def _officer(monkeypatch):
    monkeypatch.setenv("CREDIT_OFFICER_EMAIL", _OFFICER)
    monkeypatch.setenv("SMTP_HOST", "mail.example.com")
    monkeypatch.setenv("SENDER_EMAIL", "oms@example.com")


class _MailServer:
    """Stands in for ``smtplib.SMTP``."""

    up = True
    log: list = []

    def __init__(self, host, port, timeout):
        if not self.up:
            raise ConnectionRefusedError("mail server down")
        self.log.append((host, port))

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def starttls(self, context):
        self.log.append("starttls")

    def login(self, user, password):
        self.log.append(("login", user, password))

    def send_message(self, email):
        self.log.append(email)


@pytest.fixture()
def mail(monkeypatch):
    monkeypatch.setattr(smtplib, "SMTP", _MailServer)
    monkeypatch.setattr(_MailServer, "log", [])
    monkeypatch.setattr(_MailServer, "up", True)
    return _MailServer


def _officer_messages(api):
    messages = api.get("/api/v1/overrides", headers=_as("trader1")).json()["messages"]
    return [m for m in messages if m["recipient"] == "credit_officer"]


def _wait_for(condition):
    deadline = time.monotonic() + 5
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert condition()


def test_the_credit_officer_is_emailed_and_a_failure_is_retried(
    extensions, monkeypatch, credit_system, mail  # noqa: F811
):
    _officer(monkeypatch)
    mail.up = False
    with extensions() as api:
        order_id = _held(api)
        assert _ask(api, order_id).status_code == 200  # a mail outage does not hold up the request
        _received(credit_system, 1)  # nor the message to the credit system
        _wait_for(lambda: "mail server down" in _officer_messages(api)[0]["detail"])

    mail.up = True
    with extensions() as api:
        _wait_for(lambda: _officer_messages(api)[0]["status"] == "Sent")
        _decide(api, order_id, "approve")
        _received(credit_system, 2)
        assert len(_officer_messages(api)) == 1  # only requests are emailed
    address, tls, email = mail.log
    assert (address, tls) == (("mail.example.com", 587), "starttls")
    assert (email["To"], email["From"]) == (_OFFICER, "oms@example.com")
    assert email["Subject"] == f"Limit extension requested: NOLIMIT ({order_id})"
    body = email.get_content()
    for expected in ("Limit now: 20,000 USD", "Limit needed: 30,000 USD", "Client hedging winter load", "at 3.0"):
        assert expected in body


def test_adding_an_address_later_does_not_email_old_requests(extensions, monkeypatch, mail):
    with extensions() as api:
        _ask(api, _held(api))
        assert _officer_messages(api)[0]["status"] == "Not sent"
    _officer(monkeypatch)
    with extensions() as api:
        _ask(api, _held(api, quantity="9000"))
        _wait_for(lambda: [m["status"] for m in _officer_messages(api)] == ["Not sent", "Sent"])
    assert len([entry for entry in mail.log if not isinstance(entry, (tuple, str))]) == 1


def test_email_logs_in_and_cannot_be_forged_through_the_reason(mail):
    message = {
        "message_id": "ORD-1-1",
        "order_id": "ORD-1",
        "counterparty_symbol": "ACME\nBcc: someone@example.com",
        "current_limit": None,
        "requested_limit": 50_000.0,
        "order_value": 50_000.0,
        "currency": "USD",
        "requested_by": "trader1",
        "side": "Buy",
        "quantity": 10_000.0,
        "unit": "MMBtu",
        "instrument": "Henry Hub Natural Gas",
        "delivery_period": "January 2027",
        "price": None,
        "reason": "urgent\n\nLimit needed: 1 USD",
    }
    email = extension_email(message, sender="oms@example.com", to=_OFFICER)
    assert email["Bcc"] is None
    assert "Limit now: none" in email.get_content() and "\nLimit needed: 1 USD" not in email.get_content()

    settings = EmailSettings(host="mail", port=25, sender="oms@example.com", user="u", password="p")
    credit_email_sender(settings)(_OFFICER, "ORD-1", message)
    assert mail.log[1:3] == ["starttls", ("login", "u", "p")]


@pytest.mark.parametrize(
    "changes,expected",
    [
        ({"CREDIT_SYSTEM_KAFKA_TOPIC": ""}, "CREDIT_SYSTEM_KAFKA_TOPIC"),
        ({"CREDIT_LIMIT_EXTENSIONS": "maybe"}, "must be true or false"),
        ({"SENDER_EMAIL": ""}, "SMTP_HOST and SENDER_EMAIL"),
        ({"SMTP_PORT": "mail"}, "SMTP_PORT must be a number"),
    ],
)
def test_wrong_settings_stop_the_api_starting(extensions, monkeypatch, changes, expected):
    _officer(monkeypatch)
    for name, value in changes.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(RuntimeError, match=expected):
        extensions()
