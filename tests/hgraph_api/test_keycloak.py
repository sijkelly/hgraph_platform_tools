"""Sign-in against a real identity provider: Keycloak, with the realm in keycloak/oms-realm.json.

Skipped unless TEST_KEYCLOAK_URL is set. To run them:

    docker compose -f compose.keycloak.yaml up -d
    TEST_KEYCLOAK_URL=http://localhost:8180 uv run pytest tests/hgraph_api/test_keycloak.py
"""

import base64
import hashlib
import html
import os
import re
import secrets
import time
from urllib.parse import parse_qs, parse_qsl, urlparse

import httpx
import jwt
import pytest
from fastapi.testclient import TestClient

from hgraph_api.app import create_app
from hgraph_api.client_auth import ClientCredentialsAuth
from hgraph_entitlements import get_db_connection, initialize_db, update_user_role
from hgraph_sign_in import TokenError, TokenVerifier, sign_in_from_env
from tests.credit_lines import grant_credit

URL = os.getenv("TEST_KEYCLOAK_URL", "").rstrip("/")
pytestmark = pytest.mark.skipif(not URL, reason="TEST_KEYCLOAK_URL is not set")

REALM = f"{URL}/realms/oms"
TOKENS = f"{REALM}/protocol/openid-connect/token"
REDIRECT = "http://localhost:5173/auth/callback"
PASSWORD = "local-only"
SALES, TRADER, AGENT = "sam.sales@example.com", "terry.trader@example.com", "service-account-oms-agent"
_ORDER = {
    "instrument": "Henry Hub Natural Gas",
    "side": "Buy",
    "quantity": "10000",
    "unit": "MMBtu",
    "price": "3.5",
    "counterparty": "ACME",
    "delivery_period": "January 2027",
    "order_type": "Limit",
}


def type_password(browser: httpx.Client, address: str, username: str) -> httpx.Response:
    """Fill in Keycloak's own login page, and return its answer, which sends the browser back to the product."""
    page = browser.get(address)
    form = re.search(r'<form[^>]*action="([^"]+)"', page.text)
    assert form, page.text
    # Keycloak marks its cookies Secure; browsers still send those to localhost, but httpx does not
    cookies = "; ".join(f"{cookie.name}={cookie.value}" for cookie in page.cookies.jar)
    answer = browser.post(
        html.unescape(form[1]), data={"username": username, "password": PASSWORD}, headers={"Cookie": cookies}
    )
    assert answer.status_code == 302, answer.text
    return answer


def sign_in(username: str) -> dict:
    """Sign a person in as a browser does: authorization code with PKCE, through Keycloak's own login page."""
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    with httpx.Client() as browser:
        query = {
            "response_type": "code",
            "client_id": "oms-ui",
            "redirect_uri": REDIRECT,
            "scope": "openid profile email",
            "state": "s",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        }
        answer = type_password(browser, str(httpx.URL(f"{REALM}/protocol/openid-connect/auth", params=query)), username)
        code = parse_qs(urlparse(answer.headers["location"]).query)["code"][0]
        exchange = {
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": REDIRECT,
            "client_id": "oms-ui",
            "code_verifier": verifier,
        }
        return browser.post(TOKENS, data=exchange).raise_for_status().json()


def service_token(client_id: str, secret: str) -> str:
    form = {"grant_type": "client_credentials"}
    return httpx.post(TOKENS, data=form, auth=(client_id, secret)).raise_for_status().json()["access_token"]


def bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def admin():
    """Keycloak's administration API for the realm."""
    form = {"grant_type": "password", "client_id": "admin-cli", "username": "admin", "password": "admin"}
    token = httpx.post(f"{URL}/realms/master/protocol/openid-connect/token", data=form).raise_for_status().json()
    with httpx.Client(base_url=f"{URL}/admin/realms/oms", headers=bearer(token["access_token"])) as client:
        yield client


@pytest.fixture
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("AUTH_MODE", "oidc")
    monkeypatch.setenv("OIDC_ISSUER", REALM)
    monkeypatch.setenv("OIDC_AUDIENCE", "oms-api")
    monkeypatch.setenv("OIDC_USER_CLAIM", "preferred_username")
    monkeypatch.setenv("API_DB_DIR", str(tmp_path))
    monkeypatch.setenv("ENTITLEMENTS_DB_PATH", str(tmp_path / "entitlements.db"))
    monkeypatch.setenv("API_ENFORCE_ENTITLEMENTS", "true")
    for name in ("OIDC_JWKS_URL", "OIDC_TENANT_CLAIM", "TENANT_ID", "DATABASE_URL"):
        monkeypatch.delenv(name, raising=False)
    connection = get_db_connection()
    initialize_db(connection)
    for user, role in ((SALES, "Sales"), (TRADER, "Trader"), (AGENT, "AI Agent")):
        update_user_role(connection, user, role)
    connection.close()
    grant_credit(str(tmp_path / "credit_data.db"))


@pytest.fixture
def api(settings):
    with TestClient(create_app()) as client:
        yield client


def test_people_act_as_themselves(api):
    sales, trader = (bearer(sign_in(user)["access_token"]) for user in (SALES, TRADER))
    assert api.get("/api/v1/me", headers=sales).json()["user_id"] == SALES
    order = api.post("/api/v1/orders", json=_ORDER, headers={**sales, "X-User-Id": TRADER})
    assert order.status_code == 201, order.text
    path = f"/api/v1/orders/{order.json()['order_id']}"
    assert api.patch(path, json={"status": "Working"}, headers=sales).status_code == 403
    assert api.patch(path, json={"status": "Working"}, headers=trader).status_code == 200


def test_an_agent_can_draft_and_nothing_more(api):
    credentials = ClientCredentialsAuth(TOKENS, "oms-agent", "agent-secret-for-local-use")
    with httpx.Client(auth=credentials) as mcp_server:
        sent = mcp_server.get(f"{REALM}/.well-known/openid-configuration").request
    agent = {"Authorization": sent.headers["Authorization"]}
    assert api.get("/api/v1/me", headers=agent).json()["user_id"] == AGENT
    assert api.post("/api/v1/orders", json=_ORDER, headers=agent).status_code == 403
    proposal = api.post("/api/v1/proposals", json={**_ORDER, "source_text": "buy 10k"}, headers=agent)
    assert proposal.status_code == 201
    confirm = f"/api/v1/proposals/{proposal.json()['proposal_id']}/confirm"
    assert api.post(confirm, headers=agent).status_code == 403
    assert api.post(confirm, headers=bearer(sign_in(SALES)["access_token"])).status_code == 201


def test_other_tokens_from_the_same_provider_are_refused(api):
    tokens = sign_in(TRADER)
    for other in (
        service_token("other-app", "other-secret-for-local-use"),
        tokens["id_token"],
        tokens["refresh_token"],
    ):
        assert api.get("/api/v1/me", headers=bearer(other)).status_code == 401


def test_a_browser_websocket_takes_the_token(api):
    with api.websocket_connect("/ws/orders", subprotocols=["bearer", sign_in(TRADER)["access_token"]]) as ws:
        assert ws.receive_json()["type"] == "orders.snapshot"


def test_another_customers_people_are_refused(settings, monkeypatch):
    monkeypatch.setenv("OIDC_TENANT_CLAIM", "tenant")  # the realm puts tenant=acme in every token
    token = bearer(sign_in(TRADER)["access_token"])
    for tenant, status in (("acme", 200), ("globex", 401)):
        monkeypatch.setenv("TENANT_ID", tenant)
        with TestClient(create_app()) as client:
            assert client.get("/api/v1/me", headers=token).status_code == status


def test_someone_cannot_take_over_an_address_by_typing_it_in(admin):
    verifier = TokenVerifier(issuer=REALM, audience="oms-api", user_claim="email")
    assert verifier.verify(sign_in(TRADER)["access_token"]) == TRADER
    name = f"mallory-{secrets.token_hex(4)}"
    person = {
        "username": name,
        "email": f"{name}@example.com",
        "emailVerified": False,
        "firstName": "Mallory",
        "lastName": "Test",
        "enabled": True,
        "credentials": [{"type": "password", "value": PASSWORD}],
    }
    created = admin.post("/users", json=person).raise_for_status()
    try:
        with pytest.raises(TokenError, match="not been verified"):
            verifier.verify(sign_in(name)["access_token"])
    finally:
        httpx.delete(created.headers["location"], headers=admin.headers)


def test_keys_can_be_changed_and_withdrawn(admin, monkeypatch):
    from hgraph_sign_in import tokens

    monkeypatch.setattr(tokens, "_KEY_LIFESPAN", 2.0)
    monkeypatch.setattr(tokens, "_UNKNOWN_KEY_COOLDOWN", 0.0)
    verifier = TokenVerifier(issuer=REALM, audience="oms-api", user_claim="preferred_username")
    before = sign_in(TRADER)["access_token"]
    assert verifier.verify(before) == TRADER

    realm_id = admin.get("").raise_for_status().json()["id"]
    key = {
        "name": f"rotated-{secrets.token_hex(4)}",
        "providerId": "rsa-generated",
        "providerType": "org.keycloak.keys.KeyProvider",
        "parentId": realm_id,
        "config": {"priority": ["1000"], "enabled": ["true"], "active": ["true"], "algorithm": ["RS256"]},
    }
    created = admin.post("/components", json=key).raise_for_status().headers["location"]
    try:
        rotated = sign_in(TRADER)["access_token"]
        assert jwt.get_unverified_header(rotated)["kid"] != jwt.get_unverified_header(before)["kid"]
        assert verifier.verify(rotated) == TRADER
        assert verifier.verify(before) == TRADER  # still published, so nobody is signed out
    finally:
        httpx.delete(created, headers=admin.headers).raise_for_status()
    time.sleep(2.1)
    with pytest.raises(TokenError, match="could not be verified"):
        verifier.verify(rotated)


def test_a_product_with_its_own_server_signs_people_in(admin, monkeypatch):
    monkeypatch.setattr("hgraph_sign_in.browser._CHECK_EVERY", 0.0)  # asks Keycloak every time
    settings = {
        "OIDC_ISSUER": REALM,
        "OIDC_CLIENT_ID": "position-tool",
        "OIDC_CLIENT_SECRET": "position-secret-for-local-use",
        "OIDC_USER_CLAIM": "preferred_username",
    }
    home = "http://localhost:8020"
    product = sign_in_from_env(redirect_uri=f"{home}/auth/callback", signed_out_uri=f"{home}/signed-out", env=settings)

    def come_in(browser: httpx.Client) -> str:
        page, state = product.begin()
        answer = type_password(browser, page, TRADER)
        return product.complete(dict(parse_qsl(urlparse(answer.headers["location"]).query)), state)

    with httpx.Client() as browser:
        session = come_in(browser)
        person = product.person(session)
        assert person and (person.user_id, person.name) == (TRADER, "Terry Trader")
        assert product.person(session)  # with the refresh token that replaced the first
        signed_out = httpx.get(product.end(session))
        assert (signed_out.status_code, signed_out.headers["location"]) == (302, f"{home}/signed-out")

    with httpx.Client() as browser:
        session = come_in(browser)
        user = admin.get("/users", params={"username": TRADER}).raise_for_status().json()[0]
        admin.put(f"/users/{user['id']}", json={**user, "enabled": False}).raise_for_status()
        try:
            assert product.person(session) is None  # the company has switched their account off
        finally:
            admin.put(f"/users/{user['id']}", json={**user, "enabled": True}).raise_for_status()
