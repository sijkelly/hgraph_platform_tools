"""Tests for signing in through a product's own server, against a stand-in identity provider."""

import base64
import hashlib
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qsl, urlsplit

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from hgraph_sign_in import TokenError, TokenServiceError, sign_in_from_env

_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
CLIENT, SECRET = "position-tool", "a secret/with:signs"
BACK, SIGNED_OUT = "https://positions.example.test/auth/callback", "https://positions.example.test/signed-out"


class Provider:
    """Issues tokens as an identity provider does, and can be told to refuse or to fail."""

    def __init__(self, server):
        self.url = f"http://127.0.0.1:{server.server_port}"
        self.asked: list[dict[str, str]] = []
        self.authorization = None
        self.status = 200
        self.refresh_tokens = True
        self.claims: dict[str, object] = {}
        self.has_sign_out = True

    def discovery(self):
        pages = {"issuer": self.url, "jwks_uri": f"{self.url}/keys", "token_endpoint": f"{self.url}/token"}
        pages["authorization_endpoint"] = f"{self.url}/authorize?realm=x"
        return {**pages, "end_session_endpoint": f"{self.url}/sign-out"} if self.has_sign_out else pages

    def keys(self):
        jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(_KEY.public_key()))
        return {"keys": [{**jwk, "kid": "k1", "use": "sig", "alg": "RS256"}]}

    def token(self, form):
        self.asked.append(form)
        now = int(time.time())
        claims = {"iss": self.url, "aud": CLIENT, "sub": "u1", "name": "Terry", "exp": now + 300, **self.claims}
        answer = {"id_token": jwt.encode(claims, _KEY, algorithm="RS256", headers={"kid": "k1"})}
        return {**answer, "refresh_token": f"r{len(self.asked)}"} if self.refresh_tokens else answer


@pytest.fixture
def provider():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self._answer(200, found.discovery() if "openid-configuration" in self.path else found.keys())

        def do_POST(self):
            form = dict(parse_qsl(self.rfile.read(int(self.headers["Content-Length"])).decode()))
            found.authorization = self.headers.get("Authorization")
            self._answer(found.status, found.token(form))

        def _answer(self, status, document):
            body = json.dumps(document).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    found = Provider(server)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    yield found
    server.shutdown()
    server.server_close()
    thread.join()


@pytest.fixture
def clock(monkeypatch):
    class Clock:
        now = 1000.0

    monkeypatch.setattr(time, "monotonic", lambda: Clock.now)
    return Clock


def make(provider, **env):
    env = {"OIDC_ISSUER": provider.url, "OIDC_CLIENT_ID": CLIENT, "OIDC_CLIENT_SECRET": SECRET, **env}
    return sign_in_from_env(redirect_uri=BACK, signed_out_uri=SIGNED_OUT, env=env)


def go_to_provider(sign_in, provider, **options):
    """Start to sign in, as the browser does, and return what the provider was asked for."""
    page, state = sign_in.begin(**options)
    asked = dict(parse_qsl(urlsplit(page).query))
    provider.claims.setdefault("nonce", asked["nonce"])
    return asked, state


def sign_in_as_terry(sign_in, provider):
    _, state = go_to_provider(sign_in, provider)
    return sign_in.complete({"code": "c1", "state": state}, state)


def test_a_person_signs_in(provider):
    sign_in = make(provider)
    asked, state = go_to_provider(sign_in, provider)
    assert (asked["realm"], asked["client_id"], asked["redirect_uri"], asked["state"]) == ("x", CLIENT, BACK, state)
    person = sign_in.person(sign_in.complete({"code": "c1", "state": state}, state))
    assert (person.user_id, person.name) == ("u1", "Terry")
    sent = provider.asked[0]
    assert (sent["code"], sent["redirect_uri"]) == ("c1", BACK)
    digest = base64.urlsafe_b64encode(hashlib.sha256(sent["code_verifier"].encode()).digest()).rstrip(b"=")
    assert asked["code_challenge"] == digest.decode()
    pair = base64.b64decode(provider.authorization.removeprefix("Basic ")).decode()
    assert pair == "position-tool:a%20secret%2Fwith%3Asigns"


def test_without_a_secret_the_client_only_names_itself(provider):
    sign_in_as_terry(make(provider, OIDC_CLIENT_SECRET=""), provider)
    assert provider.authorization is None
    assert provider.asked[0]["client_id"] == CLIENT


def test_asking_again_makes_the_provider_ask_for_credentials(provider):
    sign_in = make(provider)
    assert "prompt" not in go_to_provider(sign_in, provider)[0]
    assert go_to_provider(sign_in, provider, ask_again=True)[0]["prompt"] == "login"


@pytest.mark.parametrize("cookie,sent", [("", ""), ("", None), ("another", None), (None, "another")])
def test_another_browsers_sign_in_is_refused(provider, cookie, sent):
    sign_in = make(provider)
    _, state = go_to_provider(sign_in, provider)
    with pytest.raises(TokenError, match="not started in this browser"):
        sign_in.complete({"code": "c1", "state": state if sent is None else sent}, state if cookie is None else cookie)
    assert provider.asked == []


def test_a_sign_in_works_once(provider):
    sign_in = make(provider)
    _, state = go_to_provider(sign_in, provider)
    sign_in.complete({"code": "c1", "state": state}, state)
    with pytest.raises(TokenError):
        sign_in.complete({"code": "c1", "state": state}, state)


def test_a_sign_in_left_for_too_long_is_refused(provider, clock):
    sign_in = make(provider)
    _, state = go_to_provider(sign_in, provider)
    clock.now += 601
    with pytest.raises(TokenError, match="too long"):
        sign_in.complete({"code": "c1", "state": state}, state)


def test_a_flood_of_sign_ins_is_not_kept(provider, monkeypatch):
    monkeypatch.setattr("hgraph_sign_in.browser._MOST_PENDING", 3)
    sign_in = make(provider)
    states = [sign_in.begin()[1] for _ in range(5)]
    assert list(sign_in._pending) == states[-3:]


def test_the_provider_says_no(provider):
    sign_in = make(provider)
    _, state = go_to_provider(sign_in, provider)
    with pytest.raises(TokenError, match="did not let you in"):
        sign_in.complete({"error": "access_denied", "state": state}, state)


@pytest.mark.parametrize(
    "claims,env,why",
    [
        ({"nonce": "another"}, {}, "not issued for this sign-in"),
        ({"aud": "another-app"}, {}, "not issued for this"),
        ({"exp": 1}, {}, "expired"),
        ({"tid": "globex"}, {"OIDC_TENANT_CLAIM": "tid", "TENANT_ID": "acme"}, "different organisation"),
        ({}, {"OIDC_USER_CLAIM": "oid"}, "no 'oid' claim"),
    ],
)
def test_a_token_that_is_not_for_this_is_refused(provider, claims, env, why):
    provider.claims = claims
    with pytest.raises(TokenError, match=why):
        sign_in_as_terry(make(provider, **env), provider)


def test_someone_who_leaves_the_company_is_out_within_minutes(provider, clock):
    sign_in = make(provider)
    session = sign_in_as_terry(sign_in, provider)
    clock.now += 299
    assert sign_in.person(session)
    assert len(provider.asked) == 1
    clock.now += 2
    assert sign_in.person(session)
    assert provider.asked[1] == {"grant_type": "refresh_token", "refresh_token": "r1"}
    provider.status = 400
    clock.now += 301
    assert sign_in.person(session) is None
    assert provider.asked[2]["refresh_token"] == "r2"  # the provider had replaced it
    provider.status = 200
    assert sign_in.person(session) is None


def test_a_session_never_becomes_somebody_elses(provider, clock):
    sign_in = make(provider)
    session = sign_in_as_terry(sign_in, provider)
    provider.claims["sub"] = "u2"
    clock.now += 301
    assert sign_in.person(session) is None


def test_people_carry_on_for_an_hour_while_the_provider_is_down(provider, clock):
    sign_in = make(provider)
    session = sign_in_as_terry(sign_in, provider)
    provider.status = 503
    clock.now += 301
    for _ in range(5):
        assert sign_in.person(session)
    assert len(provider.asked) == 2  # not once for every request
    clock.now += 3300
    assert sign_in.person(session) is None


def test_a_session_ends_after_a_working_day(provider, clock):
    sign_in = make(provider)
    session = sign_in_as_terry(sign_in, provider)
    clock.now += 12 * 3600
    assert sign_in.person(session) is None


def test_without_a_refresh_token_a_session_lasts_as_long_as_its_token(provider, clock):
    provider.refresh_tokens = False
    sign_in = make(provider)
    session = sign_in_as_terry(sign_in, provider)
    clock.now += 290
    assert sign_in.person(session)
    clock.now += 20
    assert sign_in.person(session) is None


def test_signing_out_ends_the_providers_session_too(provider):
    sign_in = make(provider)
    session = sign_in_as_terry(sign_in, provider)
    page = urlsplit(sign_in.end(session))
    query = dict(parse_qsl(page.query))
    assert (page.path, query["post_logout_redirect_uri"], query["client_id"]) == ("/sign-out", SIGNED_OUT, CLIENT)
    assert query["id_token_hint"]
    assert sign_in.person(session) is None
    assert sign_in.end(session) == SIGNED_OUT


def test_signing_out_where_the_provider_has_no_page_for_it(provider):
    provider.has_sign_out = False
    sign_in = make(provider)
    session = sign_in_as_terry(sign_in, provider)
    assert sign_in.end(session) == SIGNED_OUT
    assert sign_in.person(session) is None


def test_a_provider_that_cannot_be_reached_is_not_a_refusal():
    env = {"OIDC_ISSUER": "http://127.0.0.1:9", "OIDC_CLIENT_ID": CLIENT}
    sign_in = sign_in_from_env(redirect_uri=BACK, signed_out_uri=SIGNED_OUT, env=env)
    with pytest.raises(TokenServiceError):
        sign_in.begin()


@pytest.mark.parametrize(
    "env",
    [
        {},
        {"OIDC_ISSUER": "https://idp.example.test"},
        {"OIDC_CLIENT_ID": CLIENT},
        {"OIDC_ISSUER": "file:///etc/passwd", "OIDC_CLIENT_ID": CLIENT},
        {"OIDC_ISSUER": "https://idp.example.test", "OIDC_CLIENT_ID": CLIENT, "OIDC_TENANT_CLAIM": "tid"},
    ],
)
def test_missing_or_wrong_settings_stop_it_starting(env):
    with pytest.raises(ValueError):
        sign_in_from_env(redirect_uri=BACK, signed_out_uri=SIGNED_OUT, env=env)
