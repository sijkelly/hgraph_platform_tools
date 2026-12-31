"""
Signing people in to a product whose own server draws its pages.

The server sends the browser to the company's identity provider, exchanges the code that comes back for tokens, and
keeps them.  The browser only ever holds a random session ID, in a cookie that scripts cannot read.  This is the
OpenID Connect authorization code flow with PKCE.  It works with any web server: the caller sets the cookies.

Every few minutes the provider is asked whether the person may still come in, so that someone who leaves the company
loses access without anybody having to remember this product.
"""

import base64
import hashlib
import json
import logging
import os
import secrets
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Mapping
from urllib.parse import quote, urlencode

from hgraph_sign_in.tokens import TokenError, TokenServiceError, TokenVerifier, read_discovery, require_http_url

__all__ = ("BrowserSignIn", "Person", "sign_in_from_env")

logger = logging.getLogger(__name__)

_HTTP_TIMEOUT = 10
_TIME_TO_SIGN_IN = 600.0
_MOST_PENDING = 10_000  # anybody can start to sign in, so it must not fill the memory
# How often the provider is asked whether a person may still come in, and for how long its silence is put up with
_CHECK_EVERY = 300.0
_OUTAGE_GRACE = 3600.0
_OUTAGE_RETRY = 30.0
# A working day. Then the provider is asked again, which most people will not notice
_LONGEST_SESSION = 12 * 3600.0


class _Refused(TokenError):
    """The provider answered, and will not give a token."""


@dataclass(frozen=True, kw_only=True)
class Person:
    """Who is signed in.

    :param user_id: What to give access to.  Never changes hands, if the provider is set up as docs/sign-in.md says.
    :param name: To show on the screen, and for nothing else: people can often change it.
    """

    user_id: str
    name: str


@dataclass(frozen=True, kw_only=True)
class _Pending:
    verifier: str
    nonce: str
    started: float


@dataclass(kw_only=True)
class _Session:
    person: Person
    id_token: str
    refresh_token: str
    ends: float
    confirmed: float  # when the provider last said that this person may come in
    check_at: float
    lock: threading.Lock = field(default_factory=threading.Lock)


class BrowserSignIn:
    """Signs people in at one identity provider and remembers who they are, in memory.

    After a restart everybody is sent to the provider again, which lets those still signed in there straight back.

    :param issuer: The provider's issuer URL.
    :param client_id: What the provider knows this product as.
    :param redirect_uri: Where the provider sends the browser back to; must be registered there.
    :param client_secret: Empty if the provider was not told to give one.
    :param signed_out_uri: Where the browser goes after signing out; must be registered at the provider as well.
    :param verifier: Checks ID tokens, whose audience is the client ID.
    """

    def __init__(
        self,
        *,
        issuer: str,
        client_id: str,
        redirect_uri: str,
        signed_out_uri: str,
        verifier: TokenVerifier,
        client_secret: str = "",
        scope: str = "openid profile",
    ):
        self._issuer = issuer
        self._client_id = client_id
        self._client_secret = client_secret
        self._redirect_uri = redirect_uri
        self._signed_out_uri = signed_out_uri
        self._scope = scope
        self._verifier = verifier
        self._pages: dict[str, Any] = {}
        self._pending: dict[str, _Pending] = {}
        self._sessions: dict[str, _Session] = {}
        self._lock = threading.Lock()

    def begin(self, *, ask_again: bool = False) -> tuple[str, str]:
        """Return the provider's page to send the browser to, and a value to keep in a cookie until it comes back.

        :param ask_again: Whether to ask for credentials even if the provider remembers the person.
        :raises TokenServiceError: If the provider cannot be reached.
        """
        page = self._page("authorization_endpoint")
        now, state = time.monotonic(), secrets.token_urlsafe(32)
        pending = _Pending(verifier=secrets.token_urlsafe(48), nonce=secrets.token_urlsafe(32), started=now)
        with self._lock:
            # The oldest come first
            while self._pending:
                oldest = next(iter(self._pending))
                if len(self._pending) < _MOST_PENDING and now - self._pending[oldest].started < _TIME_TO_SIGN_IN:
                    break
                del self._pending[oldest]
            self._pending[state] = pending
        digest = hashlib.sha256(pending.verifier.encode()).digest()
        query = {
            "response_type": "code",
            "client_id": self._client_id,
            "redirect_uri": self._redirect_uri,
            "scope": self._scope,
            "state": state,
            "nonce": pending.nonce,
            "code_challenge": base64.urlsafe_b64encode(digest).rstrip(b"=").decode(),
            "code_challenge_method": "S256",
        }
        if ask_again:
            query["prompt"] = "login"
        return _with_query(page, query), state

    def complete(self, query: Mapping[str, str], state: str) -> str:
        """Finish signing in, and return the session ID to keep in a cookie.

        :param query: What the provider sent back in the address.
        :param state: The cookie from :meth:`begin`, which shows that this browser is the one that started.
        :raises TokenError: If the person may not come in.  The message is safe to show.
        :raises TokenServiceError: If the provider cannot be reached.
        """
        if not state or not secrets.compare_digest(query.get("state", "").encode(), state.encode()):
            raise TokenError("this sign-in was not started in this browser, or was started again since")
        with self._lock:
            pending = self._pending.pop(state, None)  # one use only
        if pending is None or time.monotonic() - pending.started > _TIME_TO_SIGN_IN:
            raise TokenError("this sign-in took too long")
        if not query.get("code"):
            logger.info("The provider refused a sign-in: %r", query.get("error"))
            raise TokenError("the identity provider did not let you in")
        answer = self._ask_for_token(
            {
                "grant_type": "authorization_code",
                "code": query["code"],
                "redirect_uri": self._redirect_uri,
                "code_verifier": pending.verifier,
            }
        )
        id_token = str(answer.get("id_token") or "")
        claims = self._verifier.claims(id_token)
        if not secrets.compare_digest(str(claims.get("nonce", "")).encode(), pending.nonce.encode()):
            raise TokenError("the token was not issued for this sign-in")
        user_id = self._verifier.user(claims)
        now, session_id = time.monotonic(), secrets.token_urlsafe(32)
        refresh_token = str(answer.get("refresh_token") or "")
        # Without a refresh token there is no asking again, so the person is only trusted as long as the token is
        lasts = _LONGEST_SESSION if refresh_token else min(claims["exp"] - time.time(), _LONGEST_SESSION)
        session = _Session(
            person=Person(user_id=user_id, name=str(claims.get("name") or user_id)),
            id_token=id_token,
            refresh_token=refresh_token,
            ends=now + lasts,
            confirmed=now,
            check_at=now + _CHECK_EVERY,
        )
        with self._lock:
            for over in [each for each, found in self._sessions.items() if found.ends <= now]:
                del self._sessions[over]
            self._sessions[session_id] = session
        return session_id

    def person(self, session_id: str) -> Person | None:
        """Return who a session belongs to, or ``None`` if it is over and they have to sign in."""
        with self._lock:
            session = self._sessions.get(session_id)
        if session is None:
            return None
        with session.lock:  # a refresh token may work only once
            now = time.monotonic()
            if now < session.ends and session.refresh_token and now >= session.check_at:
                self._check(session, now)
            if now < session.ends:
                return session.person
        with self._lock:
            self._sessions.pop(session_id, None)
        return None

    def end(self, session_id: str) -> str:
        """Sign a person out, and return where to send the browser so that the provider signs them out as well."""
        with self._lock:
            session = self._sessions.pop(session_id, None)
        if session is None:
            return self._signed_out_uri
        with session.lock:
            session.ends = 0.0  # for a request that already has it in hand
        try:
            page = self._page("end_session_endpoint")
        except TokenServiceError:  # not every provider has one
            return self._signed_out_uri
        return _with_query(
            page,
            {
                "client_id": self._client_id,
                "id_token_hint": session.id_token,
                "post_logout_redirect_uri": self._signed_out_uri,
            },
        )

    def _check(self, session: _Session, now: float) -> None:
        """Ask the provider whether the person may still come in, and end their session if not."""
        try:
            answer = self._ask_for_token({"grant_type": "refresh_token", "refresh_token": session.refresh_token})
            if id_token := str(answer.get("id_token") or ""):  # a provider need not send another
                if self._verifier.verify(id_token) != session.person.user_id:
                    raise TokenError("the token is for somebody else")
                session.id_token = id_token
        except TokenServiceError as exc:
            logger.warning("Could not check that %s may still come in: %s", session.person.user_id, exc)
            session.check_at = now + _OUTAGE_RETRY
            if now - session.confirmed > _OUTAGE_GRACE:
                session.ends = now
        except TokenError as exc:
            logger.info("%s has to sign in again: %s", session.person.user_id, exc)
            session.ends = now
        else:
            session.refresh_token = str(answer.get("refresh_token") or session.refresh_token)
            session.confirmed, session.check_at = now, now + _CHECK_EVERY

    def _page(self, name: str) -> str:
        if not self._pages:
            self._pages = read_discovery(self._issuer)
        try:
            return require_http_url(str(self._pages.get(name, "")), f"The provider's {name}")
        except ValueError as exc:
            raise TokenServiceError(str(exc)) from exc

    def _ask_for_token(self, form: Mapping[str, str]) -> dict[str, Any]:
        request = urllib.request.Request(self._page("token_endpoint"), headers={"Accept": "application/json"})
        if self._client_secret:
            pair = f"{quote(self._client_id, safe='')}:{quote(self._client_secret, safe='')}"
            request.add_header("Authorization", "Basic " + base64.b64encode(pair.encode()).decode())
            request.data = urlencode(form).encode()
        else:
            request.data = urlencode({**form, "client_id": self._client_id}).encode()
        try:
            with urllib.request.urlopen(request, timeout=_HTTP_TIMEOUT) as response:
                answer = json.load(response)
        except urllib.error.HTTPError as exc:
            if exc.code < 500 and exc.code != 429:
                raise _Refused(f"the identity provider did not issue a token (HTTP {exc.code})") from None
            raise TokenServiceError(f"The identity provider answered HTTP {exc.code}") from exc
        except (OSError, ValueError) as exc:
            raise TokenServiceError(f"The identity provider cannot be reached: {type(exc).__name__}") from exc
        if not isinstance(answer, dict):
            raise TokenServiceError("The identity provider's answer could not be read")
        return answer


def _with_query(url: str, query: Mapping[str, str]) -> str:
    return url + ("&" if "?" in url else "?") + urlencode(query)


def sign_in_from_env(*, redirect_uri: str, signed_out_uri: str, env: Mapping[str, str] | None = None) -> BrowserSignIn:
    """Build the sign-in from the settings that every product shares.

    ``OIDC_ISSUER`` and ``OIDC_CLIENT_ID`` are needed.  ``OIDC_CLIENT_SECRET``, ``OIDC_SCOPE``, ``OIDC_USER_CLAIM``,
    ``OIDC_JWKS_URL``, and ``OIDC_TENANT_CLAIM`` with ``TENANT_ID``, are not.

    :raises ValueError: If a setting is missing or wrong, so that a product refuses to start without sign-in.
    """
    env = os.environ if env is None else env
    issuer, client_id = env.get("OIDC_ISSUER", ""), env.get("OIDC_CLIENT_ID", "")
    if not issuer or not client_id:
        raise ValueError("Sign-in needs OIDC_ISSUER and OIDC_CLIENT_ID")
    verifier = TokenVerifier(
        issuer=issuer,
        audience=client_id,
        user_claim=env.get("OIDC_USER_CLAIM", ""),
        jwks_url=env.get("OIDC_JWKS_URL", ""),
        tenant_claim=env.get("OIDC_TENANT_CLAIM", ""),
        tenant=env.get("TENANT_ID", ""),
    )
    return BrowserSignIn(
        issuer=issuer,
        client_id=client_id,
        client_secret=env.get("OIDC_CLIENT_SECRET", ""),
        redirect_uri=redirect_uri,
        signed_out_uri=signed_out_uri,
        scope=env.get("OIDC_SCOPE") or "openid profile",
        verifier=verifier,
    )
