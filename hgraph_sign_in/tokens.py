"""
Verification of OpenID Connect tokens.

A company's identity provider issues a token to each person who signs in.
:class:`TokenVerifier` checks the token's signature against the provider's
published keys, its issuer, audience and expiry, and returns the user it
identifies.  The user ID is whatever the configured claim holds (``sub`` by
default), and is the ID a product knows the user by.

Only asymmetric signature algorithms are accepted, so a token can never be
verified with a shared secret or with no signature at all.
"""

import json
import logging
import threading
import time
import urllib.request
from typing import Any, Callable, Mapping
from urllib.parse import urlparse

import jwt

__all__ = ("ALGORITHMS", "TokenError", "TokenServiceError", "TokenVerifier", "read_discovery", "require_http_url")

logger = logging.getLogger(__name__)

ALGORITHMS = ("RS256", "RS384", "RS512", "PS256", "PS384", "PS512", "ES256", "ES384", "ES512")

_DISCOVERY_PATH = "/.well-known/openid-configuration"
_HTTP_TIMEOUT = 10
# How long the provider's keys are used before asking for them again, so one it withdraws stops working
_KEY_LIFESPAN = 300.0
# How soon an unknown key makes us ask again: soon after a rotation, but not on every made-up token
_UNKNOWN_KEY_COOLDOWN = 5.0
# If the provider cannot be reached, how long keys it published before stay good, and how often to try it
_OUTAGE_GRACE = 3600.0
_OUTAGE_RETRY = 30.0


class TokenError(Exception):
    """The token is not acceptable. The message says why and is safe to return to the caller."""


class TokenServiceError(Exception):
    """The token could not be checked because the identity provider's keys were unavailable."""


def require_http_url(url: str, what: str) -> str:
    """Return the URL, or raise a ``ValueError`` if it is of another kind, such as a file."""
    if urlparse(url).scheme not in ("http", "https"):
        raise ValueError(f"{what} must be an http(s) URL")
    return url


def read_discovery(issuer: str) -> dict[str, Any]:
    """Return the document in which a provider says where its other pages are.

    :raises TokenServiceError: If it could not be read.
    """
    url = require_http_url(issuer, "The issuer").rstrip("/") + _DISCOVERY_PATH
    try:
        with urllib.request.urlopen(url, timeout=_HTTP_TIMEOUT) as response:
            found = json.load(response)
        if not isinstance(found, dict):
            raise ValueError("not a discovery document")
    except Exception as exc:
        raise TokenServiceError(f"Could not read {url}: {type(exc).__name__}") from exc
    return found


class TokenVerifier:
    """Verifies bearer tokens from one identity provider.

    :param issuer: The provider's issuer URL; must equal the token's ``iss`` claim exactly.
    :param audience: What the provider knows this product as; must be in the token's ``aud`` claim.
    :param user_claim: The claim holding the user ID.
    :param jwks_url: Where the provider publishes its signing keys.  If empty, it is read from the
        provider's discovery document on first use.
    :param tenant_claim: A claim naming the organisation the user belongs to (for example ``tid`` or
        ``org_id``).  If given, it must equal ``tenant``, so that a token the same provider issued
        to another organisation is refused.
    :param tenant: The organisation this deployment serves; required with ``tenant_claim``.
    :param key_resolver: Returns the verification key for a token, replacing the JWKS lookup.
    :param leeway: Clock skew, in seconds, tolerated when checking expiry.
    """

    def __init__(
        self,
        *,
        issuer: str,
        audience: str,
        user_claim: str = "sub",
        jwks_url: str = "",
        tenant_claim: str = "",
        tenant: str = "",
        key_resolver: Callable[[str], Any] | None = None,
        leeway: float = 30.0,
    ):
        if not issuer or not audience:
            raise ValueError("Token verification needs both an issuer and an audience")
        if tenant_claim and not tenant:
            raise ValueError("a tenant claim can only be checked when TENANT_ID is set")
        if key_resolver is None:
            require_http_url(jwks_url or issuer, "The JWKS URL" if jwks_url else "The issuer")
        self.issuer = issuer
        self.audience = audience
        self.user_claim = user_claim or "sub"
        self.tenant_claim = tenant_claim
        self.tenant = tenant
        self.leeway = leeway
        self._jwks_url = jwks_url
        self._key_resolver = key_resolver
        self._jwks_client: Any = None
        self._seen_keys: dict[str, tuple[Any, float]] = {}  # key ID -> the key, and when the provider last had it
        self._retry_at = 0.0
        self._lock = threading.Lock()

    def verify(self, token: str) -> str:
        """Return the user ID a token identifies.  Raises what :meth:`claims` does."""
        return self.user(self.claims(token))

    def claims(self, token: str) -> dict[str, Any]:
        """Return what a token says, once it has been checked.

        :raises TokenError: If the token is malformed, wrongly signed, expired, or not for this API.
        :raises TokenServiceError: If the provider's signing keys could not be fetched.
        """
        try:
            key = self._key_resolver(token) if self._key_resolver else self._signing_key(token)
            claims: dict[str, Any] = jwt.decode(
                token,
                key,
                algorithms=list(ALGORITHMS),
                audience=self.audience,
                issuer=self.issuer,
                leeway=self.leeway,
                options={"require": ["exp", "iss", "aud"]},
            )
        except jwt.PyJWKClientConnectionError as exc:
            raise TokenServiceError(str(exc)) from exc
        except jwt.ExpiredSignatureError:
            raise TokenError("the token has expired") from None
        except jwt.InvalidAudienceError:
            raise TokenError("the token was not issued for this API") from None
        except jwt.InvalidIssuerError:
            raise TokenError("the token is from an issuer this API does not trust") from None
        except jwt.PyJWTError as exc:
            logger.info("Rejected token: %s: %s", type(exc).__name__, exc)
            raise TokenError("the token could not be verified") from None

        if self.tenant_claim and claims.get(self.tenant_claim) != self.tenant:
            raise TokenError("the token belongs to a different organisation")
        return claims

    def user(self, claims: Mapping[str, Any]) -> str:
        """Return the user ID that checked claims identify.

        :raises TokenError: If they do not name anyone, or only by an address that was not confirmed.
        """
        # Many providers let people type in their own address, so an unconfirmed one could be somebody else's
        if self.user_claim == "email" and claims.get("email_verified") is False:
            raise TokenError("the email address has not been verified")

        user_id = claims.get(self.user_claim)
        if not isinstance(user_id, str) or not user_id.strip():
            raise TokenError(f"the token has no '{self.user_claim}' claim")
        return user_id.strip()

    def _signing_key(self, token: str) -> Any:
        key_id = str(jwt.get_unverified_header(token).get("kid"))
        if time.monotonic() < self._retry_at:
            return self._key_during_outage(key_id)
        with self._lock:
            if self._jwks_client is None:
                self._jwks_client = jwt.PyJWKClient(
                    self._jwks_url or self._discover_jwks_url(),
                    lifespan=_KEY_LIFESPAN,
                    cooldown_duration=_UNKNOWN_KEY_COOLDOWN,
                    timeout=_HTTP_TIMEOUT,
                )
            client = self._jwks_client
        try:
            key = client.get_signing_key(key_id).key
        except jwt.PyJWKClientConnectionError as exc:
            logger.error("The identity provider's keys could not be fetched: %s", exc)
            self._retry_at = time.monotonic() + _OUTAGE_RETRY
            return self._key_during_outage(key_id)
        self._seen_keys[key_id] = (key, time.monotonic())
        return key

    def _key_during_outage(self, key_id: str) -> Any:
        """Return a key the provider published recently, so that people already signed in can carry on."""
        key, seen_at = self._seen_keys.get(key_id, (None, 0.0))
        if key is None or time.monotonic() - seen_at > _OUTAGE_GRACE:
            raise TokenServiceError("The identity provider cannot be reached")
        return key

    def _discover_jwks_url(self) -> str:
        try:
            return require_http_url(read_discovery(self.issuer)["jwks_uri"], "The provider's jwks_uri")
        except (KeyError, ValueError) as exc:
            raise TokenServiceError("The identity provider does not say where its keys are") from exc
