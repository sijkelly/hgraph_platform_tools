"""
How the API signs people in, from its settings.

In ``oidc`` mode the API accepts only requests carrying a bearer token issued by the configured identity provider.
The checking itself is in :mod:`hgraph_sign_in`, which other products use too.
"""

import os

from hgraph_api.config import api_config
from hgraph_api.services.tenancy import tenant_id
from hgraph_sign_in.tokens import TokenVerifier

__all__ = ("HEADER", "OIDC", "auth_settings", "verifier_from_settings")

# Authentication modes
HEADER = "header"  # trust the X-User-Id header; development only
OIDC = "oidc"  # require a bearer token from the configured identity provider


def _setting(name: str, default: str = "") -> str:
    return os.getenv(name) or api_config.get(name) or default


def auth_settings() -> tuple[str, TokenVerifier | None]:
    """Read the authentication mode and, for ``oidc``, build the verifier from the settings.

    :raises RuntimeError: If the mode is unknown or ``oidc`` is not fully configured, so that a
        misconfigured server refuses to start rather than run without authentication.
    """
    mode = _setting("AUTH_MODE", HEADER).strip().lower()
    if mode == HEADER:
        return HEADER, None
    if mode != OIDC:
        raise RuntimeError(f"AUTH_MODE must be '{HEADER}' or '{OIDC}', not '{mode}'")
    return OIDC, verifier_from_settings()


def verifier_from_settings() -> TokenVerifier:
    """Build the verifier from ``OIDC_ISSUER``, ``OIDC_AUDIENCE``, ``OIDC_USER_CLAIM`` and ``OIDC_JWKS_URL``.

    :raises RuntimeError: If the issuer or audience is missing or a URL is not http(s).
    """
    try:
        return TokenVerifier(
            issuer=_setting("OIDC_ISSUER"),
            audience=_setting("OIDC_AUDIENCE"),
            user_claim=_setting("OIDC_USER_CLAIM", "sub"),
            jwks_url=_setting("OIDC_JWKS_URL"),
            tenant_claim=_setting("OIDC_TENANT_CLAIM"),
            tenant=tenant_id(),
        )
    except ValueError as exc:
        raise RuntimeError(f"AUTH_MODE=oidc is not fully configured: {exc}") from exc
