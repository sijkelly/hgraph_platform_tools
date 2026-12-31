"""
Keeps the API to this computer while nobody has to sign in.

With ``AUTH_MODE=header`` the caller is whoever they say they are.  That is only safe if nobody else can call, so then
this answers no other computer, and no web site that happens to be open in a browser on this one.
"""

import ipaddress
import os
from urllib.parse import urlsplit

from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from hgraph_api.services.tokens import HEADER, auth_settings
from hgraph_oms.settings import switch

__all__ = ("LocalOnlyMiddleware", "check_exposure", "is_local_demo")

_HOW_TO = (
    "Set AUTH_MODE=oidc and the OIDC_* settings so that people sign in with their company (docs/sign-in.md). "
    "For a demo in a container that only this computer can reach, set LOCAL_DEMO=true instead"
)


def is_local_demo() -> bool:
    """Whether whoever runs this has said that nobody else can reach it.

    Needed in a container, where a caller on the same computer looks like another one.
    """
    return switch("LOCAL_DEMO", default=False)


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _is_nearby(url: str) -> bool:
    """Whether an address is this computer, or a container beside it.  No web site has a name without a dot."""
    try:
        host = urlsplit(url).hostname or ""
    except ValueError:
        return False
    return _is_loopback(host) or bool(host and "." not in host and ":" not in host)


def check_exposure(host: str) -> None:
    """Refuse to listen where other computers can call while nobody has to sign in.

    :param host: The address the server is about to listen on.
    :raises RuntimeError: If that would let anybody act as anyone.
    """
    mode, _ = auth_settings()
    if mode == HEADER and not _is_loopback(host) and not is_local_demo():
        raise RuntimeError(f"Nobody has to sign in (AUTH_MODE=header), so this will not listen on {host}. {_HOW_TO}")


class LocalOnlyMiddleware:
    """Refuses every request and WebSocket that did not come from this computer.  For ``header`` mode only."""

    def __init__(self, app: ASGIApp, *, local_demo: bool):
        self.app = app
        self.local_demo = local_demo

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket") or self._is_local(scope):
            await self.app(scope, receive, send)
        elif scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 1008})
        else:
            detail = f"Nobody has to sign in here, so only this computer is answered. {_HOW_TO}"
            await JSONResponse({"detail": detail}, status_code=403)(scope, receive, send)

    def _is_local(self, scope: Scope) -> bool:
        if not self.local_demo and not _is_loopback((scope.get("client") or ("",))[0]):
            return False
        headers = Headers(scope=scope)
        # A web site can point its own name at this computer, or open a WebSocket to it
        origin = headers.get("origin")
        return _is_nearby(f"//{headers.get('host', '')}") and (origin is None or _is_nearby(origin))
