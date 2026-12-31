"""
Authentication and entitlements middleware.

Who the caller is depends on the app's authentication mode:

* ``header`` (development): the ``X-User-Id`` header is trusted as given.
  WebSockets need none, because browsers cannot send it on one.  Only this
  computer is answered: see :mod:`hgraph_api.middleware.local_only`.
* ``oidc``: every request outside the public paths must carry a bearer token
  from the configured identity provider; ``X-User-Id`` is ignored.

Once the caller is known, the request is checked against their role in the
entitlements system, unless enforcement is switched off.  An AI agent is held to
reading and drafting whether or not it is.
"""

import asyncio
import logging
import re

from fastapi import FastAPI, Request, WebSocket
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.websockets import WebSocketState

from hgraph_api.services.tokens import HEADER, OIDC
from hgraph_oms.pre_trade import DRAFT_ONLY
from hgraph_api.services.credit_visibility import CREDIT_IS_HIDDEN, hides_credit
from hgraph_sign_in.tokens import TokenError, TokenServiceError

__all__ = ("AuthError", "AuthMiddleware", "auth_mode", "authenticate", "accept_websocket")

logger = logging.getLogger(__name__)

_WS_TOKEN_PROTOCOL = "bearer"
_WS_CHECK_SECONDS = 30.0  # how often an open WebSocket's token and role are checked again
_ws_checks: set[asyncio.Task] = set()

# The only paths that need no sign-in. tests/hgraph_api/test_closed_by_default.py has the same list, so that
# nothing joins it by accident.  WebSockets do not pass through here: each calls accept_websocket
_PUBLIC_PATHS = frozenset(
    {
        "/api/v1/health",
        "/api/v1/health/live",
        "/metrics",  # checks its own token
        # Not served in oidc mode
        "/docs",
        "/docs/oauth2-redirect",
        "/openapi.json",
        "/redoc",
    }
)

_VIEW = frozenset({"view_data"})
_STATUS = frozenset({"view_data", "view_system_status"})
_MANAGE = frozenset({"manage_settings"})
_ENTER = frozenset({"place_order"})
_EXECUTE = frozenset({"execute_trade"})
_CORRECT = frozenset({"correct_trade"})
_RESEND = frozenset({"resend_trade"})
_ENTER_OR_EXECUTE = _ENTER | _EXECUTE
_DRAFT = frozenset({"place_order", "propose_order"})
_NOTHING: frozenset[str] = frozenset()

_READ_METHODS = ("GET", "HEAD")

# Reads that need no role, so that a caller can find out what theirs is
_ANY_USER_PATHS = ("/api/v1/me", "/api/v1/entitlements")
_CREDIT_PATHS = re.compile(r"/api/v1/credit(/.*)?")
_ONE_PERSON = re.compile(r"/api/v1/entitlements/([^/]+)(/check/[^/]+)?")

_TRADE_PATHS = re.compile(r"/api/v1/trades(/.*)?")

# (method, path) -> actions, any one of which lets a user call it.  The order engine then checks exactly
# what each message does.  A write that is not listed here is refused.
_WRITE_RULES = tuple(
    (method, re.compile(pattern), actions)
    for method, pattern, actions in (
        ("POST", r"/api/v1/orders/?", _ENTER),
        ("POST", r"/api/v1/orders/parse-nlp", _DRAFT),
        ("PATCH", r"/api/v1/orders/[^/]+", _ENTER_OR_EXECUTE),
        ("POST", r"/api/v1/orders/[^/]+/fills", _EXECUTE),
        ("POST", r"/api/v1/orders/[^/]+/cancel", _ENTER_OR_EXECUTE),
        ("POST", r"/api/v1/trades/[^/]+/(correct|cancel)", _CORRECT),
        ("POST", r"/api/v1/trades/[^/]+/resend", _RESEND),
        ("POST", r"/api/v1/proposals/?", _DRAFT),
        ("POST", r"/api/v1/proposals/[^/]+/(confirm|dismiss)", _ENTER),
        ("POST", r"/api/v1/price-requests/?", _ENTER),
        ("POST", r"/api/v1/price-requests/[^/]+/(ask-again|order|withdraw)", _ENTER),
        ("POST", r"/api/v1/price-requests/[^/]+/(quote|decline)", _EXECUTE),
        ("POST", r"/api/v1/overrides/[^/]+/request-extension", _ENTER),
        ("POST", r"/api/v1/settings/(prices|fx-rates|people)", _MANAGE),
        # The engine always checks these, against the approvals this deployment needs
        ("POST", r"/api/v1/overrides/[^/]+/(approve|decline)(-extension)?", _NOTHING),
    )
)


def _required_actions(user_id: str, method: str, path: str) -> frozenset[str] | None:
    """Return the actions any one of which allows this request.

    Empty if any identified user may make it; ``None`` if nobody may.
    """
    if method in _READ_METHODS:
        if path == "/api/v1/status":
            return _STATUS
        if path.rstrip("/") in ("/api/v1/settings/people", "/api/v1/settings/changes"):
            return _MANAGE
        if _TRADE_PATHS.fullmatch(path):
            return _VIEW | _RESEND  # support has to see a refused trade to put it right
        if person := _ONE_PERSON.fullmatch(path):
            return _NOTHING if person[1] == user_id else _MANAGE
        return _NOTHING if path.rstrip("/") in _ANY_USER_PATHS else _VIEW
    for rule_method, pattern, actions in _WRITE_RULES:
        if method == rule_method and pattern.fullmatch(path):
            return actions
    return None


def _refusal(user_id: str, held: frozenset[str], method: str, path: str, *, enforce: bool) -> str:
    """Return why the user may not make this request, or an empty string.

    :param held: The actions the user's role allows; empty if they have no role.
    :param enforce: Whether entitlements are enforced.  AI agents are held to drafting either way.
    """
    needed = _required_actions(user_id, method, path)
    if DRAFT_ONLY in held and method not in _READ_METHODS and needed != _DRAFT:
        return (
            f"'{user_id}' is an AI agent: it can draft an order for a person to confirm, but not decide or change one"
        )
    if not enforce or needed == _NOTHING:
        return ""
    if needed is None:
        return f"{method} {path} is not allowed"
    if _CREDIT_PATHS.fullmatch(path) and hides_credit(held):
        return CREDIT_IS_HIDDEN
    if needed & held:
        return ""
    wanted = " or ".join(f"'{action}'" for action in sorted(needed))
    return f"User '{user_id}' lacks permission {wanted}" + ("" if held else ": they have not been given a role")


class AuthError(Exception):
    """The caller could not be identified."""

    def __init__(self, status_code: int, detail: str):
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def _enforcing(app: FastAPI) -> bool:
    return bool(getattr(app.state, "enforce_entitlements", True))


def _user_actions(user_id: str) -> frozenset[str]:
    from hgraph_entitlements.checker import get_user_actions

    return get_user_actions(user_id)


def auth_mode(app: FastAPI) -> str:
    return getattr(app.state, "auth_mode", HEADER)


def authenticate(app: FastAPI, *, authorization: str | None, user_header: str | None) -> str | None:
    """Return the caller's user ID, or ``None`` for an anonymous caller in ``header`` mode.

    :param authorization: The ``Authorization`` header, if any.
    :param user_header: The ``X-User-Id`` header, if any; only used in ``header`` mode.
    :raises AuthError: In ``oidc`` mode, if there is no valid bearer token (401) or the identity
        provider's keys cannot be fetched (503).
    """
    if auth_mode(app) != OIDC:
        return user_header or None

    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not token.strip():
        raise AuthError(401, "A bearer token is required")
    verifier = getattr(app.state, "token_verifier", None)
    if verifier is None:
        raise AuthError(503, "Token verification is not configured — request denied")
    try:
        return verifier.verify(token.strip())
    except TokenServiceError as exc:
        logger.error("Token could not be checked: %s (denying)", exc)
        raise AuthError(503, "Token verification unavailable — request denied") from exc
    except TokenError as exc:
        raise AuthError(401, f"Invalid token: {exc}") from exc


async def accept_websocket(websocket: WebSocket, *, shows_credit: bool = False) -> bool:
    """Accept a WebSocket connection if its caller is allowed to connect.

    In ``oidc`` mode the token comes from the ``Authorization`` header or, for browsers (which
    cannot set headers on a WebSocket), from the subprotocol list ``["bearer", "<token>"]``.
    A caller without a valid token, or whose role may not view data, is refused before the
    connection is accepted.  Afterwards the connection is closed once the token expires or the
    role is taken away; a client with a newer token can connect again.

    :param shows_credit: Whether credit is sent on it, which traders are not shown.
    :returns: ``True`` if the connection was accepted; ``False`` if it was closed.
    """
    if auth_mode(websocket.app) != OIDC:
        await websocket.accept()
        return True

    authorization = websocket.headers.get("authorization")
    subprotocol = None
    offered = websocket.scope.get("subprotocols") or []
    if not authorization and len(offered) == 2 and offered[0].lower() == _WS_TOKEN_PROTOCOL:
        authorization, subprotocol = f"Bearer {offered[1]}", offered[0]
    if refusal := await _websocket_refusal(websocket, authorization, shows_credit):
        logger.warning("WebSocket connection to %s refused: %s", websocket.url.path, refusal)
        await websocket.close(code=1008)
        return False
    await websocket.accept(subprotocol=subprotocol)
    check = asyncio.create_task(_close_when_refused(websocket, authorization, shows_credit))
    _ws_checks.add(check)  # the event loop itself only keeps a weak reference
    check.add_done_callback(_ws_checks.discard)
    return True


async def _websocket_refusal(websocket: WebSocket, authorization: str | None, shows_credit: bool) -> str:
    """Return why the caller may not receive data, or an empty string."""
    try:
        user_id = await run_in_threadpool(authenticate, websocket.app, authorization=authorization, user_header=None)
    except AuthError as exc:
        return exc.detail
    if _enforcing(websocket.app):
        try:
            held = await run_in_threadpool(_user_actions, user_id or "")
        except Exception as exc:
            return f"Entitlements lookup failed for {user_id}: {exc}"
        if not _VIEW & held:
            return f"'{user_id}' may not view data"
        websocket.state.hides_credit = hides_credit(held)
        if shows_credit and websocket.state.hides_credit:
            return CREDIT_IS_HIDDEN
    websocket.state.user_id = user_id
    return ""


async def _close_when_refused(websocket: WebSocket, authorization: str | None, shows_credit: bool) -> None:
    while True:
        await asyncio.sleep(_WS_CHECK_SECONDS)
        if WebSocketState.DISCONNECTED in (websocket.client_state, websocket.application_state):
            return
        if refusal := await _websocket_refusal(websocket, authorization, shows_credit):
            logger.info("WebSocket connection to %s closed: %s", websocket.url.path, refusal)
            try:
                await websocket.close(code=1008, reason="Sign in again")
            except RuntimeError:
                pass  # it closed in the meantime
            return


class AuthMiddleware(BaseHTTPMiddleware):
    """Identifies the caller and checks entitlements on protected endpoints.

    Returns 401 if the caller cannot be identified where that is required, and 403 if the
    user lacks the required permission.
    """

    async def dispatch(self, request: Request, call_next):
        path = request.url.path
        method = request.method

        # Public paths, and CORS preflight requests, which browsers send without credentials
        if method == "OPTIONS" or path in _PUBLIC_PATHS:
            return await call_next(request)

        try:
            user_id = await run_in_threadpool(
                authenticate,
                request.app,
                authorization=request.headers.get("Authorization"),
                user_header=request.headers.get("X-User-Id"),
            )
        except AuthError as exc:
            headers = {"WWW-Authenticate": "Bearer"} if exc.status_code == 401 else None
            return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail}, headers=headers)

        enforce = _enforcing(request.app)
        reading = method in _READ_METHODS
        if not user_id:
            # header mode only: reads need no user when entitlements are off
            if reading and not enforce:
                return await call_next(request)
            return JSONResponse(
                status_code=401,
                content={"detail": "Missing X-User-Id header"},
            )

        # Store user_id in request state for downstream use
        request.state.user_id = user_id

        if enforce or not reading:
            try:
                held = await run_in_threadpool(_user_actions, user_id)
            except Exception as exc:
                # Fail closed: if the entitlements cannot be read, deny the request
                logger.error("Entitlements lookup failed for %s: %s (denying)", user_id, exc)
                return JSONResponse(
                    status_code=503,
                    content={"detail": "Entitlements check unavailable — request denied"},
                )
            request.state.hides_credit = enforce and hides_credit(held)
            # scope["path"] is the path the router matches
            refusal = _refusal(user_id, held, method, request.scope["path"], enforce=enforce)
            if refusal:
                logger.warning("Permission denied: %s %s: %s", method, path, refusal)
                return JSONResponse(status_code=403, content={"detail": refusal})

        return await call_next(request)
