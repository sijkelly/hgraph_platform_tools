"""
FastAPI application factory.

Creates and configures the main FastAPI app with all routers, middleware,
and CORS settings.  Call :func:`create_app` to get a ready-to-run instance.
"""

import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from starlette.concurrency import run_in_threadpool

from hgraph_api.config import api_config
from hgraph_api.routers import credit, orders, parties, portfolios, positions, price_requests, products, proposals
from hgraph_api.routers import credit_room, entitlements, health, overrides, settings
from hgraph_api.middleware.auth import AuthMiddleware
from hgraph_api.middleware.counting import ResponseCounter
from hgraph_api.middleware.local_only import LocalOnlyMiddleware, is_local_demo
from hgraph_api.services.credit_rules import credit_rules_from_settings
from hgraph_api.services.monitoring import health_monitor
from hgraph_api.services.order_engine import (
    check_credit_message_settings,
    get_order_engine,
    stop_engine_without_lock,
    stop_order_engine,
)
from hgraph_api.services.tenancy import tenant_id
from hgraph_api.services.tokens import HEADER, auth_settings
from hgraph_api.services.trade_delivery import check_kafka_settings, trade_destination, trade_reply_topic
from hgraph_api.websockets import credit_ws, orders_ws
from hgraph_oms.db import close_databases
from hgraph_oms.settings import switch

__all__ = ("create_app",)

logger = logging.getLogger(__name__)

# Seconds between checks that the order engine is running
_ENGINE_CHECK_INTERVAL = 30.0


async def _start_order_engine(app: FastAPI) -> None:
    """Start the order engine if it is not running. A failure is logged: it will be tried again."""
    try:
        await run_in_threadpool(get_order_engine, app)
    except Exception as exc:
        logger.error("Order engine could not be started; retrying in %gs: %s", _ENGINE_CHECK_INTERVAL, exc)


async def _keep_order_engine_running(app: FastAPI) -> None:
    while True:
        await asyncio.sleep(_ENGINE_CHECK_INTERVAL)
        await run_in_threadpool(stop_engine_without_lock, app)
        await _start_order_engine(app)


@asynccontextmanager
async def _lifespan(app: FastAPI):
    app.state.started_at = time.monotonic()
    # Start the order engine now, not on the first order: trades and credit messages left waiting when
    # the last run stopped are delivered by it.  The API still starts if it cannot, for example while
    # the instance this one replaces is shutting down, and keeps trying.
    await _start_order_engine(app)
    keeper = asyncio.create_task(_keep_order_engine_running(app))
    yield
    keeper.cancel()
    await asyncio.wait([keeper])  # a start under way must finish before it can be stopped
    stop_order_engine(app)
    health_monitor(app).close()
    app.state.health_monitor = None
    close_databases()


def create_app() -> FastAPI:
    """Create and configure the FastAPI application."""
    # "header" trusts X-User-Id, and so only answers this computer; "oidc" requires bearer tokens
    auth_mode, token_verifier = auth_settings()
    pages = {} if auth_mode == HEADER else {"docs_url": None, "redoc_url": None, "openapi_url": None}
    app = FastAPI(
        title="hgraph OMS API",
        description="REST + WebSocket API for the hgraph Order Management System",
        version="0.1.0",
        lifespan=_lifespan,
        **pages,  # type: ignore[arg-type]
    )

    # The customer this deployment serves; empty for a single-tenant deployment
    app.state.tenant_id = tenant_id()
    if app.state.tenant_id:
        logger.info("Serving tenant '%s'", app.state.tenant_id)

    # Added before CORS so that CORS wraps it and error responses carry the CORS headers.
    app.state.auth_mode, app.state.token_verifier = auth_mode, token_verifier
    app.add_middleware(AuthMiddleware)
    if auth_mode == HEADER:
        logger.warning("AUTH_MODE=header: nobody has to sign in, so only this computer is answered.")
        app.add_middleware(LocalOnlyMiddleware, local_demo=is_local_demo())

    # CORS — allow the UI dev server and any configured origins
    cors_origins = os.getenv("API_CORS_ORIGINS", api_config.get("API_CORS_ORIGINS", ""))
    origins = [o.strip() for o in cors_origins.split(",") if o.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.add_middleware(ResponseCounter)  # last added is outermost, so it sees every response
    app.state.metrics_token = os.getenv("METRICS_TOKEN", "").strip()

    # Store db_dir in app state so routers can access it
    # Read from env at factory time so CLI --db-dir takes effect
    app.state.db_dir = os.getenv("API_DB_DIR", api_config.get("API_DB_DIR", "."))

    # Every request needs a role that allows it, unless switched off; errors in the check fail closed.
    # AI agents can never change an order, whatever this says.
    app.state.enforce_entitlements = switch("API_ENFORCE_ENTITLEMENTS", default=True)
    if not app.state.enforce_entitlements and auth_mode != HEADER:
        raise RuntimeError("API_ENFORCE_ENTITLEMENTS=false is only for local demos: with AUTH_MODE=oidc, roles count")
    if not app.state.enforce_entitlements:
        logger.warning("API_ENFORCE_ENTITLEMENTS=false: any caller can enter and change orders. Development use only.")
    # Whether one person may both enter and fill an order, for desks too small to split the two
    app.state.allow_self_fill = switch("ORDER_ALLOW_SELF_FILL", default=False)
    # Whether a trade the ETRM may have can be changed from here, or only in the ETRM itself
    app.state.trade_correct_allowed = switch("TRADE_CORRECT_ALLOWED", default=True)
    app.state.trade_cancel_allowed = switch("TRADE_CANCEL_ALLOWED", default=True)
    # Only safe once the ETRM side is known to ignore a request it has already booked
    app.state.trade_resend_allowed = switch("TRADE_RESEND_ALLOWED", default=False)

    # How orders are valued for the credit check; a setting that makes no sense stops the start
    app.state.credit_rules = credit_rules_from_settings()
    check_kafka_settings()  # refuse to start if anybody could write to the broker
    trade_destination()  # refuse to start if booked trades could not be sent as configured
    trade_reply_topic()
    check_credit_message_settings(app.state.credit_rules)  # refuse to start if credit would not hear of them
    if app.state.credit_rules.override_approvals:
        logger.warning(
            "Credit overrides are on: an order with no credit limit can be accepted with approval from %s",
            ", ".join(app.state.credit_rules.override_approvals),
        )

    # Register routers
    app.include_router(health.router)
    app.include_router(health.metrics_router)
    app.include_router(credit.router)
    app.include_router(credit_room.router)
    app.include_router(parties.router)
    app.include_router(portfolios.router)
    app.include_router(positions.router)
    app.include_router(price_requests.router)
    app.include_router(products.router)
    app.include_router(settings.router)
    app.include_router(entitlements.router)
    app.include_router(entitlements.me_router)
    app.include_router(orders.router)
    app.include_router(orders.trades_router)
    app.include_router(proposals.router)
    app.include_router(overrides.router)
    app.include_router(credit_ws.router)
    app.include_router(orders_ws.router)

    return app
