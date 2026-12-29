"""Health, status and metrics endpoints."""

import hmac
import logging
import time

from fastapi import APIRouter, HTTPException, Request, Response

from hgraph_api.schemas.status import CheckResponse, StatusResponse
from hgraph_api.services.monitoring import attention, health_monitor, read_figures, render_metrics

__all__ = ("router", "metrics_router")

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["health"])
metrics_router = APIRouter(tags=["health"])


@router.get("/health")
def health_check(request: Request, response: Response) -> dict:
    """Say whether the platform can take orders: 200 if so, 503 if not.

    Open to anyone, so it names the part that is failing but not why; ``/api/v1/status`` says that.
    """
    checks = health_monitor(request.app).checks()
    healthy = all(check.ok for check in checks)
    if not healthy:
        response.status_code = 503
        for check in checks:
            if not check.ok:
                logger.error("Health check failed: %s: %s", check.name, check.detail)
    return {
        "status": "ok" if healthy else "failing",
        "checks": {check.name: "ok" if check.ok else "failing" for check in checks},
    }


@router.get("/health/live")
def liveness() -> dict:
    """Say that the API process is answering, whatever the state of what it depends on."""
    return {"status": "ok"}


@router.get("/status", response_model=StatusResponse)
def status(request: Request) -> StatusResponse:
    """Say how the platform is doing and what needs someone's attention."""
    checks = health_monitor(request.app).checks()
    healthy = all(check.ok for check in checks)
    started = getattr(request.app.state, "started_at", None)
    needs: tuple[str, ...]
    try:
        figures = read_figures(request.app)
    except Exception as exc:
        logger.error("Status figures could not be read: %s", exc)
        needs, orders = ("The figures could not be read: see the server log",), {}
    else:
        needs, orders = attention(figures), figures.orders
    return StatusResponse(
        status="ok" if healthy else "failing",
        checks=[CheckResponse(name=check.name, ok=check.ok, detail=check.detail) for check in checks],
        needs_attention=list(needs),
        orders=orders,
        uptime_seconds=round(time.monotonic() - started) if started is not None else None,
    )


@metrics_router.get("/metrics", include_in_schema=False)
def metrics(request: Request) -> Response:
    """The checks and figures for a monitoring system, in the Prometheus text format.

    Off unless ``METRICS_TOKEN`` is set, and then only for a caller that sends it as a bearer token.
    """
    token = getattr(request.app.state, "metrics_token", "")
    if not token:
        raise HTTPException(status_code=404, detail="Metrics are switched off: METRICS_TOKEN is not set")
    if not hmac.compare_digest(request.headers.get("Authorization", "").encode(), f"Bearer {token}".encode()):
        raise HTTPException(
            status_code=401, detail="The metrics token is required", headers={"WWW-Authenticate": "Bearer"}
        )
    checks = health_monitor(request.app).checks()
    try:
        figures = read_figures(request.app)
    except Exception as exc:
        logger.error("Metrics could not be read: %s", exc)
        figures = None
    return Response(render_metrics(checks, figures), media_type="text/plain; version=0.0.4; charset=utf-8")
