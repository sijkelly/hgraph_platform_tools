"""Pydantic models for the status endpoint."""

from pydantic import BaseModel

__all__ = ("CheckResponse", "StatusResponse")


class CheckResponse(BaseModel):
    """One part of the platform. ``detail`` says why it is not working."""

    name: str
    ok: bool
    detail: str


class StatusResponse(BaseModel):
    """:param needs_attention: What someone should look at, in words; empty if nothing.
    :param orders: How many orders there are in each status."""

    status: str
    checks: list[CheckResponse]
    needs_attention: list[str]
    orders: dict[str, int]
    uptime_seconds: int | None
