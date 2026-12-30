"""Pydantic models for the desk's positions."""

from pydantic import BaseModel

__all__ = ("OptionPositionResponse", "PositionResponse", "PositionsResponse", "UncountedTradeResponse")


class PositionResponse(BaseModel):
    """What the desk has traded in one product for one delivery month.

    :param month: The delivery month, as ``2027-01``.
    :param unit: What ``bought``, ``sold`` and ``net`` are in.
    :param net: Above zero when the desk is long, below when it is short.
    :param net_lots: ``net`` in lots, or ``None`` if the product has no lot size.
    :param trades: How many trades deliver in the month.
    """

    instrument: str
    month: str
    unit: str
    bought: float
    sold: float
    net: float
    net_lots: float | None
    trades: int


class OptionPositionResponse(PositionResponse):
    """The same for the calls or puts at one strike."""

    option_type: str
    strike: float


class UncountedTradeResponse(BaseModel):
    """A trade that is in no position, and why."""

    trade_id: str
    reason: str


class PositionsResponse(BaseModel):
    """The desk's positions, from trades made on this platform only."""

    positions: list[PositionResponse]
    options: list[OptionPositionResponse]
    uncounted: list[UncountedTradeResponse]
