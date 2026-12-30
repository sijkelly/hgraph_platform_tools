"""Pydantic models for the desk's positions."""

from datetime import datetime

from pydantic import BaseModel, ConfigDict

__all__ = (
    "ContractUseResponse",
    "LimitUseResponse",
    "MonthProfitResponse",
    "NotValuedResponse",
    "OptionPositionResponse",
    "PositionLimitsResponse",
    "PositionResponse",
    "PositionsResponse",
    "ProfitResponse",
    "UncountedTradeResponse",
)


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


class LimitUseResponse(BaseModel):
    """What counts towards a limit, in lots.

    :param month: The contract month, as ``2027-01``, or an empty string for all months together.
    :param net: Futures held, above zero when long.  Options are only in ``most_long`` and ``most_short``.
    :param most_long: The most the position could be long if every buy still open filled; below zero when short.
    :param limit: ``None`` if there is none.
    :param is_spot: Whether the limit is the one for the month about to expire.
    """

    model_config = ConfigDict(from_attributes=True)

    month: str
    net: float
    most_long: float
    most_short: float
    limit: float | None
    is_spot: bool


class ContractUseResponse(BaseModel):
    """One contract against its limits, in each month with a position or an open order, and in all of them."""

    model_config = ConfigDict(from_attributes=True)

    instrument: str
    months: list[LimitUseResponse]
    all_months: LimitUseResponse


class PositionLimitsResponse(BaseModel):
    """Positions in exchange contracts against their limits.

    :param whole_firm: Whether trades made elsewhere should be in it.  If not, it is this platform's trades only.
    :param position_as_of: The time of the firm's last report of its position, if it reports one.
    :param limits_as_of: The time the firm's limits are from, if it sends them.
    :param missing: What has not arrived yet, so that ``contracts`` is empty and orders are refused.
    """

    whole_firm: bool
    position_as_of: datetime | None
    limits_as_of: datetime | None
    missing: str
    contracts: list[ContractUseResponse]


class MonthProfitResponse(BaseModel):
    """What the desk's trades in one product for one delivery month have made.

    :param price: The price they are compared with, or ``None`` if there is none.
    :param is_month_price: Whether that is the month's own price, not the product's reference price.
    :param price_set_at: When it was set while running, or ``None`` if it comes from the deployment's settings.
    :param profit: Below zero for a loss, in ``currency``; ``None`` without a price.
    """

    instrument: str
    month: str
    currency: str
    price: float | None
    is_month_price: bool
    price_set_at: datetime | None
    profit: float | None


class NotValuedResponse(BaseModel):
    """A product with trades that are not in the profit at all, and why."""

    model_config = ConfigDict(from_attributes=True)

    instrument: str
    reason: str


class ProfitResponse(BaseModel):
    """What the desk has made or lost, on trades made on this platform only."""

    months: list[MonthProfitResponse]
    not_valued: list[NotValuedResponse]
