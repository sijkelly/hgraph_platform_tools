"""What the desk is long or short."""

import logging
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Request

from hgraph_api.schemas.positions import (
    ContractUseResponse,
    OptionPositionResponse,
    PositionLimitsResponse,
    PositionResponse,
    PositionsResponse,
    UncountedTradeResponse,
)
from hgraph_api.services.order_engine import firm_reports, get_order_engine, products_in_use
from hgraph_oms.model import OrderSnapshot
from hgraph_oms.order_book import listed_positions
from hgraph_oms.positions import Position, desk_positions

__all__ = ("router",)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/positions", tags=["positions"])


def _fields(position: Position) -> dict[str, Any]:
    return {name: getattr(position, name) for name in PositionResponse.model_fields}


def _orders(request: Request) -> tuple[OrderSnapshot, ...]:
    try:
        return tuple(get_order_engine(request.app).orders())
    except Exception as exc:
        logger.error("Order engine unavailable: %s", exc)
        raise HTTPException(status_code=503, detail="Order engine unavailable") from exc


@router.get("", response_model=PositionsResponse)
def list_positions(request: Request) -> PositionsResponse:
    """Get the desk's position in each product and delivery month that is not over yet.

    It comes from the trades made on this platform, so it leaves out any entered straight into the ETRM.
    ``options`` are apart, by strike, as they are not worked out as an equivalent in futures.
    ``uncounted`` lists trades that could not be included, and why.
    """
    orders = _orders(request)
    positions, uncounted = desk_positions(orders, products_in_use(request.app), now=datetime.now(timezone.utc))
    options = [
        OptionPositionResponse(**_fields(p), option_type=p.option_type, strike=p.strike)
        for p in positions
        if p.strike is not None
    ]
    return PositionsResponse(
        positions=[PositionResponse(**_fields(p)) for p in positions if not p.option_type],
        options=options,
        uncounted=[UncountedTradeResponse(trade_id=trade.trade_id, reason=trade.reason) for trade in uncounted],
    )


@router.get("/limits", response_model=PositionLimitsResponse)
def list_position_limits(request: Request) -> PositionLimitsResponse:
    """Get positions in futures and listed options against the exchange's position limits, as orders are checked.

    It is the whole firm's position where the ETRM reports it, and otherwise the trades made on this platform.
    """
    orders = _orders(request)
    rules = request.app.state.credit_rules
    position, limits = firm_reports(request.app)
    missing = ""
    if rules.needs_firm_limits and limits is None:
        missing = "The firm's position limits have not arrived yet"
    elif rules.needs_firm_position and position is None:
        missing = "The firm's position has not arrived from the ETRM yet"
    held = listed_positions(orders, rules, limits, position)
    contracts = () if missing else held.against_limits(at=datetime.now(timezone.utc))
    return PositionLimitsResponse(
        whole_firm=rules.needs_firm_position,
        position_as_of=position.as_of if position else None,
        limits_as_of=limits.as_of if limits else None,
        missing=missing,
        contracts=[ContractUseResponse.model_validate(contract) for contract in contracts],
    )
