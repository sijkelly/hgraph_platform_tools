"""What the desk is long or short."""

import logging
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Request

from hgraph_api.schemas.positions import (
    OptionPositionResponse,
    PositionResponse,
    PositionsResponse,
    UncountedTradeResponse,
)
from hgraph_api.services.order_engine import get_order_engine, products_in_use
from hgraph_oms.positions import Position, desk_positions

__all__ = ("router",)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/positions", tags=["positions"])


def _fields(position: Position) -> dict[str, Any]:
    return {name: getattr(position, name) for name in PositionResponse.model_fields}


@router.get("", response_model=PositionsResponse)
def list_positions(request: Request) -> PositionsResponse:
    """Get the desk's position in each product and delivery month that is not over yet.

    It comes from the trades made on this platform, so it leaves out any entered straight into the ETRM.
    ``options`` are apart, by strike, as they are not worked out as an equivalent in futures.
    ``uncounted`` lists trades that could not be included, and why.
    """
    try:
        orders = get_order_engine(request.app).orders()
    except Exception as exc:
        logger.error("Order engine unavailable: %s", exc)
        raise HTTPException(status_code=503, detail="Order engine unavailable") from exc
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
