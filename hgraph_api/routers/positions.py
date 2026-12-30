"""What the desk is long or short."""

import logging
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request

from hgraph_api.schemas.positions import PositionResponse, PositionsResponse, UncountedTradeResponse
from hgraph_api.services.order_engine import get_order_engine, products_in_use
from hgraph_oms.positions import desk_positions

__all__ = ("router",)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/positions", tags=["positions"])


@router.get("", response_model=PositionsResponse)
def list_positions(request: Request) -> PositionsResponse:
    """Get the desk's position in each product and delivery month that is not over yet.

    It comes from the trades made on this platform, so it leaves out any entered straight into the ETRM.
    ``uncounted`` lists trades that could not be included, and why.
    """
    try:
        orders = get_order_engine(request.app).orders()
    except Exception as exc:
        logger.error("Order engine unavailable: %s", exc)
        raise HTTPException(status_code=503, detail="Order engine unavailable") from exc
    positions, uncounted = desk_positions(orders, products_in_use(request.app), now=datetime.now(timezone.utc))
    return PositionsResponse(
        positions=[
            PositionResponse(
                instrument=position.instrument,
                month=position.month,
                unit=position.unit,
                bought=position.bought,
                sold=position.sold,
                net=position.net,
                net_lots=position.net_lots,
                trades=position.trades,
            )
            for position in positions
        ],
        uncounted=[UncountedTradeResponse(trade_id=trade.trade_id, reason=trade.reason) for trade in uncounted],
    )
