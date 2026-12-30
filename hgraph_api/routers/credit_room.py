"""What an order takes from its counterparty's credit, before anyone commits to it."""

import logging
from datetime import datetime, timezone
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from hgraph_api.routers.orders import order_details_from_request
from hgraph_api.schemas.credit import CreditRoomResponse
from hgraph_api.schemas.orders import CreateOrderRequest, OrderTerms, StripMonthField
from hgraph_api.services.order_engine import (
    credit_position,
    credit_rules_in_use,
    get_order_engine,
    order_db_target,
)
from hgraph_oms.engine import OrderEngine
from hgraph_oms.model import OrderSnapshot, OrderStatus
from hgraph_oms.pre_trade import credit_room

__all__ = ("router",)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/credit", tags=["credit"])


def _engine(request: Request) -> OrderEngine:
    try:
        return get_order_engine(request.app)
    except Exception as exc:
        logger.error("Order engine unavailable: %s", exc)
        raise HTTPException(status_code=503, detail="Order engine unavailable") from exc


def _room(request: Request, engine: OrderEngine, order: OrderSnapshot) -> CreditRoomResponse:
    app, counterparty = request.app, order.details.counterparty
    try:
        position = credit_position(
            order_db_target(app, app.state.db_dir, "credit_data.db"),
            order_db_target(app, app.state.db_dir, "party_data.db"),
            counterparty,
        )
        rules = credit_rules_in_use(app)
    except Exception as exc:
        logger.error("Credit figures unavailable for %s: %s", counterparty, exc)
        raise HTTPException(status_code=503, detail=f"Credit figures unavailable for {counterparty}") from exc
    room = credit_room(order, engine.orders(), position, rules, at=datetime.now(timezone.utc))
    return CreditRoomResponse(
        counterparty=counterparty,
        currency=room.currency,
        checked=room.checked,
        limit=room.limit,
        used=room.used,
        order_value=room.order_value,
        left=room.left,
        problem=room.problem,
    )


class CheckedTerms(OrderTerms):
    """An order's terms in a query. Each of ``months`` is ``2027-01:10000``, or ``2027-01:10000:72`` with its price."""

    quantity: str = ""
    months: list[str] = []


def _month(text: str) -> StripMonthField:
    month, _, rest = text.partition(":")
    quantity, _, price = rest.partition(":")
    return StripMonthField(month=month, quantity=quantity, price=price)


@router.get("/check", response_model=CreditRoomResponse)
def check_new_order(terms: Annotated[CheckedTerms, Query()], request: Request) -> CreditRoomResponse:
    """Work out what an order would take from credit, and what it would leave, without entering it.

    Nothing is recorded or reserved, so the check when it is entered can still come out differently.
    """
    order = CreateOrderRequest(**{**terms.model_dump(), "months": [_month(text) for text in terms.months]})
    details = order_details_from_request(order, request)
    return _room(request, _engine(request), OrderSnapshot(order_id="", details=details, status=OrderStatus.PENDING))


@router.get("/orders/{order_id}", response_model=CreditRoomResponse)
def check_order(order_id: str, request: Request) -> CreditRoomResponse:
    """Get what an order takes from credit now, and what is left with it counted."""
    engine = _engine(request)
    order = engine.get_order(order_id)
    if order is None:
        raise HTTPException(status_code=404, detail=f"Order {order_id} not found")
    return _room(request, engine, order)
