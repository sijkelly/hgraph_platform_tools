"""What the desk is long or short, and what it has made or lost."""

import logging
from dataclasses import asdict
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Request

from hgraph_api.schemas.positions import (
    ContractUseResponse,
    MonthProfitResponse,
    NotValuedResponse,
    OptionPositionResponse,
    PositionLimitsResponse,
    PositionResponse,
    PositionsResponse,
    ProfitResponse,
    UncountedTradeResponse,
)
from hgraph_api.services.order_engine import (
    credit_rules_in_use,
    firm_reports,
    get_order_engine,
    market_rate_store,
    products_in_use,
)
from hgraph_oms.exposure import reference_price
from hgraph_oms.market_rates import MONTH_PRICE, PRICE, month_price_name
from hgraph_oms.model import OrderSnapshot
from hgraph_oms.order_book import listed_positions
from hgraph_oms.positions import Position, desk_positions
from hgraph_oms.profit import desk_profit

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


@router.get("/profit", response_model=ProfitResponse)
def list_profit(request: Request) -> ProfitResponse:
    """Get what the desk has made or lost in each product and delivery month that is not over yet.

    Each trade made on this platform is compared with the month's own price if one is set, and otherwise with the
    product's reference price.  A product that is short of a price for a month has no ``profit`` there.
    Needs ``execute_trade`` or ``view_financials``.
    """
    orders = _orders(request)
    rules = credit_rules_in_use(request.app)
    set_at: dict[tuple[str, str], datetime] = {}
    month_prices: dict[tuple[str, str], float] = {}
    for rate in market_rate_store(request.app).all():
        set_at[rate.kind, rate.name] = datetime.fromisoformat(rate.updated_at)
        if rate.kind == MONTH_PRICE:
            product, _, month = rate.name.rpartition(" ")
            month_prices[product, month] = rate.value
    prices = {p.name: price for p in rules.products if (price := reference_price(p.name, rules)) is not None}
    months, not_valued = desk_profit(
        orders, rules.products, prices=prices, month_prices=month_prices, now=datetime.now(timezone.utc)
    )
    return ProfitResponse(
        months=[
            MonthProfitResponse(
                **asdict(found),
                price_set_at=set_at.get(
                    (MONTH_PRICE, month_price_name(found.instrument, found.month))
                    if found.is_month_price
                    else (PRICE, found.instrument)
                ),
            )
            for found in months
        ],
        not_valued=[NotValuedResponse.model_validate(found) for found in not_valued],
    )
