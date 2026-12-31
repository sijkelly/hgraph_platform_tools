"""Order management REST endpoints.

Every change to an order is sent as a message to the order engine
(:mod:`hgraph_oms`), which runs the pre-trade checks and the lifecycle state
machine and records the outcome in its event log.  These endpoints translate
HTTP requests into those messages and the engine's refusals into HTTP errors.
"""

import logging
import os
import re
from dataclasses import asdict, replace
from datetime import datetime, timezone
from typing import Any, Iterable

from fastapi import APIRouter, HTTPException, Request

from hgraph_api.schemas.orders import (
    CancelTradeRequest,
    CorrectTradeRequest,
    CreateOrderRequest,
    OrderTerms,
    FillRequest,
    NLPParseRequest,
    NLPParseResponse,
    OrderResponse,
    ResendTradeRequest,
    TradeBookingResponse,
    TradeResendResponse,
    UpdateOrderRequest,
)

from hgraph_api.services.credit_visibility import without_credit, without_credit_figures
from hgraph_api.services.order_engine import (
    MARKET_RATES_DB,
    booking_to_dict,
    details_from_fields,
    get_order_engine,
    get_trade_booker,
    new_order_id,
    order_to_dict,
    orders_to_dicts,
    parse_number,
    products_in_use,
    sync_credit,
    sync_market_rates,
    strip_from_fields,
    sync_permissions,
    order_db_target,
)
from hgraph_oms.booking import BOOKED, TradeBooking
from hgraph_oms.engine import OrderEngine
from hgraph_oms.model import (
    AcceptOrder,
    AmendOrder,
    ApproveCredit,
    CancelFill,
    CancelOrder,
    CorrectFill,
    DecideCreditExtension,
    DeclineCredit,
    FillOrder,
    NewOrder,
    OrderDetails,
    OrderMessage,
    OrderSnapshot,
    OrderStatus,
    RejectOrder,
    RequestCreditExtension,
)
from hgraph_oms.model import OrderResponse as EngineResponse
from hgraph_oms.products import check_contract, check_option, check_still_trading, check_whole_lots, find_product
from hgraph_oms.state_machine import validate_details
from hgraph_oms.trade_replies import REJECTED

__all__ = ("router", "trades_router", "order_details_from_request", "submit_new_order", "apply_credit_message")

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/orders", tags=["orders"])
trades_router = APIRouter(prefix="/api/v1/trades", tags=["trades"])

# Fill IDs become part of the trade ID and the booked file name
_FILL_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")


def _db_path(request: Request, filename: str) -> str:
    return order_db_target(request.app, getattr(request.app.state, "db_dir", "."), filename)


# ---------------------------------------------------------------------------
# NLP parsing
# ---------------------------------------------------------------------------


def _known_counterparties(request: Request) -> list[str]:
    """Counterparty symbols from the party store, so the parser can match names to them. Best effort."""
    try:
        from hgraph_static_admin.party_store import get_all_legal_entities, init_party_db

        db = _db_path(request, "party_data.db")
        init_party_db(db)
        return [entity.symbol for entity in get_all_legal_entities(db)]
    except Exception as exc:
        logger.warning("Could not load counterparties for order parsing: %s", exc)
        return []


@router.post("/parse-nlp", response_model=NLPParseResponse)
def parse_nlp_order(request_body: NLPParseRequest, request: Request) -> NLPParseResponse:
    """Read free text or pasted chat into order fields: by fixed rules, then by an AI model if one is set up.

    Nothing is submitted: the result is for a person to review, with warnings for anything
    that would stop the order submitting or its trades booking.
    """
    from hgraph_api.services.nlp_order_parser import read_order

    if not request_body.text.strip():
        raise HTTPException(status_code=400, detail="Order text must not be empty")

    try:
        parsed = read_order(
            request_body.text,
            context=request_body.context,
            counterparties=_known_counterparties(request),
            products=products_in_use(request.app),
        )
    except Exception as exc:
        logger.error("NLP parsing failed: %s", exc)
        raise HTTPException(status_code=500, detail="Order parsing failed")

    return NLPParseResponse(**parsed)


# ---------------------------------------------------------------------------
# Engine helpers
# ---------------------------------------------------------------------------


def _engine(request: Request) -> OrderEngine:
    try:
        return get_order_engine(request.app)
    except Exception as exc:
        logger.error("Order engine unavailable: %s", exc)
        raise HTTPException(status_code=503, detail="Order engine unavailable")


def _user_id(request: Request) -> str:
    return getattr(request.state, "user_id", "")


def _number(text: str, field: str) -> float:
    try:
        return parse_number(text, field)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


def _existing(engine: OrderEngine, order_id: str) -> OrderSnapshot:
    order = engine.get_order(order_id)
    if order is None:
        raise HTTPException(status_code=404, detail=f"Order {order_id} not found")
    return order


def _refresh_credit(request: Request, engine: OrderEngine, counterparty: str) -> None:
    """Give the engine the counterparty's latest credit position and the latest prices. Fails closed."""
    if not counterparty.strip():
        return  # the engine refuses it
    try:
        sync_credit(engine, _db_path(request, "credit_data.db"), _db_path(request, "party_data.db"), counterparty)
        sync_market_rates(engine, _db_path(request, MARKET_RATES_DB))
    except Exception as exc:
        logger.error("Credit check failed for %s: %s (rejecting order)", counterparty, exc)
        raise HTTPException(
            status_code=503,
            detail=f"Credit check unavailable for {counterparty} — order rejected",
        )


def _refusal_status(reason: str) -> int:
    """Map the engine's refusal reason to an HTTP status."""
    if "lacks permission" in reason or reason == "User ID is required":
        return 403
    if "is an AI agent" in reason or reason.startswith(
        (
            "A credit override must be approved by someone",
            "A limit extension must be decided",
            "Each credit override",
            "An order must be filled by someone",
            "A trade must be corrected or cancelled by someone",
            "Only a trader or whoever entered",
        )
    ):
        return 403
    if reason.endswith("not found"):
        return 404
    if reason.startswith(
        ("Cannot ", "Credit overrides are switched off", "Credit limit extensions are")
    ) or reason.endswith(("already exists", "already applied")):
        return 409  # wrong lifecycle state, or a duplicate
    return 422


def _submit(request: Request, engine: OrderEngine, message: OrderMessage) -> EngineResponse:
    """Send a message to the engine and return its response, whether applied or refused."""
    try:
        sync_permissions(engine, message.user_id)
    except Exception as exc:
        logger.error("Entitlements lookup failed for %s: %s (denying)", message.user_id, exc)
        raise HTTPException(status_code=503, detail="Entitlements check unavailable — request denied")
    try:
        return engine.submit(message)
    except (RuntimeError, TimeoutError) as exc:
        logger.error("Order engine did not answer %s: %s", type(message).__name__, exc)
        raise HTTPException(status_code=503, detail="Order engine unavailable")


def _order_response(request: Request, order: dict[str, Any]) -> OrderResponse:
    """Return an order as this user may see it."""
    hidden = getattr(request.state, "hides_credit", False)
    return OrderResponse(**(without_credit(order, _user_id(request)) if hidden else order))


def _hides_credit_of(request: Request, engine: OrderEngine, message: OrderMessage) -> bool:
    if isinstance(message, NewOrder) or not getattr(request.state, "hides_credit", False):
        return False
    order = engine.get_order(message.order_id)
    return order is None or _user_id(request) not in order.entered_by


def _apply(request: Request, engine: OrderEngine, message: OrderMessage) -> OrderResponse:
    """Submit a message and return the updated order, or raise the matching HTTP error."""
    response = _submit(request, engine, message)
    if not response.accepted or response.snapshot is None:
        status = _refusal_status(response.reason)
        hidden = status == 422 and _hides_credit_of(request, engine, message)  # not why the user may not do this
        raise HTTPException(status, detail=without_credit_figures(response.reason) if hidden else response.reason)
    return _order_response(request, order_to_dict(response.snapshot))


def _fill_message(order: OrderSnapshot, user_id: str, quantity: float, price_text: str, fill_id: str) -> FillOrder:
    if price_text.strip():
        price = _number(price_text, "Fill price")
    elif order.details.price is not None:
        price = order.details.price
    else:
        raise HTTPException(status_code=400, detail="A fill on a Market order needs a price")
    if fill_id and not _FILL_ID.match(fill_id):
        raise HTTPException(status_code=400, detail="fill_id may only contain letters, digits, '.', '_' and '-'")
    return FillOrder(
        order_id=order.order_id,
        user_id=user_id,
        fill_id=fill_id or f"F{len(order.fill_ids) + 1}",
        quantity=quantity,
        price=price,
    )


# ---------------------------------------------------------------------------
# Order endpoints
# ---------------------------------------------------------------------------


def order_details_from_request(request_body: OrderTerms, request: Request) -> OrderDetails:
    """Convert and validate the order fields of a request, raising 400 if they are malformed.

    A product given by another of its names (``HH``) is put on the order under its own.
    """
    if not request_body.instrument.strip():
        raise HTTPException(status_code=400, detail="Instrument must not be empty")
    if request_body.side not in ("Buy", "Sell"):
        raise HTTPException(status_code=400, detail="Side must be 'Buy' or 'Sell'")
    try:
        fields = request_body.model_dump(include=set(CreateOrderRequest.model_fields))
        if fields.pop("months", None):
            assert isinstance(request_body, CreateOrderRequest)
            details = strip_from_fields(request_body.months, fields, products_in_use(request.app))
        else:
            details = details_from_fields(**fields)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    invalid = validate_details(details)
    if invalid:
        raise HTTPException(status_code=400, detail=invalid)
    try:
        product = find_product(details.instrument, products_in_use(request.app))
    except ValueError:
        return details  # not one of ours: the credit check refuses it, which puts it on record
    try:
        check_option(details.option_type, product)
        check_contract(details.quantity, details.unit, details.delivery_period, product)
        check_still_trading(details.delivery_period, product, datetime.now(timezone.utc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return replace(details, instrument=product.name)


def _require_whole_lots(request: Request, order: OrderSnapshot, quantity: float | None) -> None:
    """Refuse part of a lot of a future with 400, whether it amends the order, fills it or corrects a trade."""
    try:
        product = find_product(order.details.instrument, products_in_use(request.app))
    except ValueError:
        return  # it has left the product list since, so nothing says that it is a future
    if quantity is not None:
        try:
            check_whole_lots(quantity, product)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))


def submit_new_order(request: Request, details: OrderDetails, *, order_id: str | None = None) -> OrderResponse:
    """Credit check and submit a new order as the requesting user.

    :raises HTTPException: 422 if a pre-trade check refuses it (the order is then on record as
        ``Rejected``), 403 if the user is not entitled, 503 if the engine or a check is unavailable.
    """
    engine = _engine(request)
    _refresh_credit(request, engine, details.counterparty)
    message = NewOrder(order_id=order_id or new_order_id(), user_id=_user_id(request), details=details)
    return _apply(request, engine, message)


@router.post("", response_model=OrderResponse, status_code=201)
def create_order(request_body: CreateOrderRequest, request: Request) -> OrderResponse:
    """Submit a new order.

    A malformed order is refused with 400 and nothing is recorded.  A well-formed order that
    fails the credit check is recorded as ``Rejected`` and refused with 422.  If credit overrides are
    switched on, one that only lacks a credit limit is created on hold instead (``credit_hold``).  If limit
    extensions are, so is one that the limit has no room for.
    """
    return submit_new_order(request, order_details_from_request(request_body, request))


@router.get("", response_model=list[OrderResponse])
def list_orders(request: Request) -> list[OrderResponse]:
    """List all orders, most recent first."""
    return [_order_response(request, o) for o in orders_to_dicts(_engine(request))]


@router.get("/{order_id}", response_model=OrderResponse)
def get_order(order_id: str, request: Request) -> OrderResponse:
    """Get a single order by ID."""
    return _order_response(request, order_to_dict(_existing(_engine(request), order_id)))


@router.patch("/{order_id}", response_model=OrderResponse)
def update_order(order_id: str, request_body: UpdateOrderRequest, request: Request) -> OrderResponse:
    """Move an order to a new status, or amend its quantity and price.

    Only the transitions the order lifecycle allows are applied; anything else is refused with 409.
    """
    body = request_body
    amending = body.quantity is not None or body.price is not None
    valid_statuses = {s.value for s in OrderStatus}
    if body.status is None and not amending:
        raise HTTPException(status_code=400, detail="Provide a status, or a quantity and/or price to amend")
    if body.status is not None and body.status not in valid_statuses:
        raise HTTPException(status_code=400, detail=f"Invalid status. Must be one of: {sorted(valid_statuses)}")
    if body.status is not None and amending:
        raise HTTPException(status_code=400, detail="Send an amendment separately from a status change")

    engine = _engine(request)
    order = _existing(engine, order_id)
    user_id = _user_id(request)
    message: OrderMessage

    if body.status is None:
        message = AmendOrder(
            order_id=order_id,
            user_id=user_id,
            quantity=None if body.quantity is None else _number(body.quantity, "Quantity"),
            price=None if body.price is None else _number(body.price, "Price"),
        )
        _require_whole_lots(request, order, message.quantity)
        _refresh_credit(request, engine, order.details.counterparty)
    elif body.status == OrderStatus.PENDING.value:
        raise HTTPException(status_code=409, detail="An order cannot be moved back to 'Pending'")
    elif body.status == OrderStatus.WORKING.value:
        message = AcceptOrder(order_id=order_id, user_id=user_id)
        # Checked again here: the credit system may have changed its mind since the order was entered
        _refresh_credit(request, engine, order.details.counterparty)
    elif body.status == OrderStatus.REJECTED.value:
        message = RejectOrder(order_id=order_id, user_id=user_id, reason=body.reason)
    elif body.status == OrderStatus.CANCELLED.value:
        message = CancelOrder(order_id=order_id, user_id=user_id, reason=body.reason)
    else:
        message = _fill_to_status(order, body, user_id)
        _require_whole_lots(request, order, message.quantity)

    return _apply(request, engine, message)


def _fill_to_status(order: OrderSnapshot, body: UpdateOrderRequest, user_id: str) -> FillOrder:
    """Build the fill that takes the order to the requested filled status and total filled quantity."""
    full = body.status == OrderStatus.FILLED.value
    if body.filled_quantity is None:
        if not full:
            raise HTTPException(status_code=400, detail="'Partially Filled' needs a filled_quantity")
        total = order.details.quantity
    else:
        total = _number(body.filled_quantity, "Filled quantity")

    if full and total != order.details.quantity:
        raise HTTPException(status_code=400, detail="'Filled' needs filled_quantity to equal the order quantity")
    if not full and total >= order.details.quantity:
        raise HTTPException(status_code=400, detail="'Partially Filled' needs filled_quantity below the order quantity")
    if total <= order.filled_quantity:
        raise HTTPException(
            status_code=400,
            detail=f"filled_quantity must exceed the {order.filled_quantity:g} already filled",
        )
    return _fill_message(order, user_id, total - order.filled_quantity, body.fill_price or "", "")


@router.post("/{order_id}/fills", response_model=OrderResponse)
def fill_order_endpoint(order_id: str, request_body: FillRequest, request: Request) -> OrderResponse:
    """Record one execution against a ``Working`` or ``Partially Filled`` order."""
    engine = _engine(request)
    order = _existing(engine, order_id)
    quantity = _number(request_body.quantity, "Quantity")
    _require_whole_lots(request, order, quantity)
    message = _fill_message(order, _user_id(request), quantity, request_body.price, request_body.fill_id.strip())
    return _apply(request, engine, message)


def apply_credit_message(
    request: Request, message: ApproveCredit | DeclineCredit | RequestCreditExtension | DecideCreditExtension
) -> OrderResponse:
    """Send a message about an order's credit override or limit extension and return the order."""
    engine = _engine(request)
    order = _existing(engine, message.order_id)
    _refresh_credit(request, engine, order.details.counterparty)
    return _apply(request, engine, message)


@router.post("/{order_id}/cancel", response_model=OrderResponse)
def cancel_order_endpoint(order_id: str, request: Request) -> OrderResponse:
    """Cancel an open order. Any quantity already filled stays filled."""
    engine = _engine(request)
    _existing(engine, order_id)
    return _apply(request, engine, CancelOrder(order_id=order_id, user_id=_user_id(request)))


# ---------------------------------------------------------------------------
# Trades booked from fills
# ---------------------------------------------------------------------------


def _trade_responses(request: Request, bookings: Iterable[TradeBooking]) -> list[TradeBookingResponse]:
    delivering = getattr(request.app.state, "trade_publisher", None) is not None
    return [TradeBookingResponse(**booking_to_dict(b, delivery_enabled=delivering)) for b in bookings]


@router.get("/{order_id}/trades", response_model=list[TradeBookingResponse])
def list_order_trades(order_id: str, request: Request) -> list[TradeBookingResponse]:
    """List the trades created from an order's fills, with their booking and delivery status."""
    _existing(_engine(request), order_id)
    return _trade_responses(request, get_trade_booker(request.app).bookings(order_id=order_id))


@trades_router.get("", response_model=list[TradeBookingResponse])
def list_trades(
    request: Request, status: str | None = None, undelivered: bool = False, unconfirmed: bool = False
) -> list[TradeBookingResponse]:
    """List every trade created from a fill as it now stands, oldest first.

    ``status`` filters to ``Booked`` or ``Failed``; ``undelivered=true`` shows what the downstream system
    has not yet acknowledged, which can be more than one version of a trade.  ``unconfirmed=true`` shows, on its own,
    what was sent but the ETRM has since rejected or not answered for.
    """
    _engine(request)
    if unconfirmed:
        return _trade_responses(request, get_trade_booker(request.app).unconfirmed())
    return _trade_responses(request, get_trade_booker(request.app).bookings(status=status, undelivered=undelivered))


def _trade_history(request: Request, trade_id: str) -> list[TradeBooking]:
    _engine(request)
    versions = get_trade_booker(request.app).history(trade_id)
    if not versions:
        raise HTTPException(status_code=404, detail=f"Trade {trade_id} not found")
    return versions


@trades_router.get("/{trade_id}/history", response_model=list[TradeBookingResponse])
def get_trade_history(trade_id: str, request: Request) -> list[TradeBookingResponse]:
    """Get every version of a trade, oldest first: as booked, each correction, and its cancellation."""
    return _trade_responses(request, _trade_history(request, trade_id))


@trades_router.post("/{trade_id}/correct", response_model=TradeBookingResponse)
def correct_trade(trade_id: str, request_body: CorrectTradeRequest, request: Request) -> TradeBookingResponse:
    """Correct a trade's quantity, price, portfolio or book, and tell the downstream system.

    Its order is worked out again from the corrected quantity and price.  The rest of the terms come from
    the order, so if those are wrong the trade has to be cancelled and entered again.
    """
    versions = _trade_history(request, trade_id)
    _require_change_allowed(versions, request.app.state.trade_correct_allowed, "corrected")
    trade, body = versions[0], request_body
    message = CorrectFill(
        order_id=trade.order_id,
        user_id=_user_id(request),
        fill_id=trade.fill_id,
        reason=body.reason,
        quantity=None if body.quantity is None else _number(body.quantity, "Quantity"),
        price=None if body.price is None else _number(body.price, "Price"),
        portfolio=None if body.portfolio is None else body.portfolio.strip(),
        book=None if body.book is None else body.book.strip(),
    )
    _require_whole_lots(request, _existing(_engine(request), trade.order_id), message.quantity)
    return _change_trade(request, trade_id, message)


@trades_router.post("/{trade_id}/cancel", response_model=TradeBookingResponse)
def cancel_trade(trade_id: str, request_body: CancelTradeRequest, request: Request) -> TradeBookingResponse:
    """Cancel a trade, and tell the downstream system. Its quantity goes back to the order, if that is still open."""
    versions = _trade_history(request, trade_id)
    _require_change_allowed(versions, request.app.state.trade_cancel_allowed, "cancelled")
    trade = versions[0]
    message = CancelFill(
        order_id=trade.order_id, user_id=_user_id(request), fill_id=trade.fill_id, reason=request_body.reason
    )
    return _change_trade(request, trade_id, message)


@trades_router.post("/{trade_id}/resend", response_model=list[TradeResendResponse])
def resend_trade(trade_id: str, request_body: ResendTradeRequest, request: Request) -> list[TradeResendResponse]:
    """Send a trade the ETRM refused to it again, once what was wrong there has been put right.

    It goes with the same trade ID and version, in the customer's names as they are now.  A trade the ETRM has booked, or
    has not answered for, is not sent.  The answer lists the versions that will be sent.
    """
    _trade_history(request, trade_id)
    if not request.app.state.trade_resend_allowed:
        raise HTTPException(status_code=409, detail="Refused trades are processed again in the ETRM here, not resent")
    if (publisher := getattr(request.app.state, "trade_publisher", None)) is None:
        raise HTTPException(status_code=409, detail="Trades are not being sent anywhere")
    if not request_body.reason.strip():
        raise HTTPException(status_code=422, detail="A reason is required")
    try:
        resends = get_trade_booker(request.app).resend(trade_id, user_id=_user_id(request), reason=request_body.reason)
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=f"{trade_id} cannot be sent again: {exc}")
    publisher.notify()
    return [TradeResendResponse(**asdict(resend)) for resend in resends]


@trades_router.get("/{trade_id}/resends", response_model=list[TradeResendResponse])
def list_trade_resends(trade_id: str, request: Request) -> list[TradeResendResponse]:
    """List every time a refused version of this trade was sent again, by whom and why, oldest first."""
    _trade_history(request, trade_id)
    return [TradeResendResponse(**asdict(resend)) for resend in get_trade_booker(request.app).resends(trade_id)]


def _require_change_allowed(versions: list[TradeBooking], allowed: bool, change: str) -> None:
    """Refuse a change the customer makes in the ETRM only, unless the ETRM never took the trade."""
    if not allowed and any(v.status == BOOKED and v.reply_status != REJECTED for v in versions):
        raise HTTPException(status_code=409, detail=f"Trades are {change} in the ETRM here, not on this platform")


def _change_trade(request: Request, trade_id: str, message: CorrectFill | CancelFill) -> TradeBookingResponse:
    _apply(request, _engine(request), message)
    return _trade_responses(request, _trade_history(request, trade_id)[-1:])[0]
