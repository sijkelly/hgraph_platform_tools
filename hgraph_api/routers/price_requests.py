"""Price request endpoints: Sales asks, a trader quotes, and the quote can become an order.

The order is submitted as the person placing it, as a Limit order at the quoted price, through the
same checks as any other order.
"""

import logging
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, HTTPException, Request

from hgraph_api.routers.orders import order_details_from_request, submit_new_order
from hgraph_api.schemas.orders import CreateOrderRequest, OrderResponse
from hgraph_api.schemas.price_requests import (
    AskPriceRequest,
    ClosePriceRequest,
    OrderAtQuoteRequest,
    PriceRequestResponse,
    PricedTerms,
    QuotePriceRequest,
)
from hgraph_api.services.order_engine import format_number, new_order_id, order_db_target
from hgraph_oms.price_requests import (
    ASKED,
    DECLINED,
    QUOTED,
    WITHDRAWN,
    PriceRequest,
    PriceRequestStore,
    why_not_orderable,
)

__all__ = ("router", "PRICE_REQUESTS_DB")

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/price-requests", tags=["price requests"])

PRICE_REQUESTS_DB = "price_requests.db"


def _store(request: Request) -> PriceRequestStore:
    app = request.app
    target = order_db_target(app, getattr(app.state, "db_dir", "."), PRICE_REQUESTS_DB)
    # Opening a store creates its table, so keep one per database rather than one per request
    stores: dict[str, PriceRequestStore] = app.state.__dict__.setdefault("_price_request_stores", {})
    store = stores.get(target)
    if store is None:
        store = stores[target] = PriceRequestStore(target)
    return store


def _user_id(request: Request) -> str:
    return getattr(request.state, "user_id", "")


def _response(found: PriceRequest) -> PriceRequestResponse:
    expired = found.status == QUOTED and datetime.fromisoformat(found.valid_until) <= datetime.now(timezone.utc)
    return PriceRequestResponse(
        request_id=found.request_id,
        status=found.status,
        terms=PricedTerms(**found.fields),
        note=found.note,
        asked_by=found.asked_by,
        asked_at=found.asked_at,
        price=found.price,
        valid_until=found.valid_until,
        expired=expired,
        quoted_by=found.quoted_by,
        quoted_at=found.quoted_at,
        closed_by=found.closed_by,
        closed_at=found.closed_at,
        order_id=found.order_id,
        reason=found.reason,
    )


def _as_order(terms: dict[str, Any], **price: str) -> CreateOrderRequest:
    """The order these terms would make. A strip's quantity follows from its months, so an order leaves it out."""
    return CreateOrderRequest(**{**terms, **price, "quantity": "" if terms.get("months") else terms["quantity"]})


def _existing(store: PriceRequestStore, request_id: str) -> PriceRequest:
    found = store.get(request_id)
    if found is None:
        raise HTTPException(status_code=404, detail=f"Price request {request_id} not found")
    return found


def _require_open(found: PriceRequest) -> None:
    if found.status not in (ASKED, QUOTED):
        raise HTTPException(
            status_code=409, detail=f"Price request {found.request_id} is already {found.status.lower()}"
        )


def _changed(store: PriceRequestStore, request_id: str, changed: PriceRequest | None) -> PriceRequestResponse:
    if changed is None:  # somebody else got there first
        _require_open(_existing(store, request_id))
        raise HTTPException(status_code=409, detail=f"Price request {request_id} has just changed. Try again")
    return _response(changed)


@router.post("", response_model=PriceRequestResponse, status_code=201)
def ask_for_price(request_body: AskPriceRequest, request: Request) -> PriceRequestResponse:
    """Ask the desk for a price. Terms that could never become an order are refused with 400."""
    if any(month.price for month in request_body.months):
        raise HTTPException(status_code=400, detail="Leave out the price of each month: the trader gives one price")
    if request_body.months and request_body.quantity.strip():
        raise HTTPException(status_code=400, detail="Give the quantity by month or for the whole order, not both")
    fields = request_body.model_dump(include=set(PricedTerms.model_fields))
    details = order_details_from_request(_as_order(fields, order_type="Market"), request)
    fields |= {"instrument": details.instrument}
    if details.months:
        fields["quantity"] = format_number(details.quantity)
    found = _store(request).ask(fields, asked_by=_user_id(request), note=request_body.note)
    logger.info("Price request %s made by %s", found.request_id, found.asked_by)
    return _response(found)


@router.get("", response_model=list[PriceRequestResponse])
def list_price_requests(request: Request, status: str | None = None) -> list[PriceRequestResponse]:
    """List price requests, newest first, optionally only those with one ``status``."""
    return [_response(found) for found in _store(request).requests(status=status)]


@router.get("/{request_id}", response_model=PriceRequestResponse)
def get_price_request(request_id: str, request: Request) -> PriceRequestResponse:
    return _response(_existing(_store(request), request_id))


@router.post("/{request_id}/quote", response_model=PriceRequestResponse)
def quote_price(request_id: str, request_body: QuotePriceRequest, request: Request) -> PriceRequestResponse:
    """Give a price, or replace the last one. Refused with 403 for whoever asked."""
    store = _store(request)
    found = _existing(store, request_id)
    _require_open(found)
    if _user_id(request) == found.asked_by:
        raise HTTPException(status_code=403, detail="A price must be given by someone other than whoever asked for it")
    price = request_body.price.strip()
    order_details_from_request(_as_order(found.fields, price=price), request)  # refuse an unusable price
    quoted = store.quote(request_id, price=price, valid_minutes=request_body.valid_minutes, quoted_by=_user_id(request))
    return _changed(store, request_id, quoted)


@router.post("/{request_id}/order", response_model=OrderResponse, status_code=201)
def order_at_quote(request_id: str, request_body: OrderAtQuoteRequest, request: Request) -> OrderResponse:
    """Place the order at the quoted price, as the requesting user.

    Refused with 409 if the quote has expired or changed, and with 403 for the trader who gave it.  If a
    pre-trade check refuses the order, the quote is used up and the request points at the ``Rejected`` order.
    """
    store = _store(request)
    found = _existing(store, request_id)
    price = request_body.price.strip()
    refused = why_not_orderable(found, price=price)
    if refused:
        raise HTTPException(status_code=409, detail=refused)
    user_id = _user_id(request)
    if user_id == found.quoted_by:
        raise HTTPException(status_code=403, detail="The order must be placed by someone other than who quoted it")

    details = order_details_from_request(_as_order(found.fields, price=price), request)
    order_id = new_order_id()
    # Use up the quote first, so that two people ordering at once cannot both submit
    if store.order(request_id, price=price, order_id=order_id, ordered_by=user_id) is None:
        refused = why_not_orderable(_existing(store, request_id), price=price)
        raise HTTPException(status_code=409, detail=refused or f"Price request {request_id} has just changed")
    try:
        return submit_new_order(request, details, order_id=order_id)
    except HTTPException as exc:
        if exc.status_code == 503:
            store.undo_order(request_id, order_id=order_id)  # nothing was submitted; let it be placed again
        raise


@router.post("/{request_id}/ask-again", response_model=PriceRequestResponse)
def ask_again(request_id: str, request: Request) -> PriceRequestResponse:
    """Ask for a fresh price, for when the quote has expired or is no good."""
    store = _store(request)
    _require_open(_existing(store, request_id))
    return _changed(store, request_id, store.ask_again(request_id, asked_by=_user_id(request)))


def _close(request_id: str, status: str, request: Request, body: ClosePriceRequest | None) -> PriceRequestResponse:
    store = _store(request)
    _require_open(_existing(store, request_id))
    reason = body.reason if body else ""
    return _changed(store, request_id, store.close(request_id, status, closed_by=_user_id(request), reason=reason))


@router.post("/{request_id}/decline", response_model=PriceRequestResponse)
def decline_to_price(request_id: str, request: Request, request_body: ClosePriceRequest | None = None):
    """A trader will not price this, or takes back a quote."""
    return _close(request_id, DECLINED, request, request_body)


@router.post("/{request_id}/withdraw", response_model=PriceRequestResponse)
def withdraw_request(request_id: str, request: Request, request_body: ClosePriceRequest | None = None):
    """The price is no longer wanted."""
    return _close(request_id, WITHDRAWN, request, request_body)
