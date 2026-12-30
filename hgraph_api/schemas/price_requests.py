"""Schemas for price requests between Sales and the trader."""

from pydantic import BaseModel, Field

from hgraph_api.schemas.orders import StripMonthField
from hgraph_oms.price_requests import MAX_VALID_MINUTES

__all__ = ("AskPriceRequest", "QuotePriceRequest", "OrderAtQuoteRequest", "ClosePriceRequest", "PriceRequestResponse")


class PricedTerms(BaseModel):
    """What is to be priced: an order without its price.

    A strip can have a volume for each month, and is then priced with one price for them all.  It is asked for
    without a ``quantity``, which is worked out as it is for an order.
    """

    instrument: str
    side: str
    quantity: str = ""
    unit: str = ""
    counterparty: str = ""
    delivery_period: str = ""
    portfolio: str = ""
    book: str = ""
    option_type: str = ""
    strike: str = ""
    months: list[StripMonthField] = []


class AskPriceRequest(PricedTerms):
    """Ask the desk for a price. ``side`` is the side the order would have."""

    note: str = Field(default="", max_length=500)


class QuotePriceRequest(BaseModel):
    """A trader's price and how long it stands."""

    price: str
    valid_minutes: int = Field(ge=1, le=MAX_VALID_MINUTES)


class OrderAtQuoteRequest(BaseModel):
    """Place the order. ``price`` is the quote the user saw, so that a changed one is never taken unseen."""

    price: str


class ClosePriceRequest(BaseModel):
    """Optional reason for declining or withdrawing."""

    reason: str = Field(default="", max_length=500)


class PriceRequestResponse(BaseModel):
    """A price request and its answer.

    ``status`` is ``Asked``, ``Quoted``, ``Ordered``, ``Declined`` or ``Withdrawn``.  ``expired`` is true for a
    quote whose time has run out; the trader can still quote again.
    """

    request_id: str
    status: str
    terms: PricedTerms
    note: str
    asked_by: str
    asked_at: str
    price: str
    valid_until: str
    expired: bool
    quoted_by: str
    quoted_at: str
    closed_by: str
    closed_at: str
    order_id: str
    reason: str
