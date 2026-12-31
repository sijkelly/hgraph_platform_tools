"""Pydantic models for order API request/response serialisation."""

from typing import Any, Literal, Optional

from pydantic import BaseModel

__all__ = (
    "ApproveOverrideRequest",
    "CreateOrderRequest",
    "CreditApprovalResponse",
    "CreditExtensionResponse",
    "CreditMessageResponse",
    "CreditReasonRequest",
    "FillRequest",
    "NLPParseRequest",
    "NLPParseResponse",
    "OrderField",
    "OrderResponse",
    "OrderTerms",
    "OverridesResponse",
    "ProposalDecisionRequest",
    "ProposalResponse",
    "ProposeOrderRequest",
    "StripMonthField",
    "TradeBookingResponse",
    "UpdateOrderRequest",
)


class OrderField(BaseModel):
    """A single parsed order field with confidence."""

    value: str
    confidence: float = 1.0


class NLPParseResponse(BaseModel):
    """Response from NLP order parsing — structured fields extracted from free text.

    ``warnings`` lists what a reviewer must fix or accept before the order would submit and book,
    such as an instrument that is not in the product reference data.  ``months`` is there for a strip that varies
    by month, as an order takes it; ``quantity`` is then left out, and ``price`` if each month has its own.
    """

    instrument: Optional[OrderField] = None
    side: Optional[OrderField] = None
    quantity: Optional[OrderField] = None
    unit: Optional[OrderField] = None
    price: Optional[OrderField] = None
    counterparty: Optional[OrderField] = None
    delivery_period: Optional[OrderField] = None
    order_type: Optional[OrderField] = None
    portfolio: Optional[OrderField] = None
    book: Optional[OrderField] = None
    option_type: Optional[OrderField] = None
    strike: Optional[OrderField] = None
    months: list["StripMonthField"] = []
    notes: Optional[str] = None
    warnings: list[str] = []
    raw_text: str


class NLPParseRequest(BaseModel):
    """Request to parse free text into structured order fields."""

    text: str
    context: Optional[str] = None


class StripMonthField(BaseModel):
    """One month (``2027-01``) of a strip. ``price`` is empty if the order has one price for every month."""

    month: str
    quantity: str
    price: str = ""


class OrderTerms(BaseModel):
    """The terms of an order that is the same throughout its delivery period.

    An option needs ``option_type`` (``Call`` or ``Put``) and ``strike``, and its ``price`` is the premium.
    """

    instrument: str
    side: str
    quantity: str
    unit: str = ""
    price: str = ""
    counterparty: str = ""
    delivery_period: str = ""
    order_type: str = "Limit"
    portfolio: str = ""
    book: str = ""
    option_type: str = ""
    strike: str = ""


class CreateOrderRequest(OrderTerms):
    """Request to create a new order.

    A strip can have a volume, and also a price, for each month: ``months`` then lists every month of the
    delivery period, and ``quantity`` is left out, as is ``price`` if the months have theirs.
    """

    quantity: str = ""
    months: list[StripMonthField] = []


class UpdateOrderRequest(BaseModel):
    """Request to move an order to a new status, or to amend it.

    With ``status``:

    * ``Working`` accepts a ``Pending`` order; ``Rejected`` declines it.
    * ``Cancelled`` cancels an open order.
    * ``Partially Filled`` / ``Filled`` record a fill.  ``filled_quantity`` is the order's
      total filled quantity after the fill (optional for ``Filled``).  ``fill_price``
      defaults to the order's limit price and is required for a market order.

    Without ``status``, ``quantity`` and/or ``price`` amend an open order.
    """

    status: Optional[str] = None
    filled_quantity: Optional[str] = None
    fill_price: Optional[str] = None
    quantity: Optional[str] = None
    price: Optional[str] = None
    reason: str = ""


class FillRequest(BaseModel):
    """One execution against an order.

    ``price`` defaults to the order's limit price.  ``fill_id`` must be unique per order;
    resending the same ``fill_id`` is refused, so a retry cannot double-count.
    """

    quantity: str
    price: str = ""
    fill_id: str = ""


class CorrectTradeRequest(BaseModel):
    """What a trade should have been. Leave out whatever was right."""

    quantity: str | None = None
    price: str | None = None
    portfolio: str | None = None
    book: str | None = None
    reason: str


class CancelTradeRequest(BaseModel):
    """Why a trade is being cancelled."""

    reason: str


class ResendTradeRequest(BaseModel):
    """Why a refused trade can now be booked.

    ``not_in_etrm`` says that the caller has looked, and that nobody has booked it there by hand.  Only a person can
    know that, and if somebody has, sending it again could book it twice.
    """

    reason: str
    not_in_etrm: Literal[True]


class TradeResendResponse(BaseModel):
    """One time a refused version of a trade was sent again. ``refusal`` is why the ETRM had refused it."""

    trade_id: str
    version: int
    refusal: str
    resent_by: str
    reason: str
    resent_at: str


class CreditApprovalResponse(BaseModel):
    """An approval given for an order's credit override."""

    approval: str
    user_id: str
    reason: str
    approved_at: str


class CreditExtensionResponse(BaseModel):
    """A request to raise the counterparty's limit for this order, and what credit decided.

    ``status`` is ``Requested``, ``Approved`` or ``Declined``.  ``current_limit`` is null if there is none.
    Both limits are null for somebody who is not shown credit.
    """

    requested_limit: Optional[float]
    current_limit: Optional[float]
    currency: str
    order_value: float
    status: str
    requested_by: str
    reason: str
    requested_at: str
    decided_by: str
    decision_reason: str
    decided_at: str


class ApproveOverrideRequest(BaseModel):
    """One approval of an order's credit override. ``approval`` is one of the required approvals."""

    approval: str
    reason: str


class CreditReasonRequest(BaseModel):
    """Why someone declines an override, or asks for, approves or declines a limit extension."""

    reason: str


class CreditMessageResponse(BaseModel):
    """A message to the credit system or the credit officer.

    ``status`` is ``Pending`` until it is delivered, or ``Not sent`` if the officer had no address set.
    """

    message_id: str
    recipient: str
    order_id: str
    message: dict[str, Any]
    status: str
    attempts: int
    detail: str
    updated_at: str


class OverridesResponse(BaseModel):
    """How credit overrides and limit extensions work in this deployment, and the messages sent about them.

    ``required_approvals`` is empty when overrides are switched off.
    """

    required_approvals: list[str]
    limit_extensions: bool
    messages: list[CreditMessageResponse]


class OrderResponse(BaseModel):
    """Full order representation.

    ``credit_hold`` says why a ``Pending`` order cannot be accepted until a credit override is
    approved or the limit is raised, and is empty otherwise.  ``credit_override`` is true once it was accepted on one.
    ``entered_by`` is who entered the order and anyone who amended it: by default they cannot fill it.
    ``months`` is filled in for a strip that varies by month.  ``quantity`` is then what it would be if it
    delivered the same total evenly, and ``price`` the average over the volume.
    """

    order_id: str
    instrument: str
    side: str
    quantity: str
    unit: str
    price: str
    counterparty: str
    delivery_period: str
    order_type: str
    portfolio: str
    book: str
    months: list[StripMonthField] = []
    option_type: str = ""
    strike: str = ""
    status: str
    filled_quantity: str
    average_price: str = ""
    reason: str = ""
    credit_hold: str = ""
    credit_approvals: list[CreditApprovalResponse] = []
    credit_override: bool = False
    credit_extension: Optional[CreditExtensionResponse] = None
    version: int = 0
    created_by: str = ""
    entered_by: list[str] = []
    updated_by: str = ""
    created_at: str
    updated_at: str


class TradeBookingResponse(BaseModel):
    """A trade created from one fill, and whether it reached the booking pipeline.

    ``status`` is ``Booked``, ``Failed``, or ``Not needed`` for a trade cancelled before it could be booked;
    ``detail`` is the booked file or the reason there is none.

    ``version`` starts at 1 and goes up with each correction and when the trade is cancelled; ``changed_by``
    and ``change_reason`` say who made this version and why.

    ``delivery_status`` is ``Sent`` once the trade was accepted where it is sent, ``Pending``
    while it is waiting or being retried (``delivery_detail`` then holds the latest error), and
    empty when delivery is not configured.

    ``reply_status`` is what the ETRM then said: ``Acknowledged`` with its ``deal_number``, ``Rejected`` with the
    reason in ``reply_detail``, or ``Waiting`` for its answer.  It is empty when no answer is expected.
    """

    trade_id: str
    order_id: str
    fill_id: str
    quantity: str
    price: str
    portfolio: str = ""
    book: str = ""
    executed_at: str
    status: str
    detail: str
    updated_at: str
    version: int = 1
    cancelled: bool = False
    changed_by: str = ""
    change_reason: str = ""
    delivery_status: str = ""
    delivery_attempts: int = 0
    delivery_detail: str = ""
    delivery_updated_at: str = ""
    reply_status: str = ""
    deal_number: str = ""
    reply_detail: str = ""
    reply_updated_at: str = ""


class ProposeOrderRequest(CreateOrderRequest):
    """A drafted order for a person to confirm. Nothing is submitted until they do.

    ``source_text`` is the message the order was drafted from and ``rationale`` is the
    drafter's explanation; both are shown to the person deciding.
    """

    source_text: str = ""
    rationale: str = ""


class ConfirmProposalRequest(BaseModel):
    """What to order instead of the terms proposed, if the person confirming changed any.

    :param order: Every term, not only those that changed.
    """

    order: CreateOrderRequest | None = None


class ProposalDecisionRequest(BaseModel):
    """Optional reason when dismissing a proposal."""

    reason: str = ""


class ProposalResponse(BaseModel):
    """An order proposal and what was decided about it.

    ``status`` is ``Proposed``, ``Confirmed`` or ``Dismissed``.  ``order_id`` is set once confirmed.
    A strip's ``order`` has its ``months``, and the quantity and average price that follow from them.
    ``confirmed_order`` is what was ordered if whoever confirmed it changed the terms; ``order`` stays as drafted.
    """

    proposal_id: str
    status: str
    order: CreateOrderRequest
    confirmed_order: CreateOrderRequest | None
    proposed_by: str
    source_text: str
    rationale: str
    created_at: str
    decided_by: str
    decided_at: str
    order_id: str
    reason: str
