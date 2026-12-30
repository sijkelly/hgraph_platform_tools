"""Order proposal endpoints: an agent drafts an order, a person confirms or dismisses it.

Creating a proposal changes nothing in the order book.  Confirming one submits the order as
the confirming user, through the same checks as any other order, and the person confirming
must not be the one who drafted it.  They can change the terms as they confirm, and the draft
stays on record as it was.
"""

import logging
import os
from typing import Any

from fastapi import APIRouter, HTTPException, Request

from hgraph_api.routers.orders import order_details_from_request, submit_new_order
from hgraph_api.schemas.orders import (
    ConfirmProposalRequest,
    CreateOrderRequest,
    OrderResponse,
    ProposalDecisionRequest,
    ProposalResponse,
    ProposeOrderRequest,
)
from hgraph_api.services.order_engine import format_number, new_order_id, order_db_target
from hgraph_oms.model import OrderDetails
from hgraph_oms.proposals import CONFIRMED, DISMISSED, PROPOSED, OrderProposal, ProposalStore

__all__ = ("router", "PROPOSALS_DB")

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/proposals", tags=["proposals"])

PROPOSALS_DB = "order_proposals.db"


def _store(request: Request) -> ProposalStore:
    app = request.app
    target = order_db_target(app, getattr(app.state, "db_dir", "."), PROPOSALS_DB)
    # Opening a store creates its table, so keep one per database rather than one per request
    stores: dict[str, ProposalStore] = app.state.__dict__.setdefault("_proposal_stores", {})
    store = stores.get(target)
    if store is None:
        store = stores[target] = ProposalStore(target)
    return store


def _user_id(request: Request) -> str:
    return getattr(request.state, "user_id", "")


def _response(proposal: OrderProposal) -> ProposalResponse:
    return ProposalResponse(
        proposal_id=proposal.proposal_id,
        status=proposal.status,
        order=CreateOrderRequest(**proposal.fields),
        confirmed_order=(
            CreateOrderRequest(**proposal.confirmed_fields) if proposal.confirmed_fields is not None else None
        ),
        proposed_by=proposal.proposed_by,
        source_text=proposal.source_text,
        rationale=proposal.rationale,
        created_at=proposal.created_at,
        decided_by=proposal.decided_by,
        decided_at=proposal.decided_at,
        order_id=proposal.order_id,
        reason=proposal.reason,
    )


def _to_show(order: CreateOrderRequest, details: OrderDetails) -> dict[str, Any]:
    """The terms to keep: those given, with the quantity and price that follow from a strip's months."""
    fields = order.model_dump(include=set(CreateOrderRequest.model_fields))
    if details.months:
        fields |= {"quantity": format_number(details.quantity), "price": format_number(details.price)}
    return fields


def _as_order(fields: dict[str, Any]) -> CreateOrderRequest:
    """The order a draft would make. What follows from a strip's months is shown, but an order leaves it out."""
    months = fields.get("months") or []
    if not months:
        return CreateOrderRequest(**fields)
    worked_out = {"quantity": "", "price": ""} if any(month["price"] for month in months) else {"quantity": ""}
    return CreateOrderRequest(**{**fields, **worked_out})


def _open_proposal(store: ProposalStore, proposal_id: str) -> OrderProposal:
    proposal = store.get(proposal_id)
    if proposal is None:
        raise HTTPException(status_code=404, detail=f"Proposal {proposal_id} not found")
    if proposal.status != PROPOSED:
        raise HTTPException(status_code=409, detail=f"Proposal {proposal_id} is already {proposal.status.lower()}")
    return proposal


@router.post("", response_model=ProposalResponse, status_code=201)
def propose_order(request_body: ProposeOrderRequest, request: Request) -> ProposalResponse:
    """Draft an order for a person to confirm. A malformed order is refused with 400."""
    details = order_details_from_request(request_body, request)  # refuse what could never be submitted
    proposal = _store(request).create(
        _to_show(request_body, details),
        proposed_by=_user_id(request),
        source_text=request_body.source_text,
        rationale=request_body.rationale,
    )
    logger.info("Order proposal %s drafted by %s", proposal.proposal_id, proposal.proposed_by)
    return _response(proposal)


@router.get("", response_model=list[ProposalResponse])
def list_proposals(request: Request, status: str | None = None) -> list[ProposalResponse]:
    """List proposals, newest first. ``status`` filters to ``Proposed``, ``Confirmed`` or ``Dismissed``."""
    return [_response(p) for p in _store(request).proposals(status=status)]


@router.get("/{proposal_id}", response_model=ProposalResponse)
def get_proposal(proposal_id: str, request: Request) -> ProposalResponse:
    proposal = _store(request).get(proposal_id)
    if proposal is None:
        raise HTTPException(status_code=404, detail=f"Proposal {proposal_id} not found")
    return _response(proposal)


@router.post("/{proposal_id}/confirm", response_model=OrderResponse, status_code=201)
def confirm_proposal(
    proposal_id: str, request: Request, request_body: ConfirmProposalRequest | None = None
) -> OrderResponse:
    """Submit the proposed order as the confirming user, or the terms they give in its place.

    Refused with 403 if the confirming user drafted the proposal.  If a pre-trade check refuses
    the order, the proposal stays confirmed and points at the ``Rejected`` order.
    """
    store = _store(request)
    proposal = _open_proposal(store, proposal_id)
    user_id = _user_id(request)
    if user_id == proposal.proposed_by:
        raise HTTPException(status_code=403, detail="A proposal must be confirmed by someone other than its author")

    drafted = _as_order(proposal.fields)
    order = (request_body.order if request_body else None) or drafted
    details = order_details_from_request(order, request)
    confirmed_fields = None if order == drafted else _to_show(order, details)
    order_id = new_order_id()
    # Claim the proposal first so two people confirming at once cannot both submit an order
    decided = store.decide(
        proposal_id, CONFIRMED, decided_by=user_id, order_id=order_id, confirmed_fields=confirmed_fields
    )
    if decided is None:
        raise HTTPException(status_code=409, detail=f"Proposal {proposal_id} has already been decided")
    try:
        return submit_new_order(request, details, order_id=order_id)
    except HTTPException as exc:
        if exc.status_code == 503:
            store.reopen(proposal_id)  # nothing was submitted; let it be confirmed again later
        raise


@router.post("/{proposal_id}/dismiss", response_model=ProposalResponse)
def dismiss_proposal(proposal_id: str, request: Request, request_body: ProposalDecisionRequest | None = None):
    """Dismiss a proposal without submitting anything."""
    store = _store(request)
    _open_proposal(store, proposal_id)
    reason = request_body.reason if request_body else ""
    decided = store.decide(proposal_id, DISMISSED, decided_by=_user_id(request), reason=reason)
    if decided is None:
        raise HTTPException(status_code=409, detail=f"Proposal {proposal_id} has already been decided")
    return _response(decided)
