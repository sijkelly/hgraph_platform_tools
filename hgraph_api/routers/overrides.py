"""Credit override and limit extension endpoints, for orders the credit limit does not cover.

An override lets an order go ahead with no credit limit, once every approval has been given.  A limit
extension asks credit to raise the limit instead; the order goes ahead once the credit system has.  Both are
off unless the deployment switches them on.  Approvers need their own role, which is checked whether or not
entitlements are enforced elsewhere.
"""

from fastapi import APIRouter, Request

from hgraph_api.routers.orders import apply_credit_message
from hgraph_api.schemas.orders import (
    ApproveOverrideRequest,
    CreditMessageResponse,
    CreditReasonRequest,
    OrderResponse,
    OverridesResponse,
)
from hgraph_api.services.order_engine import get_order_engine
from hgraph_oms.model import ApproveCredit, DecideCreditExtension, DeclineCredit, RequestCreditExtension

__all__ = ("router",)

# Not under /credit, whose write endpoints need manage_credit
router = APIRouter(prefix="/api/v1/overrides", tags=["overrides"])


def _user_id(request: Request) -> str:
    return getattr(request.state, "user_id", "")


@router.get("", response_model=OverridesResponse)
def get_overrides(request: Request) -> OverridesResponse:
    """Return what is switched on, and each message to credit with whether it has been delivered."""
    rules = get_order_engine(request.app).credit_rules
    # They carry the limits asked for
    hidden = getattr(request.state, "hides_credit", False)
    messages = [] if hidden else request.app.state.credit_messages.messages()
    return OverridesResponse(
        required_approvals=list(rules.override_approvals),
        limit_extensions=rules.limit_extensions,
        messages=[CreditMessageResponse(**vars(m)) for m in messages],
    )


@router.post("/{order_id}/approve", response_model=OrderResponse)
def approve_override(order_id: str, request_body: ApproveOverrideRequest, request: Request) -> OrderResponse:
    """Give one approval. The order can be accepted once every required approval has been given."""
    message = ApproveCredit(
        order_id=order_id, user_id=_user_id(request), approval=request_body.approval, reason=request_body.reason
    )
    return apply_credit_message(request, message)


@router.post("/{order_id}/decline", response_model=OrderResponse)
def decline_override(order_id: str, request_body: CreditReasonRequest, request: Request) -> OrderResponse:
    """Refuse the override, which rejects the order. Any one approver can do this."""
    message = DeclineCredit(order_id=order_id, user_id=_user_id(request), reason=request_body.reason)
    return apply_credit_message(request, message)


@router.post("/{order_id}/request-extension", response_model=OrderResponse)
def request_extension(order_id: str, request_body: CreditReasonRequest, request: Request) -> OrderResponse:
    """Ask credit to raise the counterparty's limit to what this order needs."""
    message = RequestCreditExtension(order_id=order_id, user_id=_user_id(request), reason=request_body.reason)
    return apply_credit_message(request, message)


@router.post("/{order_id}/approve-extension", response_model=OrderResponse)
def approve_extension(order_id: str, request_body: CreditReasonRequest, request: Request) -> OrderResponse:
    """Agree to the higher limit. The order can be accepted once the credit system has raised it."""
    message = DecideCreditExtension(
        order_id=order_id, user_id=_user_id(request), approved=True, reason=request_body.reason
    )
    return apply_credit_message(request, message)


@router.post("/{order_id}/decline-extension", response_model=OrderResponse)
def decline_extension(order_id: str, request_body: CreditReasonRequest, request: Request) -> OrderResponse:
    """Refuse the higher limit, which rejects the order."""
    message = DecideCreditExtension(
        order_id=order_id, user_id=_user_id(request), approved=False, reason=request_body.reason
    )
    return apply_credit_message(request, message)
