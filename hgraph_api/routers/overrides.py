"""Credit override endpoints: approvers decide whether an order goes ahead without a credit limit.

Overrides are off unless ``CREDIT_OVERRIDE_APPROVALS`` is set.  Each approval needs its own role, which
is checked whether or not entitlements are enforced elsewhere.
"""

from fastapi import APIRouter, Request

from hgraph_api.routers.orders import decide_override
from hgraph_api.schemas.orders import (
    ApproveOverrideRequest,
    DeclineOverrideRequest,
    OrderResponse,
    OverrideReportResponse,
    OverridesResponse,
)
from hgraph_api.services.order_engine import get_order_engine
from hgraph_oms.model import ApproveCredit, DeclineCredit

__all__ = ("router",)

# Not under /credit, whose write endpoints need manage_credit
router = APIRouter(prefix="/api/v1/overrides", tags=["overrides"])


def _user_id(request: Request) -> str:
    return getattr(request.state, "user_id", "")


@router.get("", response_model=OverridesResponse)
def get_overrides(request: Request) -> OverridesResponse:
    """Return the approvals an override needs, and each override with whether the credit system has it."""
    engine = get_order_engine(request.app)
    reports = request.app.state.override_reports.reports()
    return OverridesResponse(
        required_approvals=list(engine.credit_rules.override_approvals),
        reports=[OverrideReportResponse(**vars(r)) for r in reports],
    )


@router.post("/{order_id}/approve", response_model=OrderResponse)
def approve_override(order_id: str, request_body: ApproveOverrideRequest, request: Request) -> OrderResponse:
    """Give one approval. The order can be accepted once every required approval has been given."""
    message = ApproveCredit(
        order_id=order_id, user_id=_user_id(request), approval=request_body.approval, reason=request_body.reason
    )
    return decide_override(request, message)


@router.post("/{order_id}/decline", response_model=OrderResponse)
def decline_override(order_id: str, request_body: DeclineOverrideRequest, request: Request) -> OrderResponse:
    """Refuse the override, which rejects the order. Any one approver can do this."""
    return decide_override(
        request, DeclineCredit(order_id=order_id, user_id=_user_id(request), reason=request_body.reason)
    )
