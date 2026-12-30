"""Pydantic models for credit API request/response serialisation."""

from datetime import date
from typing import Optional

from pydantic import BaseModel

__all__ = (
    "CreditLimitResponse",
    "CreditRoomResponse",
    "CreditUtilizationResponse",
)


class CreditLimitResponse(BaseModel):
    """Response model for a single credit limit."""

    counterparty_symbol: str
    limit_type: str
    limit_amount: float
    limit_currency: str
    effective_date: Optional[date] = None
    expiry_date: Optional[date] = None
    status: str
    approved_by: Optional[str] = None
    last_review_date: Optional[date] = None

    model_config = {"from_attributes": True}


class CreditRoomResponse(BaseModel):
    """What an order takes from its counterparty's credit, and what that leaves.

    :param currency: What every amount is in: the limit's currency, or the product's if there is no limit.
    :param checked: ``False`` for an exchange's contract that is not checked against credit, only against the desk's
        position limits.  There are then no figures but the order's value.
    :param used: Already taken by our other orders and trades, and by what the credit system reports.
    :param left: What is left with the order counted; below zero when it does not fit.
    :param problem: Why the credit check would refuse the order; empty if it would not.
    """

    counterparty: str
    currency: str
    checked: bool
    limit: Optional[float]
    used: Optional[float]
    order_value: Optional[float]
    left: Optional[float]
    problem: str


class CreditUtilizationResponse(BaseModel):
    """Response model for a credit utilization snapshot."""

    counterparty_symbol: str
    utilized_amount: float
    utilization_currency: str
    limit_amount: float
    available_amount: float
    utilization_percentage: float
    as_of_timestamp: Optional[str] = None

    model_config = {"from_attributes": True}
