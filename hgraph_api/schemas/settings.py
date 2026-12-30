"""Pydantic models for the settings endpoints."""

from typing import Literal

from pydantic import BaseModel

__all__ = ("PersonResponse", "RateResponse", "RulesResponse", "SettingsResponse")


class RateResponse(BaseModel):
    """A reference price or exchange rate in use.

    :param value: ``None`` for a product with no reference price: market orders for it are refused.
    :param unit: What a price is in, such as ``USD per MMBtu``; empty for an exchange rate.
    :param source: ``set`` while running, by ``set_by`` at ``updated_at``; from the deployment's ``settings``;
        or ``none``.
    """

    name: str
    value: float | None
    unit: str = ""
    source: Literal["set", "settings", "none"]
    set_by: str = ""
    updated_at: str = ""


class RulesResponse(BaseModel):
    """What the platform does by itself.

    :param override_approvals: Who must all approve an order that has no credit limit; empty if it is refused.
    :param limit_extensions: Whether an order too big for its limit is held while credit is asked for more.
    :param market_order_buffer: Added to the reference price of a market order, as a fraction.
    :param self_fill_allowed: Whether one person may enter and fill the same order.
    :param entitlements_enforced: Whether people are held to their roles.
    :param ai_reading: Whether an AI model is set up to read orders the fixed rules cannot.
    """

    override_approvals: list[str]
    limit_extensions: bool
    market_order_buffer: float
    self_fill_allowed: bool
    entitlements_enforced: bool
    ai_reading: bool


class SettingsResponse(BaseModel):
    reference_prices: list[RateResponse]
    fx_rates: list[RateResponse]
    rules: RulesResponse


class PersonResponse(BaseModel):
    user_id: str
    role: str
    allowed_actions: list[str]
