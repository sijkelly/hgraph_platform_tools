"""Pydantic models for the settings endpoints."""

from typing import Literal

from pydantic import BaseModel, Field

__all__ = (
    "MonthPriceRequest",
    "MonthPriceResponse",
    "PersonResponse",
    "RateRequest",
    "RateResponse",
    "RoleRequest",
    "RulesResponse",
    "SettingChangeResponse",
    "SettingsResponse",
)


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


class MonthPriceResponse(BaseModel):
    """The price of a product for one delivery month, used to value the desk's trades and nothing else.

    :param month: Such as ``2027-01``.
    """

    name: str
    month: str
    value: float
    unit: str
    set_by: str
    updated_at: str


class RulesResponse(BaseModel):
    """What the platform does by itself.

    :param override_approvals: Who must all approve an order that has no credit limit; empty if it is refused.
    :param limit_extensions: Whether an order too big for its limit is held while credit is asked for more.
    :param market_order_buffer: Added to the reference price of a market order, as a fraction.
    :param self_fill_allowed: Whether one person may enter and fill the same order.
    :param trade_correct_allowed: Whether a trade the ETRM has can be corrected here, not only in the ETRM.
    :param trade_cancel_allowed: Likewise for cancelling one.
    :param trade_resend_allowed: Whether a trade the ETRM refused can be sent to it again from here.
    :param entitlements_enforced: Whether people are held to their roles.
    :param ai_reading: Whether an AI model is set up to read orders the fixed rules cannot.
    """

    override_approvals: list[str]
    limit_extensions: bool
    market_order_buffer: float
    self_fill_allowed: bool
    trade_correct_allowed: bool
    trade_cancel_allowed: bool
    trade_resend_allowed: bool
    entitlements_enforced: bool
    ai_reading: bool


class SettingsResponse(BaseModel):
    reference_prices: list[RateResponse]
    month_prices: list[MonthPriceResponse]
    fx_rates: list[RateResponse]
    rules: RulesResponse


class PersonResponse(BaseModel):
    user_id: str
    role: str
    allowed_actions: list[str]


class RateRequest(BaseModel):
    """:param name: A product, or a currency pair such as ``EUR/USD``."""

    name: str = Field(min_length=1, max_length=200)
    value: float


class MonthPriceRequest(BaseModel):
    """:param month: A delivery month, such as ``2027-01`` or ``January 2027``.
    :param value: ``None`` to take the month's price away, so that the product's reference price is used."""

    name: str = Field(min_length=1, max_length=200)
    month: str = Field(min_length=1, max_length=50)
    value: float | None


class RoleRequest(BaseModel):
    """:param role: Empty to take the person's role away, so that they can do nothing."""

    user_id: str = Field(min_length=1, max_length=200)
    role: str


class SettingChangeResponse(BaseModel):
    """:param setting: ``reference price``, ``exchange rate`` or ``role``.
    :param old_value: Empty if there was none. ``new_value`` is empty if it was taken away."""

    setting: str
    name: str
    old_value: str
    new_value: str
    changed_by: str
    changed_at: str
