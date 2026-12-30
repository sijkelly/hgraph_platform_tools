"""
Order model for the OMS core.

Everything here is an immutable value: the messages that ask for an order to
change, the snapshot describing an order after a change, and the response that
says whether a message was applied.  The same values flow through the pure
state machine, the hgraph order book graph and the event log.
"""

from dataclasses import dataclass
from datetime import date, datetime
from enum import Enum

__all__ = (
    "OPEN_STATUSES",
    "OrderStatus",
    "StripMonth",
    "OrderDetails",
    "OmsInput",
    "OrderMessage",
    "NewOrder",
    "AcceptOrder",
    "AmendOrder",
    "CancelOrder",
    "RejectOrder",
    "FillOrder",
    "CorrectFill",
    "CancelFill",
    "ApproveCredit",
    "DeclineCredit",
    "RequestCreditExtension",
    "DecideCreditExtension",
    "ExtensionTerms",
    "CreditExtension",
    "ExtensionStatus",
    "CreditApproval",
    "CreditPosition",
    "CreditRemoved",
    "HeldElsewhere",
    "FirmPosition",
    "ContractLimits",
    "FirmLimits",
    "MarketRates",
    "PermissionUpdate",
    "FillTerms",
    "OrderFill",
    "OrderSnapshot",
    "OrderResponse",
)


class OrderStatus(Enum):
    """Lifecycle states of an order. Values match the strings used by the REST API and UI."""

    PENDING = "Pending"
    WORKING = "Working"
    PARTIALLY_FILLED = "Partially Filled"
    FILLED = "Filled"
    REJECTED = "Rejected"
    CANCELLED = "Cancelled"


OPEN_STATUSES = frozenset({OrderStatus.PENDING, OrderStatus.WORKING, OrderStatus.PARTIALLY_FILLED})


@dataclass(frozen=True, kw_only=True)
class StripMonth:
    """One month of a strip.

    :param month: The delivery month, as ``2027-01``.
    :param quantity: In the order's unit: ``MW`` or ``bbl/day`` is the rate in this month, ``bbl`` its total.
    :param price: The month's own price, or ``None`` if the order has one price for all of them.
    """

    month: str
    quantity: float
    price: float | None = None


@dataclass(frozen=True, kw_only=True)
class OrderDetails:
    """The economic terms of an order.

    :param price: Limit price per unit, or ``None`` for a market order.
    :param months: The volume, and perhaps the price, of each month of a strip that is not the same throughout.
        ``quantity`` and ``price`` are then what it comes to if it were: see :mod:`hgraph_oms.strips`.
    :param option_type: ``Call`` or ``Put`` for an option, whose ``price`` is its premium.  Empty for anything else.
    :param strike: An option's strike, in the product's currency and price unit.
    """

    instrument: str
    side: str
    quantity: float
    unit: str = ""
    price: float | None = None
    counterparty: str = ""
    delivery_period: str = ""
    portfolio: str = ""
    book: str = ""
    months: tuple[StripMonth, ...] = ()
    option_type: str = ""
    strike: float | None = None

    @property
    def has_month_prices(self) -> bool:
        """Whether the months have prices of their own, which are then the only ones it can trade at."""
        return any(month.price is not None for month in self.months)

    @property
    def order_type(self) -> str:
        return "Market" if self.price is None else "Limit"


@dataclass(frozen=True)
class OmsInput:
    """Marker base for everything that can be pushed into the order book graph."""


@dataclass(frozen=True, kw_only=True)
class OrderMessage(OmsInput):
    """A request or event addressed to one order.

    :param order_id: The order the message applies to.
    :param user_id: Who sent it; recorded on the order for audit.
    :param request_id: Caller-supplied correlation ID, echoed back on the response.
    """

    order_id: str
    user_id: str = ""
    request_id: str = ""


@dataclass(frozen=True, kw_only=True)
class NewOrder(OrderMessage):
    """Create an order. It is pre-trade checked and, if it passes, starts as ``Pending``.

    :param credit_hold: Set by the order book, whatever the sender puts here: why the order is held
        until a credit override is approved, or empty if it is not.
    """

    details: OrderDetails
    credit_hold: str | None = None


@dataclass(frozen=True, kw_only=True)
class AcceptOrder(OrderMessage):
    """The desk takes a ``Pending`` order on; it becomes ``Working``.

    :param credit_override: Set by the order book, whatever the sender puts here: ``True`` if the order
        has no credit limit behind it and goes ahead on its approvals.
    """

    credit_override: bool = False


@dataclass(frozen=True, kw_only=True)
class AmendOrder(OrderMessage):
    """Change the quantity and/or limit price of an open order. ``None`` leaves a field unchanged.

    :param credit_hold: As for :class:`NewOrder`; ``None`` leaves the order's hold as it is.
    """

    quantity: float | None = None
    price: float | None = None
    credit_hold: str | None = None


@dataclass(frozen=True, kw_only=True)
class CancelOrder(OrderMessage):
    """Cancel an open order. Any quantity already filled stays filled."""

    reason: str = ""


@dataclass(frozen=True, kw_only=True)
class RejectOrder(OrderMessage):
    """The desk declines a ``Pending`` order."""

    reason: str = ""


@dataclass(frozen=True, kw_only=True)
class FillOrder(OrderMessage):
    """An execution against a ``Working`` or ``Partially Filled`` order.

    :param fill_id: Unique per order; a repeated ``fill_id`` is rejected so replays cannot double-count.
    """

    fill_id: str
    quantity: float
    price: float


@dataclass(frozen=True, kw_only=True)
class CorrectFill(OrderMessage):
    """Put right a fill that was recorded wrongly, and with it the trade. ``None`` leaves a field unchanged.

    Who the trade is with, what it is in and when it delivers come from the order: if those are wrong,
    the trade has to be cancelled and entered again.
    """

    fill_id: str
    reason: str
    quantity: float | None = None
    price: float | None = None
    portfolio: str | None = None
    book: str | None = None


@dataclass(frozen=True, kw_only=True)
class CancelFill(OrderMessage):
    """Take a fill, and with it the trade, off an order. Its quantity goes back to the order."""

    fill_id: str
    reason: str


@dataclass(frozen=True, kw_only=True)
class ApproveCredit(OrderMessage):
    """One of the approvals an order needs to go ahead without a credit limit.

    :param approval: Which approval this is, for example ``compliance``.
    :param credit_hold: As for :class:`NewOrder`; ``None`` leaves the order's hold as it is.
    """

    approval: str
    reason: str
    credit_hold: str | None = None


@dataclass(frozen=True, kw_only=True)
class DeclineCredit(OrderMessage):
    """An approver refuses the credit override; the order becomes ``Rejected``."""

    reason: str


class ExtensionStatus(Enum):
    """Where a request for a limit extension stands."""

    REQUESTED = "Requested"
    APPROVED = "Approved"
    DECLINED = "Declined"


@dataclass(frozen=True, kw_only=True)
class ExtensionTerms:
    """What a limit extension asks for.

    :param requested_limit: The limit the counterparty needs for the order to fit.
    :param current_limit: The limit it has now, or ``None`` if it has none.
    :param order_value: What the order itself takes from the limit.
    """

    requested_limit: float
    current_limit: float | None
    currency: str
    order_value: float


@dataclass(frozen=True, kw_only=True)
class RequestCreditExtension(OrderMessage):
    """The desk asks credit to raise the counterparty's limit so that a ``Pending`` order fits.

    :param terms: Set by the order book, whatever the sender puts here.
    :param credit_hold: As for :class:`NewOrder`.
    """

    reason: str
    terms: ExtensionTerms | None = None
    credit_hold: str | None = None


@dataclass(frozen=True, kw_only=True)
class DecideCreditExtension(OrderMessage):
    """Credit approves or declines a requested extension. Declining makes the order ``Rejected``.

    Approving does not release the order: that takes the raised limit arriving from the credit system.
    """

    approved: bool
    reason: str


@dataclass(frozen=True, kw_only=True)
class CreditPosition(OmsInput):
    """A known counterparty's credit limit and the amount already utilised by booked trades.

    :param limit_amount: The limit, or ``None`` if the counterparty has none.
    :param status: The limit's status in the credit system; only an ``Active`` limit can be used.
    :param effective_date: First day the limit can be used, if it has one.
    :param expiry_date: Last day the limit can be used, if it has one.
    :param utilized_as_of: The utilisation includes our trades executed up to this time.  ``None``
        means it is not known to include any.
    """

    counterparty: str
    limit_amount: float | None
    currency: str = "USD"
    status: str = "Active"
    effective_date: date | None = None
    expiry_date: date | None = None
    utilized_amount: float = 0.0
    utilized_currency: str = "USD"
    utilized_as_of: datetime | None = None


@dataclass(frozen=True, kw_only=True)
class CreditRemoved(OmsInput):
    """The counterparty is not known: orders for it are refused."""

    counterparty: str


@dataclass(frozen=True, kw_only=True)
class MarketRates(OmsInput):
    """Prices and exchange rates set while the system runs, used ahead of those in the settings.

    :param reference_prices: ``(instrument, price)`` pairs; see :class:`~hgraph_oms.exposure.CreditRules`.
    :param fx_rates: ``("EUR/USD", 1.10)`` pairs, likewise.
    """

    reference_prices: tuple[tuple[str, float], ...] = ()
    fx_rates: tuple[tuple[str, float], ...] = ()


@dataclass(frozen=True, kw_only=True)
class HeldElsewhere:
    """What the firm holds of one exchange contract, not counting the trades made on this platform.

    :param instrument: The product's name in the product list.
    :param month: The contract month, as ``2027-02``.
    :param lots: Above zero if bought, below if sold.
    """

    instrument: str
    month: str
    lots: float
    option_type: str = ""
    strike: float | None = None


@dataclass(frozen=True, kw_only=True)
class FirmPosition(OmsInput):
    """What the firm holds in exchange contracts beyond this platform's own trades.

    :param as_of: The time of the ETRM's report it was worked out from.
    """

    as_of: datetime
    elsewhere: tuple[HeldElsewhere, ...] = ()


@dataclass(frozen=True, kw_only=True)
class ContractLimits:
    """The firm's limits on one exchange contract.

    :param instrument: The product's name in the product list.
    :param position_limits: As in :class:`~hgraph_oms.products.ProductSpec`, like ``spot_month_from``.
    """

    instrument: str
    position_limits: tuple[tuple[str, float], ...]
    spot_month_from: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True, kw_only=True)
class FirmLimits(OmsInput):
    """Every limit the firm has on its position in exchange contracts, in place of those in the product list."""

    as_of: datetime
    contracts: tuple[ContractLimits, ...] = ()


@dataclass(frozen=True, kw_only=True)
class PermissionUpdate(OmsInput):
    """The entitlement actions a user holds from now on."""

    user_id: str
    actions: frozenset[str]


@dataclass(frozen=True, kw_only=True)
class FillTerms:
    """What a fill was recorded as from ``at`` (UTC) until it was next corrected or cancelled."""

    quantity: float
    price: float
    at: datetime | None = None


@dataclass(frozen=True, kw_only=True)
class OrderFill:
    """One execution applied to an order, as it stands after any corrections.

    :param at: When the order book first processed it (UTC); a correction does not change this.
    :param portfolio: The portfolio the trade is in: the order's, unless corrected.
    :param book: The same, for the book.
    :param version: Starts at 1 and increases by one with every correction, and when it is cancelled.
    :param cancelled: It no longer counts towards the order. Its quantity and price are the last it had.
    :param changed_at: When it was last corrected or cancelled (UTC).
    :param earlier: What it was recorded as before each change, oldest first.
    """

    quantity: float
    price: float
    at: datetime | None = None
    fill_id: str = ""
    portfolio: str = ""
    book: str = ""
    version: int = 1
    cancelled: bool = False
    changed_at: datetime | None = None
    earlier: tuple[FillTerms, ...] = ()


@dataclass(frozen=True, kw_only=True)
class CreditApproval:
    """An approval given for an order's credit override."""

    approval: str
    user_id: str
    reason: str
    at: datetime | None = None


@dataclass(frozen=True, kw_only=True)
class CreditExtension:
    """A request for a limit extension and what credit decided."""

    terms: ExtensionTerms
    status: ExtensionStatus
    requested_by: str
    reason: str
    requested_at: datetime | None = None
    decided_by: str = ""
    decision_reason: str = ""
    decided_at: datetime | None = None


@dataclass(frozen=True, kw_only=True)
class OrderSnapshot:
    """The full state of an order after its latest change.

    :param version: Starts at 0 and increases by one with every applied message.
    :param reason: Why the order was rejected or cancelled; empty otherwise.
    :param filled_quantity: What has been filled, without cancelled fills.
    :param fill_ids: Every fill ID used, including those of cancelled fills, which cannot be used again.
    :param credit_hold: Why the order cannot be accepted until a credit override is approved or the limit is
        raised; empty if it can.
    :param credit_hold_by: Who entered or enlarged the order that is on hold.
    :param credit_approvals: The override approvals given so far.
    :param credit_override: The order was accepted on those approvals, with no credit limit behind it.
    :param entered_by: Everyone who set its terms: who entered it, then anyone who amended it.
    :param credit_extension: The latest request to raise the limit for this order, if any.
    :param created_at: When the order was first processed (UTC), if the caller supplied a time.
    :param updated_at: When the latest applied message was processed (UTC).
    """

    order_id: str
    details: OrderDetails
    status: OrderStatus
    version: int = 0
    filled_quantity: float = 0.0
    filled_notional: float = 0.0
    fill_ids: tuple[str, ...] = ()
    fills: tuple[OrderFill, ...] = ()
    reason: str = ""
    created_by: str = ""
    updated_by: str = ""
    credit_hold: str = ""
    credit_hold_by: str = ""
    credit_approvals: tuple[CreditApproval, ...] = ()
    credit_override: bool = False
    entered_by: tuple[str, ...] = ()
    credit_extension: CreditExtension | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @property
    def is_open(self) -> bool:
        return self.status in OPEN_STATUSES

    @property
    def is_held(self) -> bool:
        """Whether it waits for credit. A held order takes no credit: it is checked again on acceptance."""
        return self.status is OrderStatus.PENDING and bool(self.credit_hold)

    @property
    def remaining_quantity(self) -> float:
        return max(self.details.quantity - self.filled_quantity, 0.0)

    @property
    def average_price(self) -> float | None:
        return self.filled_notional / self.filled_quantity if self.filled_quantity else None


@dataclass(frozen=True, kw_only=True)
class OrderResponse:
    """The outcome of one message.

    :param accepted: ``False`` means the message was refused; ``reason`` says why.
    :param snapshot: The order after the message, or ``None`` if the order does not exist.
        A refused :class:`NewOrder` still produces a ``Rejected`` snapshot so it is on record.
    :param processed_at: When the order book processed the message (UTC).
    """

    message: OrderMessage
    accepted: bool
    reason: str = ""
    snapshot: OrderSnapshot | None = None
    processed_at: datetime | None = None
