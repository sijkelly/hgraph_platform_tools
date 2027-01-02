"""
From fills to trades.

Every accepted fill is an execution, and every execution is a trade that the
ETRM needs.  This module holds the pure steps of that hand-off:

* :class:`TradeTicket` — what was executed, in the order's own terms.  A ticket
  can always be produced from a fill.  Correcting or cancelling the fill gives a
  further ticket for the same trade, with the next version number.
* :func:`ticket_to_trade_data` — the ticket in the input format of the booking
  pipeline (:mod:`hgraph_trade.hgraph_trade_booker`).  This needs reference data
  (which product the instrument name refers to, what dates the delivery period
  covers), so it can fail; the caller records the failure rather than guessing.

Writing the trade out is I/O and lives in :mod:`hgraph_oms.booking`.
"""

import re
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Iterable

from hgraph_oms.event_log import LoggedEvent
from hgraph_oms.model import CancelFill, CorrectFill, FillOrder, OrderMessage, OrderResponse, OrderSnapshot, StripMonth
from hgraph_oms.power_hours import OFF_PEAK, PEAK
from hgraph_oms.products import (
    DEFAULT_PRODUCTS,
    PHYSICAL_ASSETS,
    ProductSpec,
    check_contract,
    check_option,
    find_product,
    parse_delivery_period,
    priced_quantity,
    quantity_terms,
)
from hgraph_oms.state_machine import apply_message
from hgraph_oms.strips import filled_months, month_amounts

__all__ = (
    "NEW",
    "AMEND",
    "CANCEL",
    "TradeTicket",
    "ProductSpec",
    "DEFAULT_PRODUCTS",
    "ticket_for_message",
    "tickets_from_responses",
    "tickets_from_events",
    "parse_delivery_period",
    "find_product",
    "ticket_to_trade_data",
)

# What a ticket asks the ETRM to do; the trade types of the booking pipeline
NEW = "newTrade"
AMEND = "amendTrade"
CANCEL = "cancelTrade"

# Trade IDs become file names and downstream keys, so keep them to a safe alphabet
_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


@dataclass(frozen=True, kw_only=True)
class TradeTicket:
    """One execution against an order, or a later change to it.

    :param trade_id: ``<order_id>-<fill_id>``; unique because fill IDs are unique per order.
    :param trader: The user who created the order.
    :param executed_at: When the order book processed the fill (UTC); the same on every version.
    :param version: 1 for the fill, then one more for each correction, and for a cancellation.
    :param trade_type: :data:`NEW`, :data:`AMEND` or :data:`CANCEL`.  Every ticket has the trade's full
        terms: a cancellation has the last ones.
    :param months: What was traded in each month of a strip that varies by month, each with its price.
    :param option_type: ``Call`` or ``Put`` for an option, with its ``strike``; ``price`` is then the premium.
    :param changed_by: Who corrected or cancelled the trade; empty on version 1, as is ``change_reason``.
    """

    trade_id: str
    order_id: str
    fill_id: str
    instrument: str
    side: str
    quantity: float
    price: float
    unit: str = ""
    counterparty: str = ""
    delivery_period: str = ""
    portfolio: str = ""
    book: str = ""
    trader: str = ""
    executed_at: datetime | None = None
    version: int = 1
    trade_type: str = NEW
    changed_by: str = ""
    change_reason: str = ""
    months: tuple[StripMonth, ...] = ()
    option_type: str = ""
    strike: float | None = None


# ---------------------------------------------------------------------------
# Fills -> tickets
# ---------------------------------------------------------------------------


def ticket_for_message(order: OrderSnapshot, message: OrderMessage) -> TradeTicket | None:
    """Return the trade ticket an accepted message gives rise to, or ``None`` if it does not touch a trade.

    :param order: The order straight after the message was applied.
    """
    if not isinstance(message, (FillOrder, CorrectFill, CancelFill)):
        return None
    fill = next(f for f in order.fills if f.fill_id == message.fill_id)
    details = order.details
    ticket = TradeTicket(
        trade_id=f"{order.order_id}-{fill.fill_id}",
        order_id=order.order_id,
        fill_id=fill.fill_id,
        instrument=details.instrument,
        side=details.side,
        quantity=fill.quantity,
        price=fill.price,
        unit=details.unit,
        counterparty=details.counterparty,
        delivery_period=details.delivery_period,
        portfolio=fill.portfolio,
        book=fill.book,
        trader=order.created_by,
        executed_at=fill.at,
        months=filled_months(details, fill.quantity, fill.price),
        option_type=details.option_type,
        strike=details.strike,
    )
    if isinstance(message, FillOrder):
        return ticket
    return replace(
        ticket,
        version=fill.version,
        trade_type=CANCEL if isinstance(message, CancelFill) else AMEND,
        changed_by=message.user_id,
        change_reason=message.reason.strip(),
    )


def tickets_from_responses(responses: Iterable[OrderResponse]) -> tuple[TradeTicket, ...]:
    """Return one ticket per accepted fill, correction or cancellation among the order book's responses."""
    tickets = (ticket_for_message(r.snapshot, r.message) for r in responses if r.accepted and r.snapshot is not None)
    return tuple(ticket for ticket in tickets if ticket is not None)


def tickets_from_events(events: Iterable[LoggedEvent | tuple]) -> tuple[TradeTicket, ...]:
    """Return the ticket of every accepted fill, correction and cancellation in the event log, in order.

    Gives the same tickets the live graph produced, so trades that were logged but not
    booked before a crash can be found and booked on restart.
    """
    orders: dict[str, OrderSnapshot] = {}
    tickets: list[TradeTicket] = []
    for event in events:
        message, accepted, _reason, at = LoggedEvent(*event)
        if not accepted:
            continue
        updated, failure = apply_message(orders.get(message.order_id), message, at=at)
        if failure or updated is None:
            continue
        orders[updated.order_id] = updated
        ticket = ticket_for_message(updated, message)
        if ticket is not None:
            tickets.append(ticket)
    return tuple(tickets)


# ---------------------------------------------------------------------------
# Tickets -> trade data
# ---------------------------------------------------------------------------


def ticket_to_trade_data(
    ticket: TradeTicket,
    *,
    internal_party: str,
    products: Iterable[ProductSpec] = DEFAULT_PRODUCTS,
) -> dict[str, Any]:
    """Convert a ticket into the booking pipeline's trade input.

    Orders are booked as fixed-for-floating swaps on the product's price index over the
    delivery period: the buyer pays the fill price and receives the index.  The buyer of a basis swap pays
    another index plus the fill price instead.  A product that is an exchange
    future is booked as one, in lots of its contract month, and an option as one, with the fill price as premium.
    A physical product is booked as a delivery, for the fill price or for the index plus the fill price.

    :param internal_party: Our own legal entity on the trade.
    :raises ValueError: If the ticket cannot be booked as it stands — unknown instrument,
        unit that does not fit it, delivery period not understood, no counterparty, or an unsafe trade ID.
    """
    if not _SAFE_ID.match(ticket.trade_id):
        raise ValueError(f"Trade ID '{ticket.trade_id}' may only contain letters, digits, '.', '_' and '-'")
    if not ticket.counterparty:
        raise ValueError("A counterparty is required to book a trade")
    if ticket.side not in ("Buy", "Sell"):
        raise ValueError(f"Side '{ticket.side}' is not bookable")

    product = find_product(ticket.instrument, products)
    start, end = parse_delivery_period(ticket.delivery_period)
    trade_date = ticket.executed_at.date().isoformat() if ticket.executed_at else ""

    common = {
        "tradeType": ticket.trade_type,
        "instrument": product.pricing_instrument,
        "trade_id": ticket.trade_id,
        "trade_version": ticket.version,
        "change_reason": ticket.change_reason,
        "order_id": ticket.order_id,
        "fill_id": ticket.fill_id,
        "trade_date": trade_date,
        "executed_at": ticket.executed_at.isoformat() if ticket.executed_at else "",
        "exchange": product.exchange,
        "counterparty": {"internal": internal_party, "external": ticket.counterparty},
        "portfolio": {"internal": ticket.portfolio, "external": ""},
        # People give a portfolio only; for them a book is the same thing
        "book": {"internal": ticket.book or ticket.portfolio, "external": ""},
        "traders": {"internal": ticket.trader, "external": ""},
        "buy_sell": ticket.side.lower(),
        "commodity": product.commodity_reference,
        "asset": product.asset,
        "price": ticket.price,
        "currency": product.currency,
    }
    total = priced_quantity(ticket.quantity, ticket.unit, ticket.delivery_period, product)
    check_option(ticket.option_type, product)
    if product.is_listed:
        check_contract(ticket.quantity, ticket.unit, ticket.delivery_period, product)
        common |= {
            "contract_code": product.contract_code,
            "contract_month": f"{start:%Y-%m}",
            "price_unit": product.price_unit,
            "paymentCurrency": product.currency,
            "lots": int(ticket.quantity),
            "qty": total,
            "unit": product.price_unit,
        }
    if product.is_future:
        return common | {"contract_price": ticket.price}

    if product.is_option:
        common |= {
            "optionType": ticket.option_type,
            "exerciseStyle": product.exercise_style,
            "strikePrice": ticket.strike,
            "premiumPerUnit": ticket.price,
        }
    if product.is_listed:
        return common | {"totalPremium": total * ticket.price}

    buying = ticket.side == "Buy"
    fixed_payer, fixed_receiver = (
        (internal_party, ticket.counterparty) if buying else (ticket.counterparty, internal_party)
    )
    terms = quantity_terms(ticket.unit, product)
    amounts = month_amounts(ticket.months, ticket.unit, product)
    if amounts:
        total = sum(amounts.values())
    leg_quantity: dict[str, Any] = {
        "quantityUnit": terms.unit,
        "quantityFrequency": terms.frequency,
        "quantity": ticket.quantity * terms.size,
        "totalNotionalQuantity": total,
        "totalNotionalQuantityUnit": product.price_unit,
    }

    # Only peak and off-peak power says which hours it is for
    hours = (
        {
            "settlementPeriods.loadType": {PEAK: "Peak", OFF_PEAK: "OffPeak"}[product.load],
            "settlementPeriods.peakHours": product.peak_hours,
            "settlementPeriods.peakHolidays": product.peak_holidays,
            "settlementPeriods.timeZone": product.timezone,
        }
        if product.load
        else {}
    )
    if ticket.months:
        common["deliveryMonths"] = [
            {
                "month": month.month,
                "quantity": month.quantity * terms.size,
                "totalQuantity": amounts[month.month],
                "price": month.price,
            }
            for month in ticket.months
        ]
    common |= {**hours, **({"pricing": product.pricing} if product.pricing else {})}
    if product.is_option:
        premiums = [amounts[month.month] * (month.price or 0.0) for month in ticket.months]
        return common | {
            "effectiveDate": start.isoformat(),
            "terminationDate": end.isoformat(),
            "price_unit": product.price_unit,
            "paymentCurrency": product.currency,
            "deliveryQuantity": {key: leg_quantity[key] for key in ("quantity", "quantityUnit", "quantityFrequency")},
            "qty": total,
            "unit": product.price_unit,
            "totalPremium": sum(premiums) if premiums else total * ticket.price,
        }
    if product.is_physical:
        # The buyer pays for what the seller delivers
        leg = "floatingLeg" if product.is_index_priced else "fixedLeg"
        priced = (
            {
                "hasFloatingLeg": True,
                "floatingLeg.instrumentId": product.commodity_reference,
                "floatingLeg.specifiedPrice": "Settlement",
                "floatingLeg.spreadCurrency": product.currency,
                "floatingLeg.spreadAmount": ticket.price,
            }
            if product.is_index_priced
            else {
                "hasFixedLeg": True,
                "fixedLeg.price": ticket.price,
                "fixedLeg.priceCurrency": product.currency,
                "fixedLeg.priceUnit": product.price_unit,
            }
        )
        return common | {
            "commodityReference": product.commodity_reference,
            "sub_instrument_type": PHYSICAL_ASSETS[product.asset],
            "delivery_point": product.delivery_point,
            "delivery_location": product.delivery_point,
            "deliveryTerms": product.delivery_terms,
            "loadType": hours.get("settlementPeriods.loadType", ""),
            "effectiveDate.unadjustedDate": start.isoformat(),
            "terminationDate.unadjustedDate": end.isoformat(),
            "settlementCurrency": product.currency,
            "payerPartyReference": fixed_receiver,
            "receiverPartyReference": fixed_payer,
            **{key: leg_quantity[key] for key in ("quantity", "quantityUnit", "quantityFrequency")},
            "totalQuantity": total,
            "totalQuantityUnit": product.price_unit,
            f"{leg}.payerPartyReference": fixed_payer,
            f"{leg}.receiverPartyReference": fixed_receiver,
            f"{leg}.quantityReference": "deliveryQuantity",
            **priced,
        }
    if product.is_basis_swap:
        # The buyer receives the product's own index, and pays the other one plus the differential
        received = {
            "payerPartyReference": fixed_receiver,
            "receiverPartyReference": fixed_payer,
            "instrumentId": product.commodity_reference,
        }
        paid = {
            "payerPartyReference": fixed_payer,
            "receiverPartyReference": fixed_receiver,
            "instrumentId": product.basis_reference,
            "spreadCurrency": product.currency,
            "spreadAmount": ticket.price,
        }
        return common | {
            "effectiveDate.unadjustedDate": start.isoformat(),
            "terminationDate.unadjustedDate": end.isoformat(),
            "settlementCurrency": product.currency,
            **{
                f"{name}.{key}": value
                for name, leg_terms in (("floatLeg1", received), ("floatLeg2", paid))
                for key, value in {**leg_terms, "specifiedPrice": "Settlement", **leg_quantity}.items()
            },
        }
    return common | {
        "effective_date": start.isoformat(),
        "termination_date": end.isoformat(),
        "qty": ticket.quantity,
        "unit": ticket.unit,
        "fixed_leg_price": ticket.price,
        "float_leg_reference": product.commodity_reference,
        # The keys the swap builder reads for the economics
        "effectiveDate.unadjustedDate": start.isoformat(),
        "terminationDate.unadjustedDate": end.isoformat(),
        "settlementCurrency": product.currency,
        "fixedLeg.payerPartyReference": fixed_payer,
        "fixedLeg.receiverPartyReference": fixed_receiver,
        "fixedLeg.price": ticket.price,
        "fixedLeg.priceCurrency": product.currency,
        "fixedLeg.priceUnit": product.price_unit,
        **{f"fixedLeg.{key}": value for key, value in leg_quantity.items()},
        "floatingLeg.payerPartyReference": fixed_receiver,
        "floatingLeg.receiverPartyReference": fixed_payer,
        "floatingLeg.instrumentId": product.commodity_reference,
        "floatingLeg.specifiedPrice": "Settlement",
        **{f"floatingLeg.{key}": value for key, value in leg_quantity.items()},
    }
