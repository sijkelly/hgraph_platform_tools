"""The demo's made-up client messages, and how the AI's reading of each one becomes a draft order.

Every company, person and message here is invented.  The dates move with today's date, so the demo does not
go stale.

In the default mode the reading of each message was written in advance (``Message.reading``) and no AI is
called.  In live mode the message goes to the API's order parser instead.  Everything after the reading is the
same in both modes, and is the real platform.
"""

import calendar
from dataclasses import dataclass
from datetime import date
from typing import Any, Mapping

from hgraph_api.services.nlp_order_parser import ORDER_FIELDS, review_parsed_order

__all__ = ("Message", "PREPARED_NOTE", "client_messages", "prepared_reading", "hand_over_reasons", "draft_order")

# Shown with every draft made from a prepared reading, so nobody takes it for a live one
PREPARED_NOTE = "[Demo: this reading was prepared in advance, not made by a live AI]"

# Where the demo desk books each product, because clients never say
_DESK_BOOKS = {
    "Henry Hub Natural Gas": ("GAS-TRADING", "GAS-BOOK-1"),
    "PJM Western Hub Power": ("POWER-TRADING", "POWER-BOOK-1"),
}


@dataclass(frozen=True, kw_only=True)
class Message:
    """One client message.

    :param reading: The order fields prepared in advance for this message.
    :param notes: The explanation prepared in advance, as the order parser would give in ``notes``.
    """

    key: str
    sender: str
    company: str
    text: str
    reading: Mapping[str, str]
    notes: str

    @property
    def source_text(self) -> str:
        """The message as pasted from a chat: who sent it, then what they said."""
        return f"[{self.sender}, {self.company}] {self.text}"


def _month_ahead(today: date, months: int) -> tuple[str, str]:
    """Return a coming month as a client writes it and as an order needs it: ``("Mar", "March 2027")``."""
    index = today.year * 12 + today.month - 1 + months
    year, month = index // 12, index % 12 + 1
    return calendar.month_abbr[month], f"{calendar.month_name[month]} {year}"


def client_messages(today: date) -> tuple[Message, ...]:
    """Return the story's messages, in the order they are meant to be sent."""
    year = today.year + 2  # a whole calendar year, comfortably ahead
    gas_short, gas_month = _month_ahead(today, 3)
    lots_short, lots_month = _month_ahead(today, 2)
    return (
        Message(
            key="power",
            sender="Priya",
            company="Tarnwick Utilities",
            text=(
                f"Hi, we'd like to lock in 50 MW of PJM West round the clock for Cal {year % 100:02d}. "
                "We can pay 47.50. Can you do it today?"
            ),
            reading={
                "instrument": "PJM Western Hub Power",
                "side": "Sell",
                "quantity": "50",
                "unit": "MW",
                "price": "47.50",
                "counterparty": "TARNWICK",
                "delivery_period": f"Cal {year}",
                "order_type": "Limit",
            },
            notes="The client wants to buy, so the desk sells. The price is read as USD per MWh.",
        ),
        Message(
            key="gas",
            sender="Marcus",
            company="Larkmoor Energy",
            text=f"morning! after 50k mmbtu of hub for {gas_short} pls, happy to pay 3.85",
            reading={
                "instrument": "Henry Hub Natural Gas",
                "side": "Sell",
                "quantity": "50000",
                "unit": "MMBtu",
                "price": "3.85",
                "counterparty": "LARKMOOR",
                "delivery_period": gas_month,
                "order_type": "Limit",
            },
            notes="The client wants to buy, so the desk sells. 'hub' is read as Henry Hub and '50k' as 50,000.",
        ),
        Message(
            key="unclear",
            sender="Jo",
            company="Pellbrook Gas",
            text=f"need 100 lots of nat gas for {lots_short}, what can you do?",
            reading={
                "instrument": "Henry Hub Natural Gas",
                "side": "Sell",
                "quantity": "100",
                "unit": "lots",
                "counterparty": "PELLBROOK",
                "delivery_period": lots_month,
                "order_type": "Market",
            },
            notes="The client gave no price and is asking for a quote. Which gas hub they mean is a guess.",
        ),
    )


def prepared_reading(message: Message) -> dict[str, Any]:
    """Return the reading prepared for a message, in the shape the order parser gives.

    The warnings are not prepared: they come from the parser's own check of the fields.
    """
    parsed: dict[str, Any] = {name: {"value": value} for name, value in message.reading.items()}
    parsed["notes"] = message.notes
    parsed["warnings"] = review_parsed_order(parsed)
    return parsed


def _values(parsed: Mapping[str, Any]) -> dict[str, str]:
    return {name: str(parsed[name]["value"]) for name in ORDER_FIELDS if parsed.get(name)}


def hand_over_reasons(parsed: Mapping[str, Any]) -> list[str]:
    """Return why this reading should go to a person instead of becoming a draft; empty if it can be drafted."""
    reasons = list(parsed.get("warnings") or [])
    if not _values(parsed).get("price"):
        reasons.append("The client gave no price, so there is no order to draft yet")
    return reasons


def draft_order(message: Message, parsed: Mapping[str, Any], *, live: bool) -> dict[str, str]:
    """Return the proposal to send to the API for a reading that can be drafted."""
    order = _values(parsed)
    explanation = [] if live else [PREPARED_NOTE]
    if parsed.get("notes"):
        explanation.append(str(parsed["notes"]))
    if not order.get("book") and order["instrument"] in _DESK_BOOKS:
        order["portfolio"], order["book"] = _DESK_BOOKS[order["instrument"]]
        explanation.append(f"The client did not name a book, so this uses the desk's usual one, {order['book']}.")
    return {**order, "source_text": message.source_text, "rationale": "\n".join(explanation)}
