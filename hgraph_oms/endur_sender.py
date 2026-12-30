"""
Sends booked trades to the customer's Endur side, over HTTP or as messages on Kafka.

Over HTTP the reply says which Endur deal was booked, or why it was refused, and that is recorded with the
trade.  Over Kafka the answer comes back on a topic of its own: see :mod:`hgraph_oms.trade_replies`.

A trade can be sent twice, for example when the reply to the first request is lost, so the Endur side must
recognise a ``reference`` and ``version`` it already has and give the same answer again.
"""

from typing import Any
from urllib.parse import urlsplit

import httpx

from hgraph_oms.delivery import TradeSender, UnsendableMessageError
from hgraph_oms.endur import endur_request, load_endur_mapping
from hgraph_oms.trade_replies import DealBooked

__all__ = ("endur_messages", "endur_http_sender")

_TIMEOUT_SECONDS = 30.0

# The Endur side looked at this deal and will not book it. Anything else wrong would stop any deal
_REFUSED = (400, 409, 422)


def endur_messages(mapping_file: str, send: TradeSender) -> TradeSender:
    """Wrap a :data:`~hgraph_oms.delivery.TradeSender` so that it sends deal requests instead of trade messages.

    The mapping is read for every trade, so that a missing name can be added without a restart.
    """

    def send_request(topic: str, trade_id: str, message: dict[str, Any]) -> str | DealBooked | None:
        mapping = load_endur_mapping(mapping_file)
        try:
            request = endur_request(message, mapping)
        except ValueError as exc:
            raise UnsendableMessageError(str(exc)) from exc
        return send(topic, trade_id, request)

    return send_request


def endur_http_sender(url: str, token: str = "", *, transport: httpx.BaseTransport | None = None) -> TradeSender:
    """Return a sender that posts each request to ``url`` and returns the deal number in the reply.

    :param token: Sent as a bearer token if given.
    :raises ValueError: If ``url`` is not an http or https address.
    """
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError(f"'{url}' is not an http or https address")
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def send(_topic: str, _trade_id: str, request: dict[str, Any]) -> DealBooked:
        try:
            with httpx.Client(timeout=_TIMEOUT_SECONDS, transport=transport) as client:
                response = client.post(url, json=request, headers=headers)
        except httpx.HTTPError as exc:
            raise ConnectionError(f"Endur at {parts.hostname}: {type(exc).__name__}: {exc}") from exc
        if response.status_code in _REFUSED:
            raise UnsendableMessageError(f"Endur refused it: {_reason(response)}")
        if not response.is_success:
            raise ConnectionError(f"Endur at {parts.hostname} answered {response.status_code}: {_reason(response)}")
        # Without a deal number there is nothing to show that it was booked
        deal_number = _field(response, "dealNumber")
        if not deal_number:
            raise ConnectionError(f"Endur at {parts.hostname} gave no deal number: {response.text[:200]}")
        return DealBooked(deal_number)

    return send


def _field(response: httpx.Response, name: str) -> str:
    """A text or whole-number field of a JSON reply; empty if there is none."""
    try:
        value = response.json().get(name)
    except (ValueError, AttributeError):
        return ""
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return ""
    return str(value).strip()


def _reason(response: httpx.Response) -> str:
    return (_field(response, "error") or response.text.strip() or response.reason_phrase)[:300]
