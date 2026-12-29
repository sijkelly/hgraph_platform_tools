"""
message_wrapper.py

This module provides functionality to wrap trade messages with a standardized
header and footer, including a checksum for integrity. It filters out unwanted
fields and ensures that only the necessary trade components are included before
constructing a final message suitable for downstream processing.
"""

import json
from typing import Dict, Any
import datetime
import hashlib

from secure_config import config

__all__ = (
    "create_message_header",
    "create_message_footer",
    "calculate_checksum",
    "message_checksum",
    "add_checksum",
    "filter_trade_data",
    "wrap_message_with_headers_and_footers",
)


def create_message_header(msg_type: str, sender: str, target: str) -> Dict[str, Any]:
    """
    Create a message header with metadata for routing and processing.

    :param msg_type: Message type (e.g., "NewTrade", "CancelTrade").
    :param sender: Sender's identifier (e.g., system or user ID).
    :param target: Target system identifier.
    :return: A dictionary representing the message header.
    """
    return {
        "messageType": msg_type,
        "senderCompID": sender,
        "targetCompID": target,
        "sendingTime": datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z"),
        "messageVersion": config["MESSAGE_VERSION"],
    }


def create_message_footer() -> Dict[str, Any]:
    """
    Create a message footer. Its checksum is filled in by :func:`add_checksum` once the message is complete.

    :return: A dictionary representing the message footer.
    """
    return {"checksum": None}


def calculate_checksum(message: str) -> str:
    """
    Calculate a simple checksum for the message.

    :param message: The serialized message string (e.g., JSON).
    :return: The calculated SHA-256 checksum.
    """
    return hashlib.sha256(message.encode("utf-8")).hexdigest()


def message_checksum(message: Dict[str, Any]) -> str:
    """
    Calculate the checksum of a complete message, which covers everything except the ``messageFooter``.

    It is the SHA-256 of the rest of the message as UTF-8 JSON with sorted keys, no spaces and no escaping of
    non-ASCII characters. A receiver can work it out the same way and compare.

    :param message: The message, with or without its footer.
    :return: The checksum in hexadecimal.
    """
    content = {key: value for key, value in message.items() if key != "messageFooter"}
    return calculate_checksum(json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False))


def add_checksum(message: Dict[str, Any]) -> None:
    """
    Write the message's checksum into its footer.

    :param message: A complete message. Changing anything but the footer afterwards makes the checksum wrong.
    """
    message["messageFooter"]["checksum"] = message_checksum(message)


def filter_trade_data(trade_data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Filter the trade data to ensure only top-level allowed keys are included.

    :param trade_data: The original trade data.
    :return: Filtered trade data dictionary containing only allowed top-level keys.
    """
    allowed_keys = {"tradeHeader", "tradeEconomics", "tradeFooter"}
    return {key: value for key, value in trade_data.items() if key in allowed_keys}


def wrap_message_with_headers_and_footers(
    trade_data: Dict[str, Any], msg_type: str, sender: str, target: str
) -> Dict[str, Any]:
    """
    Wrap trade data with message header and footer.

    Filters the input trade data to include only expected fields, generates a header
    and footer, and calculates a checksum for data integrity.

    :param trade_data: The core trade data to wrap.
    :param msg_type: Message type (e.g., "NewTrade").
    :param sender: Sender's identifier (e.g., "TradeSystemA").
    :param target: Target system identifier (e.g., "BookingSystemB").
    :return: A complete message with header, filtered trade data, and footer (with checksum).
    """
    filtered_trade_data = filter_trade_data(trade_data)
    header = create_message_header(msg_type, sender, target)
    footer = create_message_footer()

    message = {
        "messageHeader": header,
        **filtered_trade_data,
        "messageFooter": footer,
    }

    add_checksum(message)

    return message


# Example usage (Commented out to avoid running in production)
# if __name__ == "__main__":
#     sample_trade_data = {
#         "tradeHeader": {
#             "partyTradeIdentifier": {
#                 "partyReference": "",
#                 "tradeId": "hgraph-SWAP-002"
#             },
#             "tradeDate": "2024-11-20",
#             "parties": [{"internalParty": ""}, {"externalParty": ""}],
#             "portfolio": {"internalPortfolio": "", "externalPortfolio": ""},
#             "trader": {"internalTrader": "", "externalTrader": ""}
#         },
#         "tradeEconomics": {
#             "commoditySwap": {
#                 "buySell": "Buy",
#                 "effectiveDate": "2024-12-01",
#                 "terminationDate": "2025-12-01",
#                 "notionalQuantity": {"quantity": 100, "unit": "tonne"},
#                 "paymentCurrency": "USD"
#             }
#         },
#         "tradeFooter": {
#             "placeholderField1": "",
#             "placeholderField2": ""
#         },
#         "buy_sell": "buySell",
#         "currency": "paymentCurrency",
#         "price_unit": "priceUnit"
#     }

#     full_message = wrap_message_with_headers_and_footers(
#         trade_data=sample_trade_data,
#         msg_type="NewTrade",
#         sender="TradeSystemA",
#         target="BookingSystemB"
#     )

#     print(json.dumps(full_message, indent=4))
