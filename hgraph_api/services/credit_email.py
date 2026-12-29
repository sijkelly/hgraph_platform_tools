"""Emails the credit officer when a trader asks for a limit extension."""

import os
import smtplib
import ssl
from dataclasses import dataclass
from email.message import EmailMessage
from typing import Any

from hgraph_oms.delivery import TradeSender

__all__ = ("EmailSettings", "email_settings", "extension_email", "credit_email_sender")

_TIMEOUT_SECONDS = 30


@dataclass(frozen=True, kw_only=True)
class EmailSettings:
    host: str
    port: int
    sender: str
    user: str = ""
    password: str = ""


def email_settings() -> EmailSettings:
    """Read the mail server settings.

    :raises RuntimeError: If the server or the sender's address is missing, or the port is not a number.
    """
    host, sender = os.getenv("SMTP_HOST", ""), os.getenv("SENDER_EMAIL", "")
    if not host or not sender:
        raise RuntimeError("CREDIT_OFFICER_EMAIL needs SMTP_HOST and SENDER_EMAIL")
    port = os.getenv("SMTP_PORT") or "587"
    if not port.isdigit():
        raise RuntimeError(f"SMTP_PORT must be a number, got '{port}'")
    return EmailSettings(
        host=host, port=int(port), sender=sender, user=os.getenv("SMTP_USER", ""), password=os.getenv("SMTP_PASS", "")
    )


def _line(value: Any) -> str:
    """A value on one line, so that text typed by a trader cannot add lines of its own."""
    return " ".join(str(value).split())


def extension_email(message: dict[str, Any], *, sender: str, to: str) -> EmailMessage:
    """Build the email for a ``credit.extension_requested`` message."""
    currency, current = message["currency"], message["current_limit"]
    price = "market price" if message["price"] is None else f"at {message['price']:,}"
    email = EmailMessage()
    email["Subject"] = _line(f"Limit extension requested: {message['counterparty_symbol']} ({message['order_id']})")
    email["From"] = sender
    email["To"] = to
    email["Message-ID"] = f"<{_line(message['message_id'])}@credit.{sender.rpartition('@')[2].strip('<> ')}>"
    email.set_content(
        f"""{_line(message['requested_by'])} asks you to raise a credit limit so that an order can go ahead.

Counterparty: {_line(message['counterparty_symbol'])}
Limit now: {'none' if current is None else f'{current:,.0f} {currency}'}
Limit needed: {message['requested_limit']:,.0f} {currency}
This order: {message['order_value']:,.0f} {currency}

Order {_line(message['order_id'])}: {_line(message['side'])} {message['quantity']:,} {_line(message['unit'])} \
{_line(message['instrument'])}, {_line(message['delivery_period'])}, {price}
Their reason: {_line(message['reason'])}

The order is on hold. Please approve or decline the request in the order management system.
"""
    )
    return email


def credit_email_sender(settings: EmailSettings) -> TradeSender:
    """Return a sender for the credit officer's messages; its ``topic`` is their comma-separated addresses.

    The connection must be encrypted: a server without STARTTLS is an error, and is retried like any other.
    """

    def send(topic: str, key: str, message: dict[str, Any]) -> None:
        email = extension_email(message, sender=settings.sender, to=topic)
        with smtplib.SMTP(settings.host, settings.port, timeout=_TIMEOUT_SECONDS) as server:
            server.starttls(context=ssl.create_default_context())
            if settings.user:
                server.login(settings.user, settings.password)
            server.send_message(email)

    return send
