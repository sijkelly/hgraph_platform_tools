"""The demo's stage: a page with a client inbox on one side and a stand-in for the ETRM on the other.

Usage:
    python -m scripts.demo.stage --api-url http://localhost:8000 --kafka localhost:9092

The two ends of the story are not part of the product, so this page plays them:

* **Inbox** - sending a message makes it "arrive".  The page then acts as the AI agent: it gets a reading of
  the message (prepared in advance, or from the API's order parser with ``--live``) and drafts an order
  through the API as the user ``ai-agent``, which can do no more than that.
* **ETRM** - reads booked trades from the Kafka topic the platform publishes to, as a real ETRM adapter would.

Everything in between happens in the platform and its own screens.
"""

import argparse
import json
import logging
import os
import threading
import time
from datetime import date, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx

from scripts.demo.story import Message, client_messages, draft_order, hand_over_reasons, prepared_reading

__all__ = ("AGENT", "Stage", "trade_summary")

logger = logging.getLogger(__name__)

AGENT = "ai-agent"
_PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "stage.html")


def trade_summary(message: dict[str, Any]) -> dict[str, Any]:
    """Return the terms of a trade as read from the message the platform publishes."""
    header = message["tradeHeader"]["tradeHeader"]
    identifier = header["partyTradeIdentifier"]
    swap = message["tradeEconomics"]["commoditySwap"]
    fixed = swap["fixedLeg"]
    return {
        "trade_id": identifier["tradeId"],
        "version": identifier.get("version", 1),
        "cancelled": message["messageHeader"]["messageType"] == "cancelTrade",
        "change_reason": header.get("changeReason", ""),
        "trade_date": header["tradeDate"],
        "buyer": fixed["payerPartyReference"]["href"],
        "seller": fixed["receiverPartyReference"]["href"],
        "index": swap["floatingLeg"]["commodity"]["instrumentId"],
        "quantity": fixed["notionalQuantity"]["quantity"],
        "unit": fixed["notionalQuantity"]["quantityUnit"],
        "price": fixed["fixedPrice"]["price"],
        "currency": fixed["fixedPrice"]["priceCurrency"],
        "start": swap["effectiveDate"]["adjustableDate"]["unadjustedDate"],
        "end": swap["terminationDate"]["adjustableDate"]["unadjustedDate"],
        "portfolio": header["portfolio"]["internalPortfolio"],
        "book": header["book"]["internalBook"],
    }


class Stage:
    """What has happened on the page so far, and the agent that reads the messages.

    :param http: An HTTP client for the OMS API that identifies itself as the AI agent.
    :param live: Read messages with the API's order parser, which calls an AI model and may cost money.
    """

    def __init__(self, http: Any, messages: tuple[Message, ...], *, live: bool = False):
        self._http = http
        self._messages = {message.key: message for message in messages}
        self._live = live
        self._lock = threading.Lock()
        self._inbox: list[dict[str, Any]] = []
        self._trades: dict[str, dict[str, Any]] = {}
        self._feed = "Not connected"

    def state(self) -> dict[str, Any]:
        with self._lock:
            sent = {entry["key"] for entry in self._inbox}
            return {
                "live": self._live,
                "messages": [
                    {"key": m.key, "sender": m.sender, "company": m.company, "sent": m.key in sent}
                    for m in self._messages.values()
                ],
                "inbox": [dict(entry) for entry in self._inbox],
                "trades": list(self._trades.values()),
                "feed": self._feed,
            }

    def send(self, key: str) -> None:
        """Make a client message arrive and have the agent deal with it.

        :raises KeyError: If there is no such message.
        """
        message = self._messages[key]
        entry: dict[str, Any] = {
            "key": key,
            "sender": message.sender,
            "company": message.company,
            "text": message.text,
            "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "status": "reading",
            "detail": [],
        }
        with self._lock:
            self._inbox.append(entry)
        status, detail = self._deal_with(message)
        with self._lock:
            entry.update(status=status, detail=detail)

    def _deal_with(self, message: Message) -> tuple[str, list[str]]:
        """Return ``drafted``, ``handed_over`` or ``failed``, and what to say about it."""
        try:
            parsed = self._read_live(message) if self._live else prepared_reading(message)
            reasons = hand_over_reasons(parsed)
            if reasons:
                return "handed_over", reasons
            proposal = self._post("/api/v1/proposals", draft_order(message, parsed, live=self._live))
        except (httpx.HTTPError, RuntimeError) as exc:
            # Never fall back from a live reading to a prepared one: the audience would be misled
            logger.error("Message '%s' could not be dealt with: %s", message.key, exc)
            return "failed", [str(exc) or type(exc).__name__]
        return "drafted", [proposal["proposal_id"]]

    def _read_live(self, message: Message) -> dict[str, Any]:
        return self._post("/api/v1/orders/parse-nlp", {"text": message.source_text})

    def _post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        response = self._http.post(path, json=body)
        if response.status_code >= 400:
            try:
                detail = response.json()["detail"]
            except (ValueError, KeyError):
                detail = response.text
            raise RuntimeError(f"{detail} (HTTP {response.status_code})")
        return response.json()

    def receive_trade(self, message: dict[str, Any]) -> None:
        """Take a trade from the feed. A later version replaces an earlier one.

        The platform may send one twice, so a version already seen is ignored.
        """
        trade = trade_summary(message)
        with self._lock:
            known = self._trades.get(trade["trade_id"])
            if known is None or trade["version"] > known["version"]:
                self._trades[trade["trade_id"]] = trade

    def feed_status(self, status: str) -> None:
        with self._lock:
            self._feed = status


def _follow_trades(stage: Stage, bootstrap_servers: str, topic: str) -> None:
    """Read the trade feed from its beginning, for ever, reconnecting if the broker goes away."""
    from kafka import KafkaConsumer

    while True:
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=bootstrap_servers,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                # The first trade creates the topic; the default is to look for new topics every 5 minutes
                metadata_max_age_ms=2000,
            )
            stage.feed_status("Connected")
            for record in consumer:
                try:
                    stage.receive_trade(json.loads(record.value))
                except (ValueError, KeyError, TypeError) as exc:
                    logger.error("Trade message at offset %s could not be read: %r", record.offset, exc)
        except Exception as exc:
            logger.warning("Trade feed unavailable: %s", exc)
            stage.feed_status("Not connected")
            time.sleep(3)


def _handler(stage: Stage) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        def _reply(self, status: int, body: bytes, content_type: str = "application/json") -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path == "/":
                with open(_PAGE, "rb") as page:
                    self._reply(200, page.read(), "text/html; charset=utf-8")
            elif self.path == "/state":
                self._reply(200, json.dumps(stage.state()).encode())
            else:
                self._reply(404, b"{}")

        def do_POST(self) -> None:
            # Another website cannot set this header without permission, so it cannot send messages
            if self.headers.get("X-Demo") != "stage":
                return self._reply(403, b"{}")
            try:
                stage.send(self.path.removeprefix("/send/"))
            except KeyError:
                return self._reply(404, b"{}")
            self._reply(200, b"{}")

        def log_message(self, format: str, *args: Any) -> None:
            logger.debug(format, *args)

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description="Serve the demo's inbox and stand-in ETRM")
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--kafka", default="", help="Kafka bootstrap servers; without them no trades are shown")
    parser.add_argument("--topic", default="demo.trades")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--live", action="store_true", help="Read messages with the API's AI model")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    http = httpx.Client(base_url=args.api_url, headers={"X-User-Id": AGENT}, timeout=90)
    stage = Stage(http, client_messages(date.today()), live=args.live)
    if args.kafka:
        threading.Thread(target=_follow_trades, args=(stage, args.kafka, args.topic), daemon=True).start()
    logger.info("Demo stage on port %s (%s readings)", args.port, "live" if args.live else "prepared")
    ThreadingHTTPServer((args.host, args.port), _handler(stage)).serve_forever()


if __name__ == "__main__":
    main()
