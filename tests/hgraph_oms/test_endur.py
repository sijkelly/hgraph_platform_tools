"""Tests for sending booked trades to Endur, against a stand-in that keeps the rules in docs/endur.md."""

import json
import threading
from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from hgraph_oms.booking import PENDING, SENT, TradeBooker
from hgraph_oms.delivery import TradePublisher, UnsendableMessageError
from hgraph_oms.endur import endur_gaps, endur_request, load_endur_mapping, parse_endur_mapping
from hgraph_oms.endur_sender import endur_http_sender, endur_messages
from hgraph_oms.products import DEFAULT_PRODUCTS
from hgraph_oms.trade_replies import DealBooked
from hgraph_oms.trades import AMEND, CANCEL
from scripts.endur_stand_in import serve
from tests.hgraph_oms.test_trades import AT, TICKET

EXAMPLE = Path(__file__).parents[2] / "docs" / "endur-mapping.example.json"
AMENDED = replace(TICKET, version=2, trade_type=AMEND, price=3.41, changed_by="desk", change_reason="Wrong price")
CANCELLED = replace(TICKET, version=3, trade_type=CANCEL, price=3.41, changed_by="desk", change_reason="Duplicate")


def _mapping(**changes) -> dict:
    return {**json.loads(EXAMPLE.read_text()), **changes}


@pytest.fixture
def booker(tmp_path) -> TradeBooker:
    return TradeBooker(str(tmp_path / "bookings.db"), str(tmp_path / "booked"), internal_party="OURCO")


@pytest.fixture
def message(booker):
    """Books a ticket and returns the trade message it was booked as."""

    def _message(ticket) -> dict:
        (booking,) = booker.book([ticket])
        assert booking.status == "Booked", booking.detail
        return json.loads(Path(booking.detail).read_text())

    return _message


@pytest.fixture
def endur():
    """A running stand-in for Endur. Yields its address and the deals it holds."""
    server, stand_in = serve(0, token="s3cret")
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_port}/deals", stand_in
    server.shutdown()
    server.server_close()
    thread.join()


@pytest.fixture
def mapping_file(tmp_path) -> Path:
    path = tmp_path / "endur.json"
    path.write_text(json.dumps(_mapping()))
    return path


def _publisher(booker, mapping_file, url, token="s3cret") -> TradePublisher:
    return TradePublisher(booker, "Endur", endur_messages(str(mapping_file), endur_http_sender(url, token)))


# ---------- trade message -> deal request ----------


def test_a_trade_becomes_a_deal_request_in_the_customers_names(message):
    assert endur_request(message(TICKET), load_endur_mapping(str(EXAMPLE))) == {
        "requestVersion": "1",
        "action": "new",
        "reference": "ORD-1-F1",
        "version": 1,
        "changeReason": "",
        "dealStatus": "Validated",
        "template": "OMS NG FIXED FLOAT SWAP",
        "tradeDate": "2026-11-13",
        "executedAt": AT.isoformat(),
        "exchange": "NYMEX",
        "internalBusinessUnit": "OURCO TRADING BU",
        "externalBusinessUnit": "ACME ENERGY BU",
        "internalPortfolio": "US GAS FINANCIAL",
        "trader": "TRADER ONE",
        "buySell": "Buy",
        "startDate": "2027-01-01",
        "endDate": "2027-01-31",
        "index": "NG_NYMEX",
        "fixedPrice": 3.40,
        "currency": "USD",
        "priceUnit": "MMBTU",
        "quantity": 20_000.0,
        "quantityUnit": "MMBTU",
        "quantityFrequency": "Term",
        "totalQuantity": 20_000.0,
        "totalQuantityUnit": "MMBTU",
        "infoFields": {"OMS Trade ID": "ORD-1-F1", "OMS Version": "1", "OMS Book": "GAS-BOOK-1"},
    }


def test_a_trade_booked_before_it_carried_its_time_can_still_go(message):
    old = message(TICKET)
    for name in ("executedAt", "exchange"):
        del old["tradeHeader"]["tradeHeader"][name]
    request = endur_request(old, load_endur_mapping(str(EXAMPLE)))
    assert (request["executedAt"], request["exchange"], request["tradeDate"]) == ("", "", "2026-11-13")


def test_a_sale_of_power_by_the_hour(message):
    ticket = replace(TICKET, side="Sell", instrument="PJM West", quantity=50.0, unit="MW", price=-2.5)
    request = endur_request(message(ticket), parse_endur_mapping(_mapping()))
    assert (request["buySell"], request["fixedPrice"], request["priceUnit"]) == ("Sell", -2.5, "MWH")
    assert (request["quantity"], request["quantityUnit"], request["quantityFrequency"]) == (50.0, "MW", "PerHour")
    assert (request["totalQuantity"], request["totalQuantityUnit"]) == (50.0 * 31 * 24, "MWH")


def test_a_book_can_have_a_portfolio_of_its_own(message):
    request = endur_request(message(replace(TICKET, book="GAS-BOOK-2")), parse_endur_mapping(_mapping()))
    assert request["internalPortfolio"] == "US GAS OPTIONS HEDGE"


def test_no_trader_is_sent_when_none_are_mapped(message):
    assert "trader" not in endur_request(message(TICKET), parse_endur_mapping(_mapping(traders={})))


@pytest.mark.parametrize(
    "ticket,problem",
    [
        ({"counterparty": "GLOBEX"}, "no counterparty 'GLOBEX'"),
        ({"portfolio": "POWER"}, "no portfolio 'POWER'"),
        ({"portfolio": ""}, "The trade has no portfolio"),
        ({"trader": "newcomer"}, "no trader 'newcomer'"),
        ({"counterparty": "OURCO"}, "which side we are on|no counterparty 'OURCO'"),
    ],
)
def test_a_name_that_is_not_mapped_is_never_guessed(message, ticket, problem):
    with pytest.raises(ValueError, match=problem):
        endur_request(message(replace(TICKET, **ticket)), parse_endur_mapping(_mapping()))


@pytest.mark.parametrize("missing,problem", [("products", "no product"), ("units", "no unit 'MMBtu'")])
def test_products_and_units_must_be_mapped(message, missing, problem):
    with pytest.raises(ValueError, match=problem):
        endur_request(message(TICKET), parse_endur_mapping(_mapping(**{missing: {}})))


def test_something_other_than_a_trade_message_is_refused():
    with pytest.raises(ValueError, match="not one that can go to Endur"):
        endur_request({"messageHeader": {"messageType": "newTrade"}}, parse_endur_mapping(_mapping()))


# ---------- the mapping file ----------


@pytest.mark.parametrize(
    "changes,problem",
    [
        ({"deal_status": ""}, "deal_status must be text"),
        ({"counterparty": {}}, "unknown entries: counterparty"),
        ({"counterparties": {"ACME": 7}}, "counterparties: ACME must be text"),
        ({"portfolios": []}, "portfolios must be an object"),
        ({"products": []}, "products must be an object"),
        ({"products": {"X": {"template": "T"}}}, "products: X: index must be text"),
        ({"info_fields": {"Desk": "desk"}}, "info_fields can hold .*, not desk"),
    ],
)
def test_a_mistake_in_the_mapping_is_reported(changes, problem):
    with pytest.raises(ValueError, match=problem):
        parse_endur_mapping(_mapping(**changes))


@pytest.mark.parametrize("content", ["not json", "[]", "{}"])
def test_a_file_that_is_not_a_mapping_is_reported(tmp_path, content):
    path = tmp_path / "bad.json"
    path.write_text(content)
    with pytest.raises(ValueError, match="bad.json cannot be used"):
        load_endur_mapping(str(path))


def test_gaps_lists_what_the_deployment_uses_and_the_mapping_lacks():
    used = {"counterparties": ["ACME"], "portfolios": ["GAS-TRADING"], "traders": ["trader1"]}
    assert endur_gaps(parse_endur_mapping(_mapping()), products=DEFAULT_PRODUCTS, **used) == {}

    mapping = parse_endur_mapping(_mapping(portfolios={"GAS-TRADING/B1": "X"}, units={"MMBtu": "MMBTU"}))
    more = {"counterparties": ["GLOBEX", "ACME"], "portfolios": ["POWER", "GAS-TRADING"], "traders": ["sam"]}
    assert endur_gaps(mapping, products=DEFAULT_PRODUCTS, **more) == {
        "counterparties": ("GLOBEX",),
        "portfolios": ("POWER",),
        "units": ("MW", "MWh", "bbl"),
        "traders": ("sam",),
    }


# ---------- sending ----------


def test_a_trade_is_booked_corrected_and_cancelled_in_endur(booker, endur, mapping_file):
    url, stand_in = endur
    booker.book([TICKET, AMENDED])
    publisher = _publisher(booker, mapping_file, url)

    assert publisher.deliver_pending()
    deal = stand_in.deals["ORD-1-F1"]
    assert (deal["version"], deal["status"], deal["request"]["fixedPrice"]) == (2, "Validated", 3.41)
    assert deal["request"]["changeReason"] == "Wrong price"

    booker.book([CANCELLED])
    assert publisher.deliver_pending()
    assert (deal["version"], deal["status"]) == (3, "Cancelled")
    assert [(v.delivery_status, v.delivery_detail) for v in booker.history("ORD-1-F1")] == [
        (SENT, "Endur deal 100001")
    ] * 3


def test_a_trade_sent_again_after_a_lost_reply_is_not_booked_twice(booker, endur, mapping_file):
    url, stand_in = endur
    booker.book([TICKET])
    endur_send = endur_http_sender(url, "s3cret")
    replies = []

    def lose_the_first_reply(topic, trade_id, request):
        replies.append(endur_send(topic, trade_id, request))
        if len(replies) == 1:
            raise ConnectionError("connection lost")
        return replies[-1]

    publisher = TradePublisher(booker, "Endur", endur_messages(str(mapping_file), lose_the_first_reply))
    assert not publisher.deliver_pending()
    assert booker.get("ORD-1-F1").delivery_status == PENDING
    assert publisher.deliver_pending()

    assert replies == [DealBooked("100001")] * 2
    assert len(stand_in.deals) == 1


def test_a_trade_endur_cannot_take_waits_without_holding_up_others(booker, endur, mapping_file):
    url, stand_in = endur
    unknown = replace(TICKET, trade_id="ORD-2-F1", order_id="ORD-2", counterparty="GLOBEX")
    booker.book([unknown, TICKET])
    publisher = _publisher(booker, mapping_file, url)

    assert not publisher.deliver_pending()
    assert list(stand_in.deals) == ["ORD-1-F1"]
    waiting = booker.get("ORD-2-F1")
    assert waiting.delivery_status == PENDING
    assert waiting.delivery_detail == "Cannot be sent: The Endur mapping has no counterparty 'GLOBEX'"

    mapping_file.write_text(json.dumps(_mapping(counterparties={"ACME": "ACME BU", "GLOBEX": "GLOBEX BU"})))
    assert publisher.deliver_pending()  # no restart needed
    assert stand_in.deals["ORD-2-F1"]["request"]["externalBusinessUnit"] == "GLOBEX BU"


def test_a_change_to_a_deal_endur_does_not_have_is_refused(booker, endur, mapping_file):
    url, _stand_in = endur
    booker.book([TICKET])
    booker.record_delivery("ORD-1-F1", sent=True, detail="somewhere else")
    booker.book([AMENDED])

    assert not _publisher(booker, mapping_file, url).deliver_pending()
    assert booker.get("ORD-1-F1").delivery_detail == (
        "Cannot be sent: Endur refused it: There is no deal for ORD-1-F1 to amend"
    )


def test_a_wrong_token_stops_everything_in_order(booker, endur, mapping_file):
    url, stand_in = endur
    booker.book([TICKET, replace(TICKET, trade_id="ORD-2-F1", order_id="ORD-2")])

    assert not _publisher(booker, mapping_file, url, token="wrong").deliver_pending()
    assert stand_in.deals == {}
    assert "answered 401: Wrong or missing token" in booker.get("ORD-1-F1").delivery_detail
    assert booker.get("ORD-2-F1").delivery_attempts == 0


@pytest.mark.parametrize(
    "response,error",
    [
        (httpx.Response(422, json={"error": "Portfolio is closed"}), UnsendableMessageError),
        (httpx.Response(409), UnsendableMessageError),
        (httpx.Response(503, text="Starting"), ConnectionError),
        (httpx.Response(302, headers={"Location": "/login"}), ConnectionError),
        (httpx.Response(200, text="<html>Sign in</html>"), ConnectionError),
        (httpx.Response(200, json={"status": "ok"}), ConnectionError),
        (httpx.Response(200, json=["100001"]), ConnectionError),
        (httpx.Response(200, json={"dealNumber": True}), ConnectionError),
        (httpx.Response(202, json={"dealNumber": None}), ConnectionError),
    ],
)
def test_only_a_deal_number_counts_as_booked(response, error):
    send = endur_http_sender("https://endur.example/deals", transport=httpx.MockTransport(lambda _request: response))
    with pytest.raises(error):
        send("Endur", "ORD-1-F1", {})


def test_an_endur_that_cannot_be_reached_is_named():
    def unreachable(request):
        raise httpx.ConnectError("refused", request=request)

    send = endur_http_sender("https://endur.example/deals", transport=httpx.MockTransport(unreachable))
    with pytest.raises(ConnectionError, match="Endur at endur.example: ConnectError"):
        send("Endur", "ORD-1-F1", {})


@pytest.mark.parametrize("url", ["", "endur.example/deals", "ftp://endur.example", "https://"])
def test_the_address_must_be_a_web_address(url):
    with pytest.raises(ValueError, match="not an http or https address"):
        endur_http_sender(url)
