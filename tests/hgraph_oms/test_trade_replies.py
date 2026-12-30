"""Tests for the ETRM's answers: reading them, recording them, and listening for them."""

import json
import threading
from dataclasses import replace

import pytest

from hgraph_oms.booking import TradeBooker
from hgraph_oms.delivery import TradePublisher
from hgraph_oms.trade_replies import (
    ACKNOWLEDGED,
    REJECTED,
    WAITING,
    DealBooked,
    TradeReply,
    TradeReplyListener,
    parse_trade_reply,
)
from hgraph_oms.trades import CANCEL
from tests.hgraph_oms.test_booking import AMENDED
from tests.hgraph_oms.test_trades import TICKET

CANCELLED = replace(AMENDED, version=3, trade_type=CANCEL)


@pytest.fixture
def booker(oms_db, tmp_path) -> TradeBooker:
    return TradeBooker(oms_db, str(tmp_path / "booked"), internal_party="OURCO")


def _ack(version=1, deal="100001") -> TradeReply:
    return TradeReply(trade_id="ORD-1-F1", version=version, accepted=True, deal_number=deal)


def _nack(version=1, reason="No template") -> TradeReply:
    return TradeReply(trade_id="ORD-1-F1", version=version, accepted=False, reason=reason)


def _message(**fields) -> bytes:
    answer = {"reference": "ORD-1-F1", "version": 1, "status": "acknowledged", "dealNumber": "100001"}
    return json.dumps({k: v for k, v in (answer | fields).items() if v is not None}).encode()


# ---------- reading ----------


@pytest.mark.parametrize(
    "raw,expected",
    [
        (_message(), _ack()),
        (_message(dealNumber=100001, version="1", status="ACKNOWLEDGED"), _ack()),
        (_message(status="rejected", dealNumber=None, error="No template"), _nack()),
        (_message(status="rejected", error=None), _nack(reason="No reason was given")),
    ],
)
def test_answers_are_read(raw, expected):
    assert parse_trade_reply(raw) == expected


@pytest.mark.parametrize(
    "raw,problem",
    [
        (None, "not JSON"),
        (b"<ack/>", "not JSON"),
        (b"\xff\xfe", "not JSON"),
        (b"[]", "not a JSON object"),
        (_message(reference=None), "no reference"),
        (_message(version=None), "no usable version"),
        (_message(version=1.5), "no usable version"),
        (_message(version=True), "no usable version"),
        (_message(dealNumber=None), "without a dealNumber"),
        (_message(status="received"), "not acknowledged or rejected"),
    ],
)
def test_an_answer_that_is_not_clear_is_not_guessed_at(raw, problem):
    with pytest.raises(ValueError, match=problem):
        parse_trade_reply(raw)


# ---------- recording ----------


def _publish(booker, answer=None, **options) -> None:
    TradePublisher(booker, "trades", lambda *_args: answer, **options).deliver_pending()


def test_a_sent_trade_waits_for_its_answer_only_where_one_will_come(booker):
    booker.book([TICKET])
    _publish(booker)
    assert booker.get("ORD-1-F1").reply_status == ""
    booker.book([AMENDED])
    _publish(booker, replies_follow=True)
    assert [b.reply_status for b in booker.history("ORD-1-F1")] == ["", WAITING]


def test_a_deal_number_given_straight_away_is_an_acknowledgement(booker):
    booker.book([TICKET])
    _publish(booker, DealBooked("100001"))
    trade = booker.get("ORD-1-F1")
    assert (trade.reply_status, trade.deal_number) == (ACKNOWLEDGED, "100001")
    assert trade.delivery_detail == "Endur deal 100001"


def test_an_answer_that_overtakes_the_sending_is_kept(booker):
    booker.book([TICKET])
    assert booker.record_reply(_ack())
    _publish(booker, replies_follow=True)
    assert booker.get("ORD-1-F1").reply_status == ACKNOWLEDGED


@pytest.mark.parametrize(
    "replies,status,deal,detail",
    [
        ([_ack(), _ack()], ACKNOWLEDGED, "100001", ""),
        ([_nack()], REJECTED, "", "No template"),
        ([_nack(), _ack()], ACKNOWLEDGED, "100001", ""),
        ([_ack(), _nack()], ACKNOWLEDGED, "100001", ""),
        ([_ack(), _ack(deal="100002")], ACKNOWLEDGED, "100001", "Also acknowledged as deal 100002"),
    ],
)
def test_repeated_and_changed_answers(booker, replies, status, deal, detail):
    booker.book([TICKET])
    for reply in replies:
        assert booker.record_reply(reply)
    trade = booker.get("ORD-1-F1")
    assert (trade.reply_status, trade.deal_number) == (status, deal)
    assert trade.reply_detail.startswith(detail) and bool(trade.reply_detail) == bool(detail)


def test_an_answer_for_a_trade_that_is_not_here_is_refused(booker):
    booker.book([TICKET])
    assert not booker.record_reply(_ack(version=2))
    assert booker.get("ORD-1-F1").reply_status == ""


@pytest.mark.parametrize(
    "tickets,replies,left",
    [
        ([TICKET], [], [1]),
        ([TICKET], [_ack()], []),
        ([TICKET], [_nack()], [1]),
        ([TICKET, AMENDED], [_ack()], [2]),
        ([TICKET, AMENDED], [_ack(2)], []),  # it has the latest terms, whatever happened to the first
        ([TICKET, AMENDED], [_nack(), _nack(2)], [1, 2]),
        ([TICKET, AMENDED, CANCELLED], [_nack(), _nack(2), _nack(3)], []),  # it never had the trade
        ([TICKET, AMENDED, CANCELLED], [_nack(), _nack(2)], [1, 2, 3]),
        ([TICKET, AMENDED, CANCELLED], [_ack(), _ack(2), _nack(3)], [3]),  # it still has a cancelled trade
    ],
)
def test_what_is_left_unconfirmed(booker, tickets, replies, left):
    booker.book(tickets)
    _publish(booker, replies_follow=True)
    for reply in replies:
        booker.record_reply(reply)
    assert [b.version for b in booker.unconfirmed()] == left


# ---------- listening ----------


class _Topic:
    """Stands in for Kafka: hands out what was not committed, again after each new connection."""

    def __init__(self, *messages):
        self.messages = list(messages)
        self.committed = 0
        self.connections = 0
        self.done = threading.Event()

    def connect(self):
        self.connections += 1
        self.position = self.committed
        return self

    def poll(self, timeout_ms=0):
        batch, self.position = self.messages[self.position :], len(self.messages)
        if not batch:
            self.done.wait(0.01)
        return [{"value": value} for value in batch]

    def commit(self):
        self.committed = self.position
        self.done.set()

    def close(self):
        pass


def test_a_message_that_makes_no_sense_does_not_hold_up_the_rest(booker):
    booker.book([TICKET])
    topic = _Topic(b"nonsense", _message(reference="SOMEONE-ELSE"), _message())
    listener = TradeReplyListener(booker.record_reply, topic.connect)
    listener.start()
    assert topic.done.wait(5)
    listener.stop()
    assert booker.get("ORD-1-F1").reply_status == ACKNOWLEDGED
    assert topic.connections == 1


def test_an_answer_that_could_not_be_stored_is_read_again():
    topic, stored = _Topic(_message()), []

    def record(reply):
        if topic.connections == 1:
            raise OSError("database is down")
        stored.append(reply)
        return True

    listener = TradeReplyListener(record, topic.connect, retry_backoff=0.01)
    listener.start()
    assert topic.done.wait(5)
    listener.stop()
    assert stored == [_ack()]


def test_listening_starts_once_the_broker_is_there():
    topic, attempts = _Topic(_message()), []

    def connect():
        attempts.append(1)
        if len(attempts) < 3:
            raise ConnectionError("no broker")
        return topic.connect()

    listener = TradeReplyListener(lambda _reply: True, connect, retry_backoff=0.01, max_backoff=0.02)
    listener.start()
    assert topic.done.wait(5)
    listener.stop()
    assert len(attempts) == 3
