"""Tests for delivering booked trades downstream: the outbox, retries and recovery."""

import threading
from dataclasses import replace

import pytest
from kafka.errors import KafkaTimeoutError, MessageSizeTooLargeError

from hgraph_oms.booking import PENDING, SENT, TradeBooker
from hgraph_oms.delivery import TradePublisher, UnsendableMessageError, _OutboxPublisher, kafka_trade_sender
from tests.hgraph_oms.test_booking import AMENDED
from tests.hgraph_oms.test_trades import TICKET

TOPIC = "trades.booked"


class _Downstream:
    """Stands in for the broker: records what it acknowledged, and can be switched off."""

    def __init__(self):
        self.up = True
        self.refuses: set[str] = set()
        self.received: list[tuple[str, str, dict]] = []
        self.arrived = threading.Semaphore(0)

    def send(self, topic, trade_id, message):
        if not self.up:
            raise ConnectionError("broker unavailable")
        if trade_id in self.refuses:
            raise UnsendableMessageError("message too large")
        self.received.append((topic, trade_id, message))
        self.arrived.release()

    @property
    def trade_ids(self) -> list[str]:
        return [trade_id for _topic, trade_id, _message in self.received]


def _ticket(n: int):
    return replace(TICKET, trade_id=f"ORD-1-F{n}", fill_id=f"F{n}")


@pytest.fixture
def booker(oms_db, tmp_path) -> TradeBooker:
    return TradeBooker(oms_db, str(tmp_path / "booked"), internal_party="OURCO")


@pytest.fixture
def downstream() -> _Downstream:
    return _Downstream()


@pytest.fixture
def publisher(booker, downstream) -> TradePublisher:
    return TradePublisher(booker, TOPIC, downstream.send, retry_backoff=0.01, max_backoff=0.05)


def test_booked_trades_are_sent_in_order_keyed_by_trade_id(booker, downstream, publisher):
    booker.book([_ticket(1), _ticket(2), replace(_ticket(3), instrument="Unobtainium")])

    assert publisher.deliver_pending()

    assert downstream.trade_ids == ["ORD-1-F1", "ORD-1-F2"]  # the trade that failed booking is not sent
    topic, _trade_id, message = downstream.received[0]
    assert topic == TOPIC
    assert message["tradeHeader"]["tradeHeader"]["partyTradeIdentifier"]["tradeId"] == "ORD-1-F1"
    sent = booker.get("ORD-1-F1")
    assert (sent.delivery_status, sent.delivery_attempts, sent.delivery_detail) == (SENT, 1, f"topic {TOPIC}")
    assert booker.bookings(undelivered=True) == []


def test_sent_trades_are_not_sent_again(booker, downstream, publisher):
    booker.book([_ticket(1)])
    publisher.deliver_pending()
    booker.book([_ticket(2)])
    publisher.deliver_pending()

    assert downstream.trade_ids == ["ORD-1-F1", "ORD-1-F2"]


def test_failed_send_stays_pending_with_the_error_and_is_retried(booker, downstream, publisher):
    booker.book([_ticket(1), _ticket(2)])
    downstream.up = False

    assert not publisher.deliver_pending()
    assert not publisher.deliver_pending()

    first, second = booker.bookings()
    assert (first.delivery_status, first.delivery_attempts, first.delivery_detail) == (PENDING, 2, "broker unavailable")
    assert second.delivery_attempts == 0  # delivery stops at the first failure to keep trades in order

    downstream.up = True
    assert publisher.deliver_pending()
    assert downstream.trade_ids == ["ORD-1-F1", "ORD-1-F2"]
    assert booker.get("ORD-1-F1").delivery_attempts == 3


def test_a_trade_that_cannot_be_sent_does_not_hold_up_the_others(booker, downstream, publisher, tmp_path):
    booker.book([_ticket(1), _ticket(2), _ticket(3), _ticket(4)])
    missing = tmp_path / "booked" / "ORD-1-F1.json"
    content = missing.read_text()
    missing.unlink()
    downstream.refuses = {"ORD-1-F3"}

    assert not publisher.deliver_pending()

    assert downstream.trade_ids == ["ORD-1-F2", "ORD-1-F4"]
    first, _, third, _ = booker.bookings()
    assert first.delivery_status == third.delivery_status == PENDING
    assert first.delivery_detail.startswith("Cannot be sent: ") and "No such file" in first.delivery_detail
    assert third.delivery_detail == "Cannot be sent: message too large"

    # Put right, they go on the next round
    missing.write_text(content)
    downstream.refuses = set()
    assert publisher.deliver_pending()
    assert downstream.trade_ids == ["ORD-1-F2", "ORD-1-F4", "ORD-1-F1", "ORD-1-F3"]


def test_later_messages_under_the_same_key_wait_for_one_that_cannot_be_sent():
    sent, recorded = [], []

    class _Publisher(_OutboxPublisher):
        def _message_key(self, key):
            return key[0]

        def _undelivered(self):
            return [(key, lambda key=key: {"id": key}) for key in ("A1", "A2", "B1")]

        def _record(self, key, *, sent, detail):
            recorded.append((key, sent))

    def send(_topic, _key, message):
        if message["id"] == "A1":
            raise UnsendableMessageError("refused")
        sent.append(message["id"])

    assert not _Publisher(TOPIC, send).deliver_pending()
    assert sent == ["B1"]
    assert recorded == [("A1", False), ("B1", True)]


def test_background_thread_delivers_on_notify_and_retries_after_an_outage(booker, downstream, publisher):
    downstream.up = False
    publisher.start()
    try:
        booker.book([_ticket(1)])
        publisher.notify()
        assert not downstream.arrived.acquire(timeout=0.2)  # broker is down: nothing arrives

        downstream.up = True  # no notify: the publisher's own retry must deliver it
        assert downstream.arrived.acquire(timeout=5)
    finally:
        publisher.stop()

    assert downstream.trade_ids == ["ORD-1-F1"]
    assert booker.get("ORD-1-F1").delivery_status == SENT


def test_trades_left_pending_are_delivered_by_the_next_run(booker, downstream):
    booker.book([_ticket(1)])  # booked, then the process stops before delivery

    restarted = TradePublisher(booker, TOPIC, downstream.send)
    restarted.start()
    try:
        assert downstream.arrived.acquire(timeout=5)
    finally:
        restarted.stop()
    assert downstream.trade_ids == ["ORD-1-F1"]


def test_kafka_sender_connects_on_first_use_and_keys_by_trade_id(monkeypatch):
    created = []

    class _FakeKafkaSender:
        def __init__(self, bootstrap_servers=None, max_retries=3):
            created.append((bootstrap_servers, max_retries))
            self.sent = []

        def send_to_kafka(self, topic, message, key=None):
            self.sent.append((topic, message, key))

    monkeypatch.setattr("hgraph_trade.hgraph_trade_booker.kafka_sender.KafkaSender", _FakeKafkaSender)

    send = kafka_trade_sender("broker:9092")
    assert created == []  # creating the sender must not need a broker
    send(TOPIC, "ORD-1-F1", {"a": 1})
    send(TOPIC, "ORD-1-F2", {"a": 2})
    assert created == [("broker:9092", 1)]  # one connection, single attempt per call


def test_kafka_sender_error_names_the_broker(monkeypatch):
    def _no_broker(bootstrap_servers=None, max_retries=3):
        raise OSError("connection refused")

    monkeypatch.setattr("hgraph_trade.hgraph_trade_booker.kafka_sender.KafkaSender", _no_broker)

    with pytest.raises(ConnectionError, match="Kafka at broker:9092: OSError: connection refused"):
        kafka_trade_sender("broker:9092")(TOPIC, "ORD-1-F1", {})


@pytest.mark.parametrize(
    "error,expected",
    [
        (MessageSizeTooLargeError("2000000 bytes"), UnsendableMessageError),
        (KafkaTimeoutError("no acknowledgement"), ConnectionError),
    ],
)
def test_kafka_sender_tells_a_bad_message_from_a_bad_broker(monkeypatch, error, expected):
    class _Producer:
        def __init__(self, **_config):
            pass

        def send(self, *_args, **_kwargs):
            raise error

    monkeypatch.setattr("hgraph_trade.hgraph_trade_booker.kafka_sender.KafkaProducer", _Producer)

    with pytest.raises(expected):
        kafka_trade_sender("broker:9092")(TOPIC, "ORD-1-F1", {})


def test_versions_of_a_trade_are_sent_in_order_under_the_trade_id(oms_db, tmp_path):
    booker = TradeBooker(oms_db, str(tmp_path / "booked"), internal_party="OURCO")
    downstream = _Downstream()
    publisher = TradePublisher(booker, TOPIC, downstream.send)
    booker.book([TICKET, AMENDED, replace(TICKET, trade_id="ORD-1-F2", fill_id="F2")])

    # The correction must not arrive before the trade it corrects, and does not hold up another trade
    downstream.refuses = {TICKET.trade_id}
    assert not publisher.deliver_pending()
    assert [key for _, key, _ in downstream.received] == ["ORD-1-F2"]
    assert [b.version for b in booker.bookings(undelivered=True)] == [1, 2]

    downstream.refuses = set()
    assert publisher.deliver_pending()
    sent = [
        (key, m["tradeHeader"]["tradeHeader"]["partyTradeIdentifier"]["version"]) for _, key, m in downstream.received
    ]
    assert sent[1:] == [("ORD-1-F1", 1), ("ORD-1-F1", 2)]
    assert [b.delivery_status for b in booker.history("ORD-1-F1")] == [SENT, SENT]
