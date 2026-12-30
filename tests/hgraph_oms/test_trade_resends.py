"""Tests for sending a refused trade to the ETRM again without it being booked twice."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import pytest

from hgraph_oms.booking import FAILED, PENDING, SENT, TradeBooker, to_resend
from hgraph_oms.delivery import TradePublisher
from hgraph_oms.etrm_sender import etrm_messages
from hgraph_oms.trade_replies import ACKNOWLEDGED, REJECTED, WAITING, TradeReply
from hgraph_oms.trades import CANCEL
from scripts.etrm_stand_in import EtrmStandIn
from tests.hgraph_oms.test_booking import AMENDED
from tests.hgraph_oms.test_trades import TICKET

MAPPING = str(Path(__file__).parents[2] / "docs" / "etrm-mapping.example.json")
TRADE = "ORD-1-F1"
CANCELLED = replace(AMENDED, version=3, trade_type=CANCEL)


@pytest.fixture
def booker(oms_db, tmp_path) -> TradeBooker:
    return TradeBooker(oms_db, str(tmp_path / "booked"), internal_party="OURCO")


class _Etrm:
    """The stand-in behind a topic: it keeps every request, and refuses everything while a template is missing."""

    def __init__(self, booker):
        self.booker, self.requests, self.deals = booker, [], EtrmStandIn()
        self.template_missing = True
        self.publisher = TradePublisher(booker, "trades", etrm_messages(MAPPING, self._take), replies_follow=True)

    def _take(self, _topic, _trade_id, request):
        self.requests.append(request)

    def deliver(self):
        """Send what is waiting; return the versions that went."""
        before = len(self.requests)
        self.publisher.deliver_pending()
        return [request["version"] for request in self.requests[before:]]

    def answer(self, requests):
        for request in requests:
            status, reply = (422, {"error": "No template"}) if self.template_missing else self.deals.handle(request)
            self.booker.record_reply(
                TradeReply(
                    trade_id=request["reference"],
                    version=request["version"],
                    accepted=status == 200,
                    deal_number=reply.get("dealNumber", ""),
                    reason=reply.get("error", ""),
                )
            )


@pytest.fixture
def etrm(booker) -> _Etrm:
    return _Etrm(booker)


def _resend(booker, user="support1"):
    return booker.resend(TRADE, user_id=user, reason="Template added")


def _refuse_all(booker, etrm, *tickets):
    booker.book(tickets)
    etrm.deliver()
    etrm.answer(etrm.requests[-len(tickets) :])


def test_a_refused_trade_is_sent_again_and_booked(booker, etrm):
    _refuse_all(booker, etrm, TICKET)
    (resend,) = _resend(booker)
    assert (resend.version, resend.refusal, resend.resent_by, resend.reason) == (
        1,
        "No template",
        "support1",
        "Template added",
    )
    assert booker.resends(TRADE) == [resend]
    assert (booker.get(TRADE).delivery_status, booker.get(TRADE).reply_status) == (PENDING, "")

    etrm.template_missing = False
    assert etrm.deliver() == [1]
    assert booker.get(TRADE).reply_status == WAITING
    assert etrm.requests[0] == etrm.requests[1]  # the same reference and version, so the ETRM can tell
    etrm.answer(etrm.requests[-1:])
    assert (booker.get(TRADE).reply_status, booker.get(TRADE).deal_number) == (ACKNOWLEDGED, "100001")
    assert booker.unconfirmed() == [] and etrm.deliver() == []


def test_support_there_and_here_both_put_it_through_and_there_is_one_deal(booker, etrm):
    _refuse_all(booker, etrm, TICKET)
    _resend(booker)
    etrm.deliver()
    etrm.template_missing = False
    etrm.answer(etrm.requests)  # its own copy of the first request, then the second
    assert len(etrm.deals.deals) == 1
    assert (booker.get(TRADE).deal_number, booker.get(TRADE).reply_detail) == ("100001", "")


def test_a_booking_that_is_answered_before_it_goes_again_stops_it(booker, etrm):
    _refuse_all(booker, etrm, TICKET)
    _resend(booker)
    etrm.template_missing = False
    etrm.answer(etrm.requests)
    assert etrm.deliver() == []
    assert (booker.get(TRADE).delivery_status, booker.get(TRADE).reply_status) == (SENT, ACKNOWLEDGED)


def test_asking_many_times_at_once_sends_it_once(booker, etrm):
    _refuse_all(booker, etrm, TICKET)

    def ask(n):
        try:
            return len(_resend(booker, f"support{n}"))
        except ValueError:
            return 0

    with ThreadPoolExecutor(8) as pool:
        assert sum(pool.map(ask, range(8))) == 1
    assert len(booker.resends(TRADE)) == 1
    assert etrm.deliver() == [1]


def test_a_correction_goes_after_the_trade_it_corrects(booker, etrm):
    _refuse_all(booker, etrm, TICKET, AMENDED)
    assert [r.version for r in _resend(booker)] == [1, 2]
    etrm.template_missing = False
    assert etrm.deliver() == [1, 2]
    etrm.answer(etrm.requests[-2:])
    assert [v.reply_status for v in booker.history(TRADE)] == [ACKNOWLEDGED] * 2


def test_it_can_be_sent_again_after_another_refusal(booker, etrm):
    _refuse_all(booker, etrm, TICKET)
    for _ in range(2):
        _resend(booker)
        etrm.deliver()
        with pytest.raises(ValueError, match="has not answered for version 1 yet"):
            _resend(booker)
        etrm.answer(etrm.requests[-1:])
    assert booker.get(TRADE).reply_status == REJECTED
    assert len(booker.resends(TRADE)) == 2


def _reply(version, accepted):
    return TradeReply(trade_id=TRADE, version=version, accepted=accepted, deal_number="1" if accepted else "")


@pytest.mark.parametrize(
    "tickets,replies,problem",
    [
        ([TICKET], [], "has not answered for version 1 yet"),
        ([TICKET], [_reply(1, True)], "has not refused it"),
        ([TICKET, AMENDED], [_reply(1, False)], "has not answered for version 2 yet"),
        ([TICKET, AMENDED], [_reply(1, False), _reply(2, True)], "has not refused it"),  # it has the latest terms
        ([TICKET, CANCELLED], [_reply(1, False), _reply(3, False)], "has been cancelled"),
        ([TICKET, CANCELLED], [_reply(1, False)], "has been cancelled"),
    ],
)
def test_what_is_never_sent_again(booker, etrm, tickets, replies, problem):
    booker.book(tickets)
    etrm.deliver()
    for reply in replies:
        booker.record_reply(reply)
    with pytest.raises(ValueError, match=problem):
        _resend(booker)
    assert (etrm.deliver(), booker.resends(TRADE)) == ([], [])


def test_a_refused_cancellation_of_a_deal_the_etrm_has_goes_again_alone(booker, etrm):
    booker.book([TICKET, CANCELLED])
    etrm.deliver()
    booker.record_reply(_reply(1, True))
    booker.record_reply(_reply(3, False))
    assert [r.version for r in _resend(booker)] == [3]
    assert etrm.deliver() == [3]


def test_other_reasons_not_to_send_it(booker, etrm):
    with pytest.raises(ValueError, match="no such trade"):
        _resend(booker)
    booker.book([TICKET])
    with pytest.raises(ValueError, match="already waiting to be sent"):
        _resend(booker)
    _refuse_all(booker, etrm, TICKET)
    with pytest.raises(ValueError, match="reason is required"):
        booker.resend(TRADE, user_id="support1", reason=" ")
    failed = replace(booker.get(TRADE), version=2, status=FAILED, reply_status="", delivery_status="")
    with pytest.raises(ValueError, match="Version 2 could not be booked here"):
        to_resend([booker.get(TRADE), failed])
