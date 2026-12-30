"""The price request store: every change allowed only from the right status, and a quote used only once."""

from datetime import datetime, timedelta, timezone

import pytest

from hgraph_oms.price_requests import (
    ASKED,
    DECLINED,
    ORDERED,
    QUOTED,
    WITHDRAWN,
    PriceRequestStore,
    why_not_orderable,
)

_TERMS = {"instrument": "Henry Hub Natural Gas", "side": "Buy", "quantity": "10000"}


@pytest.fixture()
def store(oms_db):
    return PriceRequestStore(oms_db)


def _quoted(store, *, price="3.45", valid_minutes=5):
    asked = store.ask(_TERMS, asked_by="sales1", note="needs it by noon")
    return store.quote(asked.request_id, price=price, valid_minutes=valid_minutes, quoted_by="trader1")


def test_a_request_is_asked_quoted_and_ordered(store):
    asked = store.ask(_TERMS, asked_by="sales1", note="needs it by noon")
    assert store.get(asked.request_id) == asked
    assert (asked.status, asked.fields, asked.price) == (ASKED, _TERMS, "")

    quoted = store.quote(asked.request_id, price="3.45", valid_minutes=5, quoted_by="trader1")
    assert (quoted.status, quoted.price, quoted.quoted_by) == (QUOTED, "3.45", "trader1")

    ordered = store.order(asked.request_id, price="3.45", order_id="ORD-1", ordered_by="sales1")
    assert (ordered.status, ordered.order_id, ordered.closed_by) == (ORDERED, "ORD-1", "sales1")


def test_requests_are_listed_newest_first_and_by_status(store):
    first, second = _quoted(store), store.ask(_TERMS, asked_by="sales2")
    assert [r.request_id for r in store.requests()] == [second.request_id, first.request_id]
    assert store.requests(status=ASKED) == [second]


def test_a_quote_is_used_only_once(store):
    request_id = _quoted(store).request_id
    assert store.order(request_id, price="3.45", order_id="ORD-1", ordered_by="sales1")
    assert store.order(request_id, price="3.45", order_id="ORD-2", ordered_by="sales2") is None
    assert store.get(request_id).order_id == "ORD-1"


def test_a_changed_or_expired_quote_cannot_be_ordered(store):
    request_id = _quoted(store).request_id
    store.quote(request_id, price="3.50", valid_minutes=5, quoted_by="trader1")
    assert store.order(request_id, price="3.45", order_id="ORD-1", ordered_by="sales1") is None

    lapsed = _quoted(store, valid_minutes=0)
    assert store.order(lapsed.request_id, price="3.45", order_id="ORD-2", ordered_by="sales1") is None
    # A trader can price it again
    assert store.quote(lapsed.request_id, price="3.6", valid_minutes=5, quoted_by="trader1").price == "3.6"


def test_an_order_that_could_not_be_submitted_gives_the_quote_back(store):
    quoted = _quoted(store)
    store.order(quoted.request_id, price="3.45", order_id="ORD-1", ordered_by="sales1")
    assert store.undo_order(quoted.request_id, order_id="ORD-OTHER") is None
    assert store.undo_order(quoted.request_id, order_id="ORD-1") == quoted


def test_asking_again_gives_up_the_quote(store):
    quoted = _quoted(store)
    again = store.ask_again(quoted.request_id, asked_by="sales2")
    assert (again.status, again.asked_by, again.price, again.valid_until, again.quoted_by) == (
        ASKED,
        "sales2",
        "",
        "",
        "",
    )
    assert store.ask_again(quoted.request_id, asked_by="sales1") is None  # already asked
    assert store.order(quoted.request_id, price="3.45", order_id="ORD-1", ordered_by="sales1") is None


@pytest.mark.parametrize("status", [DECLINED, WITHDRAWN])
def test_a_closed_request_stays_closed(store, status):
    request_id = _quoted(store).request_id
    closed = store.close(request_id, status, closed_by="someone", reason="too small")
    assert (closed.status, closed.reason) == (status, "too small")

    assert store.quote(request_id, price="3.5", valid_minutes=5, quoted_by="trader1") is None
    assert store.order(request_id, price="3.45", order_id="ORD-1", ordered_by="sales1") is None
    assert store.close(request_id, DECLINED, closed_by="someone") is None
    assert store.get(request_id) == closed


def test_a_request_is_not_closed_as_ordered(store):
    with pytest.raises(ValueError, match="only be closed as"):
        store.close(_quoted(store).request_id, ORDERED, closed_by="sales1")


def test_why_not_orderable_says_what_is_wrong(store):
    asked = store.ask(_TERMS, asked_by="sales1")
    quoted = _quoted(store)
    later = datetime.now(timezone.utc) + timedelta(minutes=6)
    assert "not been priced" in why_not_orderable(asked, price="3.45")
    assert why_not_orderable(quoted, price="3.45") == ""
    assert "changed the price to 3.45" in why_not_orderable(quoted, price="3.40")
    assert "expired" in why_not_orderable(quoted, price="3.45", now=later)
    closed = store.close(quoted.request_id, WITHDRAWN, closed_by="sales1")
    assert "already withdrawn" in why_not_orderable(closed, price="3.45")
