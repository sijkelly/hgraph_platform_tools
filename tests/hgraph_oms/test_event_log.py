"""Tests for replaying the order event log."""

from hgraph_oms.event_log import replay
from hgraph_oms.model import AcceptOrder, FillOrder, NewOrder, OrderDetails, OrderStatus


def test_a_fill_logged_before_todays_rules_still_replays():
    """Old logs hold fills by whoever entered the order, and at prices worse than its limit."""
    details = OrderDetails(instrument="Henry Hub Natural Gas", side="Buy", quantity=100.0, price=3.0)
    messages = (
        NewOrder(order_id="O1", user_id="trader1", details=details),
        AcceptOrder(order_id="O1", user_id="trader1"),
        FillOrder(order_id="O1", user_id="trader1", fill_id="F1", quantity=100.0, price=300.0),
    )
    order = replay((message, True, "", None) for message in messages)["O1"]
    assert (order.status, order.entered_by) == (OrderStatus.FILLED, ("trader1",))
