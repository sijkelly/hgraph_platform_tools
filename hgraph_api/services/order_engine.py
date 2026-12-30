"""
The API's connection to the order engine.

Owns the single :class:`~hgraph_oms.engine.OrderEngine` for an app, converts
between the API's string fields and the engine's order model, and refreshes
the engine's credit and entitlement inputs from their stores before a message
that depends on them is submitted.
"""

import logging
import math
import os
import threading
import uuid
from dataclasses import asdict, replace
from datetime import date, datetime, timezone
from functools import partial
from typing import Any, Iterable, Mapping

from fastapi import FastAPI

from hg_oap.credit.credit_limit import CreditLimit, CreditLimitType, CreditStatus

from hgraph_api.config import api_config
from hgraph_api.schemas.orders import StripMonthField
from hgraph_api.services.credit_email import credit_email_sender, email_settings
from hgraph_api.services.credit_rules import credit_rules_from_settings
from hgraph_api.services.firm_position import FirmLimitsFeed, FirmPositionFeed
from hgraph_api.services.trade_delivery import (
    firm_limits_topic,
    firm_position_topic,
    trade_destination,
    trade_reply_topic,
)
from hgraph_oms.booking import BOOKED, PENDING, TradeBooker, TradeBooking
from hgraph_oms.credit_messages import CREDIT_OFFICER, CREDIT_SYSTEM, CreditMessageStore
from hgraph_oms.delivery import CreditMessagePublisher, TradePublisher, TradeSender, kafka_trade_sender
from hgraph_oms.engine import OrderEngine
from hgraph_oms.exposure import CreditRules, with_market_rates
from hgraph_oms.firm_position import FirmLimitsStore, FirmPositionStore
from hgraph_oms.market_rates import MarketRateStore
from hgraph_oms.position_limits import with_firm_limits
from hgraph_oms.products import ProductSpec, find_product, products_from_settings
from hgraph_oms.settings import database_target, tenant_id
from hgraph_oms.strips import with_months
from hgraph_oms.topic_listener import TopicListener, kafka_topic_receiver
from hgraph_oms.trade_replies import TradeReplyListener
from hgraph_oms.model import (
    CreditExtension,
    CreditPosition,
    FirmLimits,
    FirmPosition,
    OrderDetails,
    OrderSnapshot,
    StripMonth,
)

__all__ = (
    "ORDER_EVENTS_DB",
    "TRADE_BOOKINGS_DB",
    "MARKET_RATES_DB",
    "SETTINGS_LOG_DB",
    "CREDIT_MESSAGES_DB",
    "FIRM_POSITION_DB",
    "order_db_target",
    "get_order_engine",
    "get_trade_booker",
    "products_in_use",
    "products_with_limits",
    "firm_reports",
    "market_rate_store",
    "check_credit_message_settings",
    "stop_order_engine",
    "stop_engine_without_lock",
    "new_order_id",
    "parse_number",
    "format_number",
    "details_from_fields",
    "strip_from_fields",
    "order_to_dict",
    "booking_to_dict",
    "orders_to_dicts",
    "in_force",
    "governing_limit",
    "credit_position",
    "credit_rules_in_use",
    "sync_credit",
    "sync_market_rates",
    "sync_permissions",
)

logger = logging.getLogger(__name__)

ORDER_EVENTS_DB = "order_events.db"
TRADE_BOOKINGS_DB = "trade_bookings.db"
CREDIT_MESSAGES_DB = "credit_messages.db"
MARKET_RATES_DB = "market_rates.db"
SETTINGS_LOG_DB = "settings_changes.db"
FIRM_POSITION_DB = "firm_position.db"

_engine_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Engine lifecycle
# ---------------------------------------------------------------------------


def _setting(name: str, default: str = "") -> str:
    """Read a setting from the environment now, falling back to the value loaded at import."""
    return os.getenv(name) or api_config.get(name) or default


def order_db_target(app: FastAPI | None, db_dir: str, filename: str) -> str:
    """Return where one of the API's stores keeps its data.

    With ``DATABASE_URL`` set (or ``app.state.database_url``) every store uses that PostgreSQL
    database, in the tenant's own schema if there is one; otherwise each has its own SQLite
    file in ``db_dir``.
    """
    state = app.state if app is not None else None
    return database_target(
        os.path.join(db_dir, filename),
        database_url=getattr(state, "database_url", None),
        schema=getattr(state, "database_schema", None),
    )


def _trade_publisher(app: FastAPI, booker: TradeBooker) -> TradePublisher | None:
    """Build the publisher that delivers booked trades, or ``None`` if they are not sent anywhere.

    ``app.state.trade_sender`` replaces the Kafka sender, e.g. in tests.
    """
    destination = trade_destination(getattr(app.state, "trade_sender", None))
    if destination is None:
        return None
    return TradePublisher(booker, *destination, replies_follow=bool(trade_reply_topic()))


def _reply_listener(app: FastAPI, booker: TradeBooker) -> TradeReplyListener | None:
    """Build the listener for the ETRM's answers, or ``None`` if it does not send any.

    ``app.state.trade_reply_receiver`` replaces the connection to Kafka, e.g. in tests.
    """
    topic = trade_reply_topic()
    if not topic:
        return None
    connect = getattr(app.state, "trade_reply_receiver", None) or _kafka_topic(topic, "trade-replies")
    return TradeReplyListener(booker.record_reply, connect)


def _kafka_topic(topic: str, reader: str) -> partial:
    # A group of our own: sharing one with another reader, or another customer, would split the messages between us
    group = "-".join(filter(None, (_setting("KAFKA_CONSUMER_GROUP", "hgraph_platform"), tenant_id(), reader)))
    return partial(kafka_topic_receiver, topic, group, _setting("KAFKA_BOOTSTRAP_SERVERS") or None)


def _firm_position_feed(
    app: FastAPI, engine: OrderEngine, booker: TradeBooker, db_dir: str
) -> tuple[FirmPositionFeed, TopicListener] | None:
    """Build what takes in the firm's position, or ``None`` if it is not reported.

    ``app.state.firm_position_receiver`` replaces the connection to Kafka, e.g. in tests.
    """
    topic = firm_position_topic()
    if not topic:
        return None
    store = FirmPositionStore(order_db_target(app, db_dir, FIRM_POSITION_DB))
    feed = FirmPositionFeed(engine, booker, store, _setting("ETRM_MAPPING_FILE"))
    connect = getattr(app.state, "firm_position_receiver", None) or _kafka_topic(topic, "firm-position")
    return feed, TopicListener("The firm's position", feed.handle, connect)


def _firm_limits_feed(
    app: FastAPI, engine: OrderEngine, products: tuple[ProductSpec, ...], db_dir: str
) -> tuple[FirmLimitsFeed, TopicListener] | None:
    """The same for the firm's position limits, with ``app.state.firm_limits_receiver``."""
    topic = firm_limits_topic()
    if not topic:
        return None
    store = FirmLimitsStore(order_db_target(app, db_dir, FIRM_POSITION_DB))
    feed = FirmLimitsFeed(engine, products, store, _setting("ETRM_MAPPING_FILE"))
    connect = getattr(app.state, "firm_limits_receiver", None) or _kafka_topic(topic, "firm-limits")
    return feed, TopicListener("The firm's position limits", feed.handle, connect)


def check_credit_message_settings(rules: CreditRules) -> None:
    """Check that messages about credit have somewhere to go.

    :raises RuntimeError: If overrides or extensions are on with no topic for the credit system, or the
        credit officer's address is set without a mail server.
    """
    if (rules.override_approvals or rules.limit_extensions) and not _setting("CREDIT_SYSTEM_KAFKA_TOPIC"):
        raise RuntimeError(
            "CREDIT_OVERRIDE_APPROVALS and CREDIT_LIMIT_EXTENSIONS need CREDIT_SYSTEM_KAFKA_TOPIC: "
            "the credit system is told of every override and extension"
        )
    if _setting("CREDIT_OFFICER_EMAIL"):
        email_settings()


def _credit_publishers(app: FastAPI, store: CreditMessageStore) -> list[CreditMessagePublisher]:
    """Build the publishers for the credit system and the credit officer, for those that are configured.

    They run even when overrides and extensions are off, so that messages still waiting go out.
    ``app.state.credit_sender`` and ``app.state.credit_email_sender`` replace Kafka and SMTP.
    """
    publishers = []
    if topic := _setting("CREDIT_SYSTEM_KAFKA_TOPIC"):
        sender: TradeSender = getattr(app.state, "credit_sender", None) or kafka_trade_sender(
            _setting("KAFKA_BOOTSTRAP_SERVERS") or None
        )
        publishers.append(CreditMessagePublisher(store, CREDIT_SYSTEM, topic, sender))
    if addresses := _setting("CREDIT_OFFICER_EMAIL"):
        email: TradeSender = getattr(app.state, "credit_email_sender", None) or credit_email_sender(email_settings())
        publishers.append(CreditMessagePublisher(store, CREDIT_OFFICER, addresses, email))
    return publishers


def _background(app: FastAPI) -> list[TradePublisher | TopicListener | CreditMessagePublisher]:
    """Everything that sends or receives messages beside the app's order engine."""
    trades = [
        getattr(app.state, name, None)
        for name in ("trade_publisher", "trade_reply_listener", "firm_position_listener", "firm_limits_listener")
    ]
    return [part for part in trades if part is not None] + getattr(app.state, "credit_publishers", [])


def get_order_engine(app: FastAPI) -> OrderEngine:
    """Return the app's running order engine, starting it if it is not running.

    The server calls this as it starts, not :func:`~hgraph_api.app.create_app`, so that ``app.state.db_dir`` and
    ``app.state.enforce_entitlements`` can be set after the app is created.
    """
    with _engine_lock:
        engine: OrderEngine | None = getattr(app.state, "order_engine", None)
        if engine is not None and engine.is_running:
            return engine
        if engine is not None:
            logger.error("Order engine was not running; restarting it")
            engine.stop()
            for old in _background(app):
                old.stop()

        db_dir = getattr(app.state, "db_dir", ".")
        rules = getattr(app.state, "credit_rules", None) or credit_rules_from_settings()
        # Every fill is booked as a trade; TRADE_OUTPUT_DIR overrides where the trade files go
        booker = TradeBooker(
            order_db_target(app, db_dir, TRADE_BOOKINGS_DB),
            _setting("TRADE_OUTPUT_DIR", os.path.join(db_dir, "booked_trades")),
            internal_party=_setting("INTERNAL_PARTY_ID", "INTERNAL"),
            products=rules.products,
        )
        # ...and, if there is somewhere to send them, delivered from a background thread
        publisher = _trade_publisher(app, booker)
        reply_listener = _reply_listener(app, booker)

        def trade_sink(tickets) -> None:
            booker.book(tickets)
            if publisher is not None:
                publisher.notify()

        check_credit_message_settings(rules)
        credit_messages = CreditMessageStore(
            order_db_target(app, db_dir, CREDIT_MESSAGES_DB),
            rules,
            email_officer=bool(_setting("CREDIT_OFFICER_EMAIL")),
        )
        credit_publishers = _credit_publishers(app, credit_messages)

        def credit_sink(notices) -> None:
            credit_messages.add(notices)
            for credit_publisher in credit_publishers:
                credit_publisher.notify()

        engine = OrderEngine(
            order_db_target(app, db_dir, ORDER_EVENTS_DB),
            enforce_entitlements=bool(getattr(app.state, "enforce_entitlements", True)),
            allow_self_fill=bool(getattr(app.state, "allow_self_fill", False)),
            credit_rules=rules,
            trade_sink=trade_sink,
            credit_sink=credit_sink,
        )
        firm = _firm_position_feed(app, engine, booker, db_dir)
        limits = _firm_limits_feed(app, engine, rules.products, db_dir)
        engine.start()
        for feed in (firm, limits):
            if feed is not None:
                feed[0].restore()
                feed[1].start()
        if publisher is not None:
            publisher.start()
        if reply_listener is not None:
            reply_listener.start()
        for credit_publisher in credit_publishers:
            credit_publisher.start()
        app.state.credit_messages = credit_messages
        app.state.credit_publishers = credit_publishers
        app.state.order_engine = engine
        app.state.trade_booker = booker
        app.state.trade_publisher = publisher
        app.state.trade_reply_listener = reply_listener
        app.state.firm_position_listener = firm[1] if firm is not None else None
        app.state.firm_limits_listener = limits[1] if limits is not None else None
        return engine


def products_in_use(app: FastAPI) -> tuple[ProductSpec, ...]:
    """Return the products this deployment trades."""
    rules: CreditRules | None = getattr(app.state, "credit_rules", None)
    return rules.products if rules is not None else products_from_settings()


def products_with_limits(app: FastAPI) -> tuple[ProductSpec, ...]:
    """Return the same with the position limits in force, which can be the firm's."""
    products = products_in_use(app)
    return with_firm_limits(products, firm_reports(app)[1]) if firm_limits_topic() else products


def firm_reports(app: FastAPI) -> tuple[FirmPosition | None, FirmLimits | None]:
    """Return what the firm holds elsewhere and its limits, each as last reported if this deployment takes it in."""
    db = order_db_target(app, getattr(app.state, "db_dir", "."), FIRM_POSITION_DB)
    position = FirmPositionStore(db).latest() if firm_position_topic() else None
    return position, FirmLimitsStore(db).latest() if firm_limits_topic() else None


def get_trade_booker(app: FastAPI) -> TradeBooker:
    """Return the booker attached to the app's order engine, starting the engine if needed."""
    get_order_engine(app)
    return app.state.trade_booker


def stop_engine_without_lock(app: FastAPI) -> None:
    """Stop the order engine if it is no longer the only one that can write to its database.

    PostgreSQL drops the engine's lock when it restarts, and a second engine could then start beside this
    one.  Everything the engine knows is in the event log, so starting it again loses nothing.
    """
    engine: OrderEngine | None = getattr(app.state, "order_engine", None)
    if engine is not None and engine.is_running and not engine.holds_lock():
        logger.error("The order engine lost its lock on the database; stopping it so that it starts again with one")
        engine.stop()


def stop_order_engine(app: FastAPI) -> None:
    """Stop the app's order engine if it was started."""
    with _engine_lock:
        engine: OrderEngine | None = getattr(app.state, "order_engine", None)
        background = _background(app)
        app.state.order_engine = None
        app.state.trade_publisher = None
        app.state.trade_reply_listener = None
        app.state.firm_position_listener = None
        app.state.firm_limits_listener = None
        app.state.credit_publishers = []
    if engine is not None:
        engine.stop()
    for part in background:
        part.stop()


# ---------------------------------------------------------------------------
# Conversion between API fields and the order model
# ---------------------------------------------------------------------------


def new_order_id() -> str:
    return f"ORD-{uuid.uuid4().hex[:8].upper()}"


def parse_number(text: str, field: str) -> float:
    """Parse a numeric API field such as ``"50,000"``.

    :raises ValueError: If the text is empty or not a finite number.
    """
    cleaned = text.replace(",", "").strip()
    if not cleaned:
        raise ValueError(f"{field} must not be empty")
    try:
        value = float(cleaned)
    except ValueError:
        raise ValueError(f"{field} must be a number") from None
    if not math.isfinite(value):
        raise ValueError(f"{field} must be a number")
    return value


def format_number(value: float | None) -> str:
    """Format a number for the API: ``50000.0`` becomes ``"50000"``; ``None`` becomes ``""``."""
    return "" if value is None else format(value, ".15g")


def details_from_fields(
    *,
    instrument: str,
    side: str,
    quantity: str,
    unit: str = "",
    price: str = "",
    counterparty: str = "",
    delivery_period: str = "",
    order_type: str = "Limit",
    portfolio: str = "",
    book: str = "",
    option_type: str = "",
    strike: str = "",
) -> OrderDetails:
    """Build :class:`OrderDetails` from the API's string fields.

    A limit order must carry a price and a market order must not.

    :raises ValueError: If a number cannot be parsed or the price does not fit the order type.
    """
    has_price = bool(price.strip())
    if order_type == "Market":
        if has_price:
            raise ValueError("A Market order must not have a price")
    elif order_type == "Limit":
        if not has_price:
            raise ValueError("A Limit order needs a price")
    else:
        raise ValueError("Order type must be 'Limit' or 'Market'")

    return OrderDetails(
        instrument=instrument,
        side=side,
        quantity=parse_number(quantity, "Quantity"),
        unit=unit,
        price=parse_number(price, "Price") if has_price else None,
        counterparty=counterparty,
        delivery_period=delivery_period,
        portfolio=portfolio,
        book=book,
        option_type=option_type,
        strike=parse_number(strike, "Strike") if strike.strip() else None,
    )


def strip_from_fields(
    rows: Iterable[StripMonthField], fields: Mapping[str, str], products: Iterable[ProductSpec]
) -> OrderDetails:
    """Build an order whose volume, and perhaps price, varies by month.

    :param fields: The rest of the order, as :func:`details_from_fields` takes it.
    :raises ValueError: If a field is wrong, or is given both for the order and by month.
    """
    months = tuple(
        StripMonth(
            month=row.month.strip(),
            quantity=parse_number(row.quantity, f"The quantity for {row.month}"),
            price=parse_number(row.price, f"The price for {row.month}") if row.price.strip() else None,
        )
        for row in rows
    )
    if fields["quantity"].strip():
        raise ValueError("Give the quantity by month or for the whole order, not both")
    # Both are worked out from the months, so what stands in for them here is not used
    fields = {**fields, "quantity": "1"}
    if any(month.price is not None for month in months):
        if fields["price"].strip():
            raise ValueError("Give the price by month or for the whole order, not both")
        fields["price"] = "1"
    details = details_from_fields(**fields)
    return with_months(details, months, find_product(details.instrument, products))


def _extension_to_dict(extension: CreditExtension | None) -> dict[str, Any] | None:
    if extension is None:
        return None
    return {
        **asdict(extension.terms),
        "status": extension.status.value,
        "requested_by": extension.requested_by,
        "reason": extension.reason,
        "requested_at": extension.requested_at.isoformat() if extension.requested_at else "",
        "decided_by": extension.decided_by,
        "decision_reason": extension.decision_reason,
        "decided_at": extension.decided_at.isoformat() if extension.decided_at else "",
    }


def order_to_dict(order: OrderSnapshot) -> dict[str, Any]:
    """Convert an order snapshot to the API's order representation."""
    details = order.details
    return {
        "order_id": order.order_id,
        "instrument": details.instrument,
        "side": details.side,
        "quantity": format_number(details.quantity),
        "unit": details.unit,
        "price": format_number(details.price),
        "counterparty": details.counterparty,
        "delivery_period": details.delivery_period,
        "order_type": details.order_type,
        "portfolio": details.portfolio,
        "book": details.book,
        "months": [
            {"month": m.month, "quantity": format_number(m.quantity), "price": format_number(m.price)}
            for m in details.months
        ],
        "option_type": details.option_type,
        "strike": format_number(details.strike),
        "status": order.status.value,
        "filled_quantity": format_number(order.filled_quantity) if order.filled_quantity else "",
        "average_price": format_number(order.average_price),
        "reason": order.reason,
        "credit_hold": order.credit_hold,
        "credit_approvals": [
            {
                "approval": a.approval,
                "user_id": a.user_id,
                "reason": a.reason,
                "approved_at": a.at.isoformat() if a.at else "",
            }
            for a in order.credit_approvals
        ],
        "credit_override": order.credit_override,
        "credit_extension": _extension_to_dict(order.credit_extension),
        "version": order.version,
        "created_by": order.created_by,
        "entered_by": list(order.entered_by),
        "updated_by": order.updated_by,
        "created_at": order.created_at.isoformat() if order.created_at else "",
        "updated_at": order.updated_at.isoformat() if order.updated_at else "",
    }


def booking_to_dict(booking: TradeBooking, *, delivery_enabled: bool = False) -> dict[str, Any]:
    """Convert a trade booking record to the API's representation.

    :param delivery_enabled: Whether booked trades are being delivered downstream; a booked trade
        not yet attempted then shows as ``Pending`` rather than blank.
    """
    delivery_status = booking.delivery_status
    if not delivery_status and delivery_enabled and booking.status == BOOKED:
        delivery_status = PENDING
    return {
        "trade_id": booking.trade_id,
        "order_id": booking.order_id,
        "fill_id": booking.fill_id,
        "quantity": format_number(booking.quantity),
        "price": format_number(booking.price),
        "portfolio": booking.portfolio or "",
        "book": booking.book or "",
        "executed_at": booking.executed_at,
        "status": booking.status,
        "detail": booking.detail,
        "updated_at": booking.updated_at,
        "version": booking.version,
        "cancelled": booking.cancelled,
        "changed_by": booking.changed_by,
        "change_reason": booking.change_reason,
        "delivery_status": delivery_status,
        "delivery_attempts": booking.delivery_attempts,
        "delivery_detail": booking.delivery_detail,
        "delivery_updated_at": booking.delivery_updated_at,
        "reply_status": booking.reply_status,
        "deal_number": booking.deal_number,
        "reply_detail": booking.reply_detail,
        "reply_updated_at": booking.reply_updated_at,
    }


def orders_to_dicts(engine: OrderEngine, *, limit: int = 500) -> list[dict[str, Any]]:
    """Return the engine's orders in API form, most recent first."""
    orders = sorted(engine.orders(), key=lambda o: (o.created_at is not None, o.created_at), reverse=True)
    return [order_to_dict(o) for o in orders[:limit]]


# ---------------------------------------------------------------------------
# Engine inputs from the stores
# ---------------------------------------------------------------------------


# Orders book as bilateral swaps, so these are the limits that apply to them, widest first.  Cleared,
# Intraday and Settlement limits cover other risks and never let an order through.
_APPLICABLE_LIMITS = (CreditLimitType.TOTAL, CreditLimitType.BILATERAL)


def in_force(limit: CreditLimit, today: date) -> bool:
    return (
        limit.status is CreditStatus.ACTIVE
        and (limit.effective_date is None or limit.effective_date <= today)
        and (limit.expiry_date is None or limit.expiry_date >= today)
    )


def governing_limit(limits: Iterable[CreditLimit], today: date) -> CreditLimit | None:
    """Return the limit an order is checked against, or ``None`` if there is none.

    Every applicable limit must be in force, so one that is not governs and gets the order refused.
    Otherwise the amount is the Total limit if there is one, because the credit system reports one
    utilisation for the whole counterparty.
    """
    by_type = {limit.limit_type: limit for limit in limits}
    applicable = [by_type[t] for t in _APPLICABLE_LIMITS if t in by_type]
    lapsed = [limit for limit in applicable if not in_force(limit, today)]
    return next(iter(lapsed + applicable), None)


def _utilized_as_of(counterparty: str, text: str | None, now: datetime) -> datetime | None:
    """Return the time a utilisation covers, or ``None`` if it does not say or cannot be believed."""
    try:
        as_of = datetime.fromisoformat(text) if text else None
    except ValueError:
        as_of = None
    if as_of is not None and as_of.tzinfo is None:
        as_of = as_of.replace(tzinfo=timezone.utc)
    if as_of is None or as_of > now:
        logger.warning(
            "Credit utilization for %s has no usable as-of time (%r): counting all fills", counterparty, text
        )
        return None
    return as_of


def market_rate_store(app: FastAPI) -> MarketRateStore:
    """Return the store of prices and rates set while running."""
    return MarketRateStore(order_db_target(app, app.state.db_dir, MARKET_RATES_DB))


def credit_rules_in_use(app: FastAPI) -> CreditRules:
    """Return the deployment's credit rules with the prices and rates set while running put first."""
    return with_market_rates(app.state.credit_rules, market_rate_store(app).current())


def sync_credit(engine: OrderEngine, credit_db: str, party_db: str, counterparty: str) -> None:
    """Publish the counterparty's current credit position from the credit store to the engine.

    Call this before submitting a message that is credit checked.  The position and the
    message travel through the same queue in order, so the check sees this position.

    :raises Exception: Whatever the stores raise; the caller must fail closed.
    """
    position = credit_position(credit_db, party_db, counterparty)
    if position is None:
        engine.clear_credit(counterparty)
        return
    engine.set_credit(position)
    if position.limit_amount and position.utilized_currency == position.currency:
        used = 100 * position.utilized_amount / position.limit_amount
        if used >= 90:
            logger.warning("High credit utilization for %s: %.1f%%", counterparty, used)


def credit_position(credit_db: str, party_db: str, counterparty: str) -> CreditPosition | None:
    """Return the counterparty's current credit position from the credit store.

    One that has no limit but is in the party store has a position with no limit; one that is in neither
    store has none.
    """
    from hgraph_static_admin import credit_store, party_store

    credit_store.init_credit_db(credit_db)
    now = datetime.now(timezone.utc)
    limits = credit_store.get_credit_limits_for_counterparty(credit_db, counterparty)
    limit = governing_limit(limits, now.date())
    if limit is None:
        party_store.init_party_db(party_db)
        if limits or party_store.get_legal_entity(party_db, counterparty) is not None:
            return CreditPosition(counterparty=counterparty, limit_amount=None)
        return None

    position = CreditPosition(
        counterparty=counterparty,
        limit_amount=limit.limit_amount,
        currency=limit.limit_currency.upper(),
        status=limit.status.value,
        effective_date=limit.effective_date,
        expiry_date=limit.expiry_date,
    )
    # With no report yet nothing is utilised, and all our own fills count
    utilization = credit_store.get_credit_utilization(credit_db, counterparty)
    if utilization is not None:
        position = replace(
            position,
            utilized_amount=utilization.utilized_amount,
            utilized_currency=utilization.utilization_currency.upper(),
            utilized_as_of=_utilized_as_of(counterparty, utilization.as_of_timestamp, now),
        )
    return position


def sync_market_rates(engine: OrderEngine, rates_db: str) -> None:
    """Publish the reference prices and exchange rates set with ``hgraph-tools prices`` to the engine.

    :raises Exception: Whatever the store raises; the caller must fail closed.
    """
    engine.set_market_rates(MarketRateStore(rates_db).current())


def sync_permissions(engine: OrderEngine, user_id: str) -> None:
    """Publish the user's current entitlement actions to the engine.

    This happens whether or not entitlements are enforced: the engine always needs to know whether the
    user is an AI agent, and whether they may decide a credit override or limit extension.

    :raises Exception: Whatever the entitlements store raises; the caller must fail closed.
    """
    from hgraph_entitlements.checker import get_user_actions

    engine.set_permissions(user_id, get_user_actions(user_id))
