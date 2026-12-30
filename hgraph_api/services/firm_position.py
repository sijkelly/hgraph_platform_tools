"""Takes in the firm's position in exchange contracts, and its limits, and gives them to the order engine."""

import logging
from datetime import datetime, timezone

from hgraph_oms.booking import TradeBooker
from hgraph_oms.engine import OrderEngine
from hgraph_oms.etrm import load_etrm_mapping
from hgraph_oms.firm_position import (
    FirmLimitsStore,
    FirmPositionStore,
    contracts_by_name,
    firm_limits,
    held_elsewhere,
    parse_position_report,
)
from hgraph_oms.products import ProductSpec

__all__ = ("FirmPositionFeed", "FirmLimitsFeed")

logger = logging.getLogger(__name__)


def _contracts(
    products: tuple[ProductSpec, ...], mapping_file: str, setting: str
) -> dict[tuple[str, bool], ProductSpec]:
    try:
        return contracts_by_name(products, load_etrm_mapping(mapping_file).futures if mapping_file else None)
    except ValueError as exc:
        raise RuntimeError(f"{setting} cannot be used: {exc}") from exc


class FirmPositionFeed:
    """Works out what the firm holds elsewhere from each report.

    :param mapping_file: The customer's ETRM names.  Empty: the ETRM reports by exchange and contract code.
    :raises RuntimeError: If the names cannot be used to tell the contracts apart.
    """

    def __init__(self, engine: OrderEngine, booker: TradeBooker, store: FirmPositionStore, mapping_file: str = ""):
        self._engine = engine
        self._booker = booker
        self._store = store
        self._contracts = _contracts(booker.products, mapping_file, "FIRM_POSITION_KAFKA_TOPIC")

    def restore(self) -> None:
        """Give the engine the last position received, if there is one."""
        if position := self._store.latest():
            self._engine.set_firm_position(position)

    def handle(self, raw: bytes | str | None) -> None:
        """Use one report.  One that cannot be read, or is not newer than the last, changes nothing.

        :raises Exception: Whatever a store or the engine raises; the message must then be read again.
        """
        try:
            report = parse_position_report(raw, now=datetime.now(timezone.utc))
        except ValueError as exc:
            logger.error("The firm's position could not be read, so the last one still counts: %s", exc)
            return
        last = self._store.latest()
        if last is not None and report.as_of <= last.as_of:
            return
        orders = {order.order_id: order.details for order in self._engine.orders()}
        booked = [(orders[order_id], quantity) for order_id, quantity in self._booker.held_by_etrm(report.as_of)]
        position, unknown = held_elsewhere(report, self._contracts, booked)
        if unknown:
            logger.info("Not counted, as they are not traded here: %s", ", ".join(unknown))
        self._store.save(position)
        self._engine.set_firm_position(position)


class FirmLimitsFeed:
    """Replaces the limits in the product list with the firm's own.

    :param mapping_file: As for :class:`FirmPositionFeed`.
    :raises RuntimeError: Likewise.
    """

    def __init__(
        self, engine: OrderEngine, products: tuple[ProductSpec, ...], store: FirmLimitsStore, mapping_file: str = ""
    ):
        self._engine = engine
        self._store = store
        self._contracts = _contracts(products, mapping_file, "FIRM_LIMITS_KAFKA_TOPIC")

    def restore(self) -> None:
        """Give the engine the last limits received, if there are any."""
        if limits := self._store.latest():
            self._engine.set_firm_limits(limits)

    def handle(self, raw: bytes | str | None) -> None:
        """Use one message.  One that cannot be read, or is not newer than the last, changes nothing.

        :raises Exception: Whatever the store or the engine raises; the message must then be read again.
        """
        try:
            limits, unknown = firm_limits(raw, self._contracts, now=datetime.now(timezone.utc))
        except ValueError as exc:
            logger.error("The firm's position limits could not be read, so the last ones still apply: %s", exc)
            return
        last = self._store.latest()
        if last is not None and limits.as_of <= last.as_of:
            return
        if unknown:
            logger.info("Limits not used, as these are not traded here: %s", ", ".join(unknown))
        self._store.save(limits)
        self._engine.set_firm_limits(limits)
