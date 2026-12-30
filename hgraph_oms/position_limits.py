"""
The desk's position in exchange contracts against its position limits (pure).

An exchange limits how much of a contract one firm may hold, long or short: in one contract month, in the
month about to expire, and in all months together.  The product list gives the limits the desk may use here, or the firm sends them.
The check counts every trade made on this platform and every open order, as if each order filled and none on
the other side did.  Trades made elsewhere count if the ETRM reports them (:mod:`hgraph_oms.firm_position`).
"""

from collections import defaultdict
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from typing import Iterable, Iterator
from zoneinfo import ZoneInfo

from hgraph_oms.model import FirmLimits, FirmPosition, OrderDetails, OrderSnapshot
from hgraph_oms.products import (
    ALL_MONTHS,
    SINGLE_MONTH,
    SPOT_MONTH,
    ProductSpec,
    check_still_trading,
    find_product,
    limited_with,
    months_in,
    priced_quantity,
)

__all__ = ("LimitUse", "ContractUse", "ListedPositions", "check_position_limits", "with_firm_limits")


def with_firm_limits(products: Iterable[ProductSpec], limits: FirmLimits | None) -> tuple[ProductSpec, ...]:
    """Return the products with the firm's position limits, and no others.

    A contract the firm gives no limit for has none, so orders for it are refused.  The days a spot month starts are
    the product list's unless the firm gives its own.
    """
    given = {contract.instrument: contract for contract in (limits.contracts if limits else ())}
    return tuple(
        (
            replace(
                product,
                position_limits=given[product.name].position_limits if product.name in given else (),
                spot_month_from=(product.name in given and given[product.name].spot_month_from)
                or product.spot_month_from,
            )
            if product.is_listed
            else product
        )
        for product in products
    )


@dataclass(frozen=True)
class _Series:
    """One contract: a future, or an option with its type and strike.  Trades in it net against each other."""

    product: ProductSpec
    month: str
    option_type: str = ""
    strike: float | None = None


@dataclass
class _Held:
    """Lots of a series, as lots of the contract that has the limits.

    Above zero is what gains when the price rises: a future bought, a call bought, or a put sold.
    """

    net: float = 0.0
    open_up: float = 0.0
    open_down: float = 0.0

    def add(self, other: "_Held", sign: int = 1) -> None:
        self.net += sign * other.net
        self.open_up += sign * other.open_up
        self.open_down += sign * other.open_down

    def most(self, up: bool, is_option: bool) -> float:
        """The most this can be, long (``up``) or short, whichever open orders fill.

        An option counts between nothing and its full size, as its delta is not known here.  So it is
        counted in full where it adds to the position, and never as an offset.
        """
        lots = self.net + self.open_up if up else self.open_down - self.net
        return max(lots, 0.0) if is_option else lots


def _series(details: OrderDetails, products: Iterable[ProductSpec]) -> _Series:
    """:raises ValueError: If the product or the contract month is not known."""
    product = find_product(details.instrument, products)
    return _Series(product, months_in(details.delivery_period)[0], details.option_type, details.strike)


def _ratio(unit: str, series: _Series, base: ProductSpec) -> float:
    """Return how many lots of ``base`` one ``unit`` of a series is."""
    size = priced_quantity(1.0, unit, series.month, series.product)
    return size / priced_quantity(1.0, "lots", series.month, base)


def _held(order: OrderSnapshot, series: _Series, base: ProductSpec) -> _Held:
    """Return what an order has filled and still has open.

    :raises ValueError: If its quantity cannot be put in lots of ``base``.
    """
    details = order.details
    ratio = _ratio(details.unit, series, base)
    is_up = (details.side == "Buy") != (series.option_type == "Put")
    filled = order.filled_quantity * ratio
    still_open = order.remaining_quantity * ratio if order.is_open else 0.0
    return _Held(
        net=filled if is_up else -filled,
        open_up=still_open if is_up else 0.0,
        open_down=0.0 if is_up else still_open,
    )


@dataclass(frozen=True, kw_only=True)
class LimitUse:
    """What counts towards a limit, in lots of the contract that has it.

    :param month: The contract month, or an empty string for all months together.
    :param net: Futures held, above zero when long.  Options are only in ``most_long`` and ``most_short``.
    :param most_long: The most the position could be long if every buy still open filled; below zero when short.
    :param limit: ``None`` if there is none for this month, or for all months.
    :param is_spot: Whether the limit is the one for the month about to expire.
    """

    month: str
    net: float
    most_long: float
    most_short: float
    limit: float | None
    is_spot: bool = False


@dataclass(frozen=True, kw_only=True)
class ContractUse:
    """One contract against its limits, in each month with a position or an open order, and in all of them."""

    instrument: str
    months: tuple[LimitUse, ...]
    all_months: LimitUse


@dataclass
class ListedPositions:
    """Running positions in exchange contracts, so that a check does not go through every order held.

    :param products: The product list.  Orders for a product that is not in it are left out.
    :param needs_firm: Whether nothing can be checked until the firm's position is known.
    :param needs_limits: Whether the firm has yet to send its limits, so that nothing can be checked.
    """

    products: tuple[ProductSpec, ...]
    needs_firm: bool = False
    needs_limits: bool = False
    _elsewhere: dict[str, dict[_Series, _Held]] | None = None
    _by_base: dict[str, dict[_Series, _Held]] = field(default_factory=lambda: defaultdict(dict))
    _by_order: dict[str, tuple[str, _Series, _Held]] = field(default_factory=dict)

    @property
    def is_known(self) -> bool:
        return self._elsewhere is not None or not self.needs_firm

    def set_firm(self, firm: FirmPosition) -> None:
        """Count what the firm holds beyond the orders here, in place of what was reported before."""
        found: dict[str, dict[_Series, _Held]] = defaultdict(dict)
        for row in firm.elsewhere:
            try:
                product = find_product(row.instrument, self.products)
                series = _Series(product, row.month, row.option_type, row.strike)
                base = limited_with(product, self.products)
                if base is None:
                    continue
                lots = row.lots * _ratio("lots", series, base)
            except ValueError:
                continue  # no longer in the product list
            found[base.name].setdefault(series, _Held()).net += -lots if row.option_type == "Put" else lots
        self._elsewhere = found

    def update(self, order: OrderSnapshot) -> None:
        """Record an order as it now stands.  One held for credit does not count until it is accepted."""
        if known := self._by_order.pop(order.order_id, None):
            base_name, series, held = known
            self._by_base[base_name][series].add(held, -1)
        if order.is_held or not (order.is_open or order.filled_quantity):
            return
        try:
            series = _series(order.details, self.products)
            base = limited_with(series.product, self.products)
            if base is None:
                return
            held = _held(order, series, base)
        except ValueError:
            return
        self._by_base[base.name].setdefault(series, _Held()).add(held)
        self._by_order[order.order_id] = (base.name, series, held)

    def most(self, order: OrderSnapshot, series: _Series, base: ProductSpec, *, at: datetime) -> tuple[float, float]:
        """Return the most the desk could hold on the order's side with it filled: in its month, and in all.

        Contracts that have stopped trading are left out.
        """
        held = _held(order, series, base)
        up = held.open_up > 0
        changed = _Held()
        changed.add(held)
        if known := self._by_order.get(order.order_id):
            changed.add(known[2], -1)
        in_month = in_all = 0.0
        for each, total in self._counted(base, at, {series: changed}):
            lots = total.most(up, bool(each.option_type))
            in_all += lots
            if each.month == series.month:
                in_month += lots
        return round(in_month, 6), round(in_all, 6)

    def _counted(
        self, base: ProductSpec, at: datetime, changes: dict[_Series, _Held] | None = None
    ) -> Iterator[tuple[_Series, _Held]]:
        """Go through what counts towards the limits of ``base``, here and elsewhere.

        :param changes: Added to it, and counted even if the contract has stopped trading.
        """
        changes = changes or {}
        rows = self._by_base.get(base.name, {})
        elsewhere = (self._elsewhere or {}).get(base.name, {})
        for each in {**rows, **elsewhere, **changes}:
            if each not in changes and not _is_trading(each, at):
                continue
            total = _Held()
            for part in (rows, elsewhere, changes):
                total.add(part.get(each, _Held()))
            yield each, total

    def against_limits(self, *, at: datetime) -> tuple[ContractUse, ...]:
        """Return how much of its limits each contract uses, worked out as :func:`check_position_limits` does."""
        found = []
        for base in self.products:
            if not base.position_limits:
                continue
            by_month: dict[str, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0])
            for each, total in self._counted(base, at):
                is_option = bool(each.option_type)
                if not any(round(lots, 6) for lots in (total.net, total.open_up, total.open_down)):
                    continue
                figures = (0.0 if is_option else total.net, total.most(True, is_option), total.most(False, is_option))
                by_month[each.month] = [a + b for a, b in zip(by_month[each.month], figures)]
            months = []
            for month, figures_now in sorted(by_month.items()):
                kind = _limit_kind(month, base, at)
                limit = dict(base.position_limits).get(kind)
                months.append(_use(month, figures_now, limit, is_spot=kind == SPOT_MONTH))
            in_all = [sum(column) for column in zip(*by_month.values())] or [0.0, 0.0, 0.0]
            all_months = _use("", in_all, dict(base.position_limits).get(ALL_MONTHS))
            found.append(ContractUse(instrument=base.name, months=tuple(months), all_months=all_months))
        return tuple(found)


def _use(month: str, figures: list[float], limit: float | None, *, is_spot: bool = False) -> LimitUse:
    net, most_long, most_short = (round(lots, 6) for lots in figures)
    return LimitUse(month=month, net=net, most_long=most_long, most_short=most_short, limit=limit, is_spot=is_spot)


def _is_trading(series: _Series, at: datetime) -> bool:
    year, month = series.month.split("-")
    try:
        check_still_trading(f"{date(int(year), int(month), 1):%B %Y}", series.product, at)
    except ValueError:
        return False
    return True


def check_position_limits(order: OrderSnapshot, positions: ListedPositions, *, at: datetime) -> str:
    """Check an order for an exchange's contract against the desk's position limits.

    Only the side the order adds to is checked, so an order that brings a position down is never refused for it.

    :param order: The order as it would be if accepted.
    :param positions: The desk's positions, with or without this order as it stands.
    :returns: A rejection reason, or an empty string.  Any product that is not an exchange's contract passes.
    """
    try:
        product = find_product(order.details.instrument, positions.products)
        if not product.is_listed:
            return ""
        if positions.needs_limits:
            return "The firm's position limits have not arrived yet, so the order cannot be checked"
        base = limited_with(product, positions.products)
        if base is None:
            return f"No position limit is set for {product.name}"
        if not positions.is_known:
            return "The firm's position has not arrived from the ETRM yet, so the position limit cannot be checked"
        series = _series(order.details, positions.products)
        in_month, in_all = positions.most(order, series, base, at=at)
    except ValueError as exc:
        return f"The order cannot be checked against the position limit: {exc}"

    limits = dict(base.position_limits)
    kind = _limit_kind(series.month, base, at)
    which = f"in {series.month}" + (", which is in its spot period" if kind == SPOT_MONTH else "")
    is_up = (order.details.side == "Buy") != (series.option_type == "Put")
    for lots, limit, where in (
        (in_month, limits.get(kind), which),
        (in_all, limits.get(ALL_MONTHS), "in all months"),
    ):
        if limit is not None and lots > limit:
            return (
                f"Position limit for {base.name} would be passed: with this order and others still open, up to "
                f"{lots:,g} lots {'long' if is_up else 'short'} {where}, and the limit is {limit:,g}"
            )
    return ""


def _limit_kind(month: str, base: ProductSpec, at: datetime) -> str:
    """Return which limit applies to one contract month."""
    return SPOT_MONTH if SPOT_MONTH in dict(base.position_limits) and _is_spot(month, base, at) else SINGLE_MONTH


def _is_spot(month: str, base: ProductSpec, at: datetime) -> bool:
    """Whether the spot month limit applies.  It does if the product list does not say from when, to be safe."""
    since = dict(base.spot_month_from).get(month)
    return since is None or at.astimezone(ZoneInfo(base.timezone)).date() >= date.fromisoformat(since)
