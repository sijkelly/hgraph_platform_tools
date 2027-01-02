"""Pydantic model for the products endpoint."""

from pydantic import BaseModel

__all__ = ("ProductResponse",)


class ProductResponse(BaseModel):
    """A product the desk trades.

    :param units: The units an order for it can be in, the one it is priced in first.
    :param lot_size: How much one lot is, in ``lot_unit``; 0 if it is not traded in lots.
    :param kind: ``swap``, ``basis_swap``, ``future``, ``option`` or ``physical``.  A future, or an option with a ``contract_code``, is traded
        in whole lots of a single contract month.  An order for an option needs an ``option_type`` and a ``strike``.
    :param exchange: Where a future is listed, or whose settlement prices a swap; empty if none is given.
    :param contract_code: The exchange's code for a future or listed option; empty for anything else.
    :param load: ``peak`` or ``off-peak``; empty for anything delivered round the clock.
    :param peak_hours: When peak is on a weekday, where the power is delivered.
    :param pricing: What a swap settles against in each month: ``average``, or for a bullet ``last-day`` or
        ``penultimate-day``; empty if it is not stated.
    :param exercise_style: ``European`` or ``American`` for an option.
    :param last_trading_days: The last day each contract month of an exchange's contract trades: ``2027-02`` to
        ``2027-01-27``.  A month that is not there is refused only once it is over.
    :param position_limits: The most lots of an exchange's contract the desk may hold: ``spot_month``,
        ``single_month`` and ``all_months``, those that are set.
    :param delivery_point: Where a physical product is delivered; empty for anything else.
    :param index_priced: An order's price is a differential to an index, which can be zero or less.
    :param priced_against: That index: ``price_index`` for a physical product, another one for a basis swap.
    """

    instrument: str
    aliases: list[str]
    asset: str
    price_index: str
    currency: str
    price_unit: str
    units: list[str]
    lot_size: float
    lot_unit: str
    kind: str
    exchange: str
    contract_code: str
    load: str
    peak_hours: str
    pricing: str
    exercise_style: str
    last_trading_days: dict[str, str]
    position_limits: dict[str, float]
    delivery_point: str
    delivery_terms: str
    index_priced: bool
    priced_against: str
