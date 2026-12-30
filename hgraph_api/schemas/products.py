"""Pydantic model for the products endpoint."""

from pydantic import BaseModel

__all__ = ("ProductResponse",)


class ProductResponse(BaseModel):
    """A product the desk trades.

    :param units: The units an order for it can be in, the one it is priced in first.
    :param lot_size: How much one lot is, in ``lot_unit``; 0 if it is not traded in lots.
    :param kind: ``swap``, or ``future`` for one traded in whole lots of a single contract month.
    :param exchange: Where a future is listed, or whose settlement prices a swap; empty if none is given.
    :param contract_code: The exchange's code for a future; empty for a swap.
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
