"""Pydantic model for the products endpoint."""

from pydantic import BaseModel

__all__ = ("ProductResponse",)


class ProductResponse(BaseModel):
    """A product the desk trades.

    :param units: The units an order for it can be in, the one it is priced in first.
    :param lot_size: How much one lot is, in ``lot_unit``; 0 if it is not traded in lots.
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
