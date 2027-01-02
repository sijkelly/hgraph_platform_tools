"""The products the desk trades."""

from fastapi import APIRouter, Request

from hgraph_api.schemas.products import ProductResponse
from hgraph_api.services.order_engine import products_with_limits
from hgraph_oms.products import usable_units

__all__ = ("router",)

router = APIRouter(prefix="/api/v1/products", tags=["products"])


@router.get("", response_model=list[ProductResponse])
def list_products(request: Request) -> list[ProductResponse]:
    """List the products an order can be for. An order for anything else is refused."""
    return [
        ProductResponse(
            instrument=product.name,
            aliases=list(product.aliases),
            asset=product.asset,
            price_index=product.commodity_reference,
            currency=product.currency,
            price_unit=product.price_unit,
            units=list(usable_units(product)),
            lot_size=product.lot_size,
            lot_unit=product.lot_unit,
            kind=product.kind,
            exchange=product.exchange,
            contract_code=product.contract_code,
            load=product.load,
            peak_hours=product.peak_hours,
            pricing=product.pricing,
            exercise_style=product.exercise_style,
            last_trading_days=dict(product.last_trading_days),
            position_limits=dict(product.position_limits),
            delivery_point=product.delivery_point,
            delivery_terms=product.delivery_terms,
            index_priced=product.is_index_priced,
            priced_against=product.priced_against,
        )
        for product in products_with_limits(request.app)
    ]
