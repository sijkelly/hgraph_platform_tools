"""How this deployment is set up, for people to read. Nothing here can be changed through the API."""

from fastapi import APIRouter, Request

from hgraph_api.schemas.settings import PersonResponse, RateResponse, RulesResponse, SettingsResponse
from hgraph_api.services.language_model import ModelUnavailableError, configured_model
from hgraph_api.services.order_engine import MARKET_RATES_DB, order_db_target
from hgraph_entitlements import get_db_connection, initialize_db
from hgraph_entitlements.checker import get_allowed_actions
from hgraph_entitlements.example_code import list_user_roles
from hgraph_oms.exposure import CreditRules, reference_price, with_market_rates
from hgraph_oms.market_rates import FX, PRICE, MarketRate, MarketRateStore
from hgraph_oms.products import find_product

__all__ = ("router",)

router = APIRouter(prefix="/api/v1/settings", tags=["settings"])


def _in_use(name: str, value: float | None, stored: MarketRate | None, unit: str = "") -> RateResponse:
    if stored is not None:
        return RateResponse(
            name=name, value=value, unit=unit, source="set", set_by=stored.set_by, updated_at=stored.updated_at
        )
    return RateResponse(name=name, value=value, unit=unit, source="none" if value is None else "settings")


def _prices_by_product(stored: list[MarketRate], rules: CreditRules) -> dict[str, MarketRate]:
    """Return the stored price of each product, by its own name.

    One for a product no longer in the list is left out, as the credit check does.
    """
    found: dict[str, MarketRate] = {}
    for rate in stored:
        if rate.kind != PRICE:
            continue
        try:
            product = find_product(rate.name, rules.products)
        except ValueError:
            continue
        found.setdefault(product.name, rate)
    return found


def _ai_is_set_up() -> bool:
    try:
        configured_model()
    except ModelUnavailableError:
        return False
    return True


@router.get("", response_model=SettingsResponse)
def get_settings(request: Request) -> SettingsResponse:
    """Return the prices and rates orders are valued with, and the rules in force."""
    state = request.app.state
    store = MarketRateStore(order_db_target(request.app, state.db_dir, MARKET_RATES_DB))
    rules: CreditRules = with_market_rates(state.credit_rules, store.current())
    stored = store.all()
    prices = _prices_by_product(stored, rules)
    rates = {rate.name: rate for rate in stored if rate.kind == FX}
    return SettingsResponse(
        reference_prices=[
            _in_use(
                product.name,
                reference_price(product.name, rules),
                prices.get(product.name),
                f"{product.currency} per {product.price_unit}",
            )
            for product in rules.products
        ],
        fx_rates=[_in_use(pair, value, rates.get(pair)) for pair, value in rules.fx_rates],
        rules=RulesResponse(
            override_approvals=list(rules.override_approvals),
            limit_extensions=rules.limit_extensions,
            market_order_buffer=rules.market_order_buffer,
            self_fill_allowed=state.allow_self_fill,
            entitlements_enforced=state.enforce_entitlements,
            ai_reading=_ai_is_set_up(),
        ),
    )


@router.get("/people", response_model=list[PersonResponse])
def list_people() -> list[PersonResponse]:
    """Return everyone who has a role, and what it lets them do. Needs ``manage_settings``."""
    conn = get_db_connection()
    try:
        initialize_db(conn)
        roles = list_user_roles(conn)
    finally:
        conn.close()
    return [
        PersonResponse(user_id=user_id, role=role, allowed_actions=sorted(get_allowed_actions(role)))
        for user_id, role in roles.items()
    ]
