"""How this deployment is set up. Prices, rates and roles can be changed; the rules in force cannot.

Every change made here is recorded with who made it (:mod:`hgraph_oms.settings_log`).  Changes made with
``hgraph-tools`` are not.
"""

from dataclasses import asdict

from fastapi import APIRouter, HTTPException, Request

from hgraph_api.schemas.settings import (
    MonthPriceRequest,
    MonthPriceResponse,
    PersonResponse,
    RateRequest,
    RateResponse,
    RoleRequest,
    RulesResponse,
    SettingChangeResponse,
    SettingsResponse,
)
from hgraph_api.services.language_model import ModelUnavailableError, configured_model
from hgraph_api.services.order_engine import (
    SETTINGS_LOG_DB,
    credit_rules_in_use,
    format_number,
    market_rate_store,
    order_db_target,
)
from hgraph_entitlements import STATIC_ROLES, get_db_connection, get_user_role, initialize_db, update_user_role
from hgraph_entitlements.checker import get_allowed_actions
from hgraph_entitlements.example_code import list_user_roles, remove_user
from hgraph_oms.exposure import CreditRules, reference_price
from hgraph_oms.market_rates import FX, MONTH_PRICE, PRICE, MarketRate, currency_pair, month_price_name
from hgraph_oms.products import ProductSpec, find_product, months_in
from hgraph_oms.settings_log import SettingChange, SettingsLog

__all__ = ("router",)

router = APIRouter(prefix="/api/v1/settings", tags=["settings"])


def _settings_log(request: Request) -> SettingsLog:
    return SettingsLog(order_db_target(request.app, request.app.state.db_dir, SETTINGS_LOG_DB))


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


def _price_unit(product: ProductSpec) -> str:
    return f"{product.currency} per {product.price_unit}"


def _month_prices(stored: list[MarketRate], rules: CreditRules) -> list[MonthPriceResponse]:
    """Return the prices for a delivery month, by product and month, leaving out products no longer in the list."""
    by_product: dict[str, list[tuple[str, MarketRate]]] = {}
    for rate in stored:
        if rate.kind == MONTH_PRICE:
            name, _, month = rate.name.rpartition(" ")
            by_product.setdefault(name, []).append((month, rate))
    return [
        MonthPriceResponse(
            name=product.name,
            month=month,
            value=rate.value,
            unit=_price_unit(product),
            set_by=rate.set_by,
            updated_at=rate.updated_at,
        )
        for product in rules.products
        for month, rate in by_product.get(product.name, ())
    ]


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
    store = market_rate_store(request.app)
    rules = credit_rules_in_use(request.app)
    stored = store.all()
    prices = _prices_by_product(stored, rules)
    rates = {rate.name: rate for rate in stored if rate.kind == FX}
    return SettingsResponse(
        reference_prices=[
            _in_use(
                product.name,
                reference_price(product.name, rules),
                prices.get(product.name),
                _price_unit(product),
            )
            for product in rules.products
        ],
        month_prices=_month_prices(stored, rules),
        fx_rates=[_in_use(pair, value, rates.get(pair)) for pair, value in rules.fx_rates],
        rules=RulesResponse(
            override_approvals=list(rules.override_approvals),
            limit_extensions=rules.limit_extensions,
            market_order_buffer=rules.market_order_buffer,
            self_fill_allowed=state.allow_self_fill,
            trade_correct_allowed=state.trade_correct_allowed,
            trade_cancel_allowed=state.trade_cancel_allowed,
            trade_resend_allowed=state.trade_resend_allowed,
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


@router.get("/changes", response_model=list[SettingChangeResponse])
def list_changes(request: Request) -> list[SettingChangeResponse]:
    """Return the latest changes made here, newest first. Needs ``manage_settings``."""
    return [SettingChangeResponse(**asdict(change)) for change in _settings_log(request).latest()]


def _set_rate(request: Request, kind: str, setting: str, name: str, old: float | None, value: float) -> None:
    user_id = request.state.user_id
    change = SettingChange(
        setting=setting, name=name, old_value=format_number(old), new_value=format_number(value), changed_by=user_id
    )
    try:
        with _settings_log(request).recording(change):
            market_rate_store(request.app).set(kind, name, value, set_by=user_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None


@router.post("/prices", response_model=SettingsResponse)
def set_reference_price(body: RateRequest, request: Request) -> SettingsResponse:
    """Set a product's reference price, used from the next order on. Needs ``manage_settings``."""
    rules = credit_rules_in_use(request.app)
    try:
        product = find_product(body.name, rules.products)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    _set_rate(request, PRICE, "reference price", product.name, reference_price(product.name, rules), body.value)
    return get_settings(request)


@router.post("/month-prices", response_model=SettingsResponse)
def set_month_price(body: MonthPriceRequest, request: Request) -> SettingsResponse:
    """Set or take away a product's price for one delivery month. Needs ``manage_settings``.

    It values the desk's trades (``GET /positions/profit``).  The credit check does not use it.
    """
    try:
        product = find_product(body.name, credit_rules_in_use(request.app).products)
        months = months_in(body.month)
        if len(months) != 1:
            raise ValueError(f"'{body.month}' is not a single month")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None
    name = month_price_name(product.name, months[0])
    store = market_rate_store(request.app)
    old = next((rate.value for rate in store.all() if (rate.kind, rate.name) == (MONTH_PRICE, name)), None)
    if body.value is not None:
        _set_rate(request, MONTH_PRICE, MONTH_PRICE, name, old, body.value)
    elif old is not None:
        change = SettingChange(
            setting=MONTH_PRICE,
            name=name,
            old_value=format_number(old),
            new_value="",
            changed_by=request.state.user_id,
        )
        with _settings_log(request).recording(change):
            store.remove(MONTH_PRICE, name)
    return get_settings(request)


@router.post("/fx-rates", response_model=SettingsResponse)
def set_exchange_rate(body: RateRequest, request: Request) -> SettingsResponse:
    """Set an exchange rate, used from the next order on. Needs ``manage_settings``."""
    pair = currency_pair(body.name)
    old = dict(credit_rules_in_use(request.app).fx_rates).get(pair)
    _set_rate(request, FX, "exchange rate", pair or body.name, old, body.value)
    return get_settings(request)


@router.post("/people", response_model=list[PersonResponse])
def set_role(body: RoleRequest, request: Request) -> list[PersonResponse]:
    """Give someone a role, or take theirs away. Needs ``manage_settings``.

    Nobody can change their own, so an administrator cannot lock everyone out or give themselves a second
    part in an approval.  An AI agent's role is what holds it to drafting, so it cannot be changed here.
    """
    user_id = body.user_id.strip()
    if not user_id:
        raise HTTPException(status_code=400, detail="A user ID is needed")
    if body.role and body.role not in STATIC_ROLES:
        raise HTTPException(status_code=400, detail=f"There is no role '{body.role}'")
    if user_id == request.state.user_id:
        raise HTTPException(status_code=403, detail="You cannot change your own role: ask another administrator")
    conn = get_db_connection()
    try:
        initialize_db(conn)
        current = get_user_role(conn, user_id) or ""
        if "draft_only" in STATIC_ROLES.get(current, ()) and body.role != current:
            raise HTTPException(
                status_code=403, detail=f"'{user_id}' is an AI agent, whose role cannot be changed here"
            )
        if body.role != current:
            change = SettingChange(
                setting="role",
                name=user_id,
                old_value=current,
                new_value=body.role,
                changed_by=request.state.user_id,
            )
            with _settings_log(request).recording(change):
                if body.role:
                    update_user_role(conn, user_id, body.role)
                else:
                    remove_user(conn, user_id)
    finally:
        conn.close()
    return list_people()
