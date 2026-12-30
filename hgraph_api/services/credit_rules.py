"""
The deployment's credit rules, read from its settings.

``CREDIT_OVERRIDE_APPROVALS``, ``CREDIT_LIMIT_EXTENSIONS``, ``CREDIT_REFERENCE_PRICES``, ``CREDIT_MARKET_ORDER_BUFFER`` and
``CREDIT_FX_RATES`` and ``CLEARING_BROKER_CREDIT_CHECK`` are described in ``.env.example``.  Reference prices and exchange rates are
fixed values that someone must keep up to date; there is no market data feed behind them.  The
products that orders are valued and booked as come from ``PRODUCTS_FILE``.
"""

import math
import os

from hgraph_api.services.trade_delivery import firm_limits_topic, firm_position_topic
from hgraph_oms.exposure import CreditRules
from hgraph_oms.pre_trade import OVERRIDE_ACTIONS
from hgraph_oms.products import find_product, products_from_settings

__all__ = ("credit_rules_from_settings",)


def _number(name: str, text: str, *, allow_zero: bool = False) -> float:
    try:
        value = float(text)
    except ValueError:
        value = math.nan
    if not math.isfinite(value) or value < 0 or (value == 0 and not allow_zero):
        raise RuntimeError(f"{name} has a value that is not a positive number: '{text.strip()}'")
    return value


def _pairs(name: str) -> tuple[tuple[str, float], ...]:
    """Parse ``KEY=number;KEY=number``."""
    pairs = []
    for item in os.getenv(name, "").split(";"):
        if not item.strip():
            continue
        key, separator, value = item.rpartition("=")
        if not separator or not key.strip():
            raise RuntimeError(f"{name} must look like 'NAME=1.23;OTHER=4.56', got '{item.strip()}'")
        pairs.append((key.strip(), _number(name, value)))
    return tuple(pairs)


def credit_rules_from_settings() -> CreditRules:
    """Build the credit rules from the environment.

    :raises RuntimeError: If a setting cannot be understood, so that the API does not start with
        a credit check other than the one intended.
    """
    approvals = tuple(a.strip().lower() for a in os.getenv("CREDIT_OVERRIDE_APPROVALS", "").split(",") if a.strip())
    unknown = [a for a in approvals if a not in OVERRIDE_ACTIONS]
    if unknown or len(set(approvals)) != len(approvals):
        raise RuntimeError(
            f"CREDIT_OVERRIDE_APPROVALS must list different approvals from {', '.join(OVERRIDE_ACTIONS)}, "
            f"got '{', '.join(approvals)}'"
        )

    extensions = os.getenv("CREDIT_LIMIT_EXTENSIONS", "").strip().lower()
    if extensions not in ("", "true", "false"):
        raise RuntimeError(f"CREDIT_LIMIT_EXTENSIONS must be true or false, got '{extensions}'")

    broker = os.getenv("CLEARING_BROKER_CREDIT_CHECK", "").strip().lower()
    if broker not in ("", "true", "false"):
        raise RuntimeError(f"CLEARING_BROKER_CREDIT_CHECK must be true or false, got '{broker}'")

    try:
        products = products_from_settings()
    except ValueError as exc:
        raise RuntimeError(f"PRODUCTS_FILE: {exc}") from None
    prices = _pairs("CREDIT_REFERENCE_PRICES")
    for instrument, _price in prices:
        try:
            find_product(instrument, products)
        except ValueError as exc:
            raise RuntimeError(f"CREDIT_REFERENCE_PRICES: {exc}") from None

    rates = []
    for pair, rate in _pairs("CREDIT_FX_RATES"):
        base, _, quote = pair.upper().partition("/")
        if len(base) != 3 or len(quote) != 3:
            raise RuntimeError(f"CREDIT_FX_RATES needs currency pairs such as EUR/USD, got '{pair}'")
        rates.append((f"{base}/{quote}", rate))

    buffer = os.getenv("CREDIT_MARKET_ORDER_BUFFER", "").strip()
    defaults = CreditRules()
    return CreditRules(
        override_approvals=approvals,
        clearing_broker_credit=broker == "true",
        needs_firm_position=bool(firm_position_topic()),
        needs_firm_limits=bool(firm_limits_topic()),
        limit_extensions=extensions == "true",
        products=products,
        reference_prices=prices,
        market_order_buffer=(
            _number("CREDIT_MARKET_ORDER_BUFFER", buffer, allow_zero=True) if buffer else defaults.market_order_buffer
        ),
        fx_rates=tuple(rates),
    )
