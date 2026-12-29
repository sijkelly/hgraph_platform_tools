"""Fixtures shared by the administration tests."""

import pytest

from hgraph_admin.customer_setup import LIMITS_FROM_FILE

_SETTINGS = (
    "TENANT_ID",
    "DATABASE_URL",
    "DATABASE_SCHEMA",
    "PRODUCTS_FILE",
    "AUTH_MODE",
    "CREDIT_REFERENCE_PRICES",
    "CREDIT_FX_RATES",
    "CREDIT_OVERRIDE_APPROVALS",
    "CREDIT_LIMIT_EXTENSIONS",
    "API_ENFORCE_ENTITLEMENTS",
    "ORDER_ALLOW_SELF_FILL",
    "INTERNAL_PARTY_ID",
    "TRADE_KAFKA_TOPIC",
    "ENDUR_URL",
    "ENDUR_MAPPING_FILE",
    LIMITS_FROM_FILE,
)


@pytest.fixture
def deployment(tmp_path, monkeypatch):
    """A new deployment on SQLite with default settings. Returns its database directory."""
    for name in _SETTINGS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("API_DB_DIR", str(tmp_path))
    monkeypatch.setenv("ENTITLEMENTS_DB_PATH", str(tmp_path / "hgraph_entitlements.db"))
    return str(tmp_path)
