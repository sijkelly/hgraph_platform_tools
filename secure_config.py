"""
secure_config.py

Centralised configuration for the hgraph_platform_tools project.
All configurable values are loaded from environment variables with sensible defaults.
For local development, create a .env file in the project root (see .env.example).

Usage:
    from secure_config import config
    smtp_host = config["SMTP_HOST"]
"""

import os
from typing import Dict

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass  # python-dotenv not installed; rely on OS-level environment variables

__all__ = (
    "load_secure_config",
    "config",
)


def load_secure_config() -> Dict[str, str]:
    """Load all configuration values from environment variables.

    :returns: Configuration dictionary with all platform settings.
    """
    return {
        # --- SMTP / Email ---
        "SMTP_HOST": os.getenv("SMTP_HOST", "smtp.example.com"),
        "SMTP_PORT": os.getenv("SMTP_PORT", "587"),
        "SMTP_USER": os.getenv("SMTP_USER", ""),
        "SMTP_PASS": os.getenv("SMTP_PASS", ""),
        "SENDER_EMAIL": os.getenv("SENDER_EMAIL", ""),
        "RECIPIENT_EMAIL": os.getenv("RECIPIENT_EMAIL", ""),
        # --- Database ---
        "ENTITLEMENTS_DB_PATH": os.getenv("ENTITLEMENTS_DB_PATH", "hgraph_entitlements.db"),
        "STATIC_DATA_DB_PATH": os.getenv("STATIC_DATA_DB_PATH", "static_data.db"),
        # --- API ---
        "STATIC_DATA_API_URL": os.getenv("STATIC_DATA_API_URL", "http://localhost:8080/api/counterparties"),
        # --- Kafka ---
        "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "KAFKA_CONSUMER_GROUP": os.getenv("KAFKA_CONSUMER_GROUP", "hgraph_platform"),
        # --- Party Kafka Subscriber ---
        "PARTY_KAFKA_ENTITY_TOPIC": os.getenv("PARTY_KAFKA_ENTITY_TOPIC", "party.legal_entity"),
        "PARTY_KAFKA_RELATIONSHIP_TOPIC": os.getenv("PARTY_KAFKA_RELATIONSHIP_TOPIC", "party.trading_relationship"),
        "PARTY_DB_PATH": os.getenv("PARTY_DB_PATH", "party_data.db"),
        # --- Portfolio Kafka Subscriber ---
        "PORTFOLIO_KAFKA_PORTFOLIO_TOPIC": os.getenv("PORTFOLIO_KAFKA_PORTFOLIO_TOPIC", "portfolio.portfolio"),
        "PORTFOLIO_KAFKA_BOOK_TOPIC": os.getenv("PORTFOLIO_KAFKA_BOOK_TOPIC", "portfolio.book"),
        "PORTFOLIO_DB_PATH": os.getenv("PORTFOLIO_DB_PATH", "portfolio_data.db"),
        # --- EV Rate Kafka Subscriber ---
        "EV_RATE_KAFKA_TOPIC": os.getenv("EV_RATE_KAFKA_TOPIC", "oap.ev_rate"),
        "EV_RATE_DB_PATH": os.getenv("EV_RATE_DB_PATH", "ev_rate_data.db"),
        # --- Credit Kafka Subscriber ---
        "CREDIT_KAFKA_LIMIT_TOPIC": os.getenv("CREDIT_KAFKA_LIMIT_TOPIC", "credit.limit"),
        "CREDIT_KAFKA_UTILIZATION_TOPIC": os.getenv("CREDIT_KAFKA_UTILIZATION_TOPIC", "credit.utilization"),
        "CREDIT_DB_PATH": os.getenv("CREDIT_DB_PATH", "credit_data.db"),
        # --- Trade messaging ---
        "MESSAGE_SENDER_ID": os.getenv("MESSAGE_SENDER_ID", "hgraph_platform"),
        "MESSAGE_TARGET_ID": os.getenv("MESSAGE_TARGET_ID", "booking_system"),
        "MESSAGE_VERSION": os.getenv("MESSAGE_VERSION", "1.0"),
        # --- Trades booked from order fills ---
        "INTERNAL_PARTY_ID": os.getenv("INTERNAL_PARTY_ID", "INTERNAL"),
        "TRADE_OUTPUT_DIR": os.getenv("TRADE_OUTPUT_DIR", ""),
        # Kafka topic booked trades are published to; empty disables delivery
        "TRADE_KAFKA_TOPIC": os.getenv("TRADE_KAFKA_TOPIC", ""),
        # Kafka topic the ETRM side answers those trades on; empty if it does not
        "TRADE_REPLY_KAFKA_TOPIC": os.getenv("TRADE_REPLY_KAFKA_TOPIC", ""),
        # Kafka topic the ETRM reports the whole firm's position in exchange contracts on; empty if it does not
        "FIRM_POSITION_KAFKA_TOPIC": os.getenv("FIRM_POSITION_KAFKA_TOPIC", ""),
        # Kafka topic the firm sends its limits on that position on; empty uses those in the product list
        "FIRM_LIMITS_KAFKA_TOPIC": os.getenv("FIRM_LIMITS_KAFKA_TOPIC", ""),
        # --- ETRM (docs/etrm.md) ---
        "ETRM_MAPPING_FILE": os.getenv("ETRM_MAPPING_FILE", ""),
        "ETRM_URL": os.getenv("ETRM_URL", ""),
        "ETRM_TOKEN": os.getenv("ETRM_TOKEN", ""),
        # --- Tenancy ---
        # The customer this deployment serves; empty for a single-tenant deployment
        "TENANT_ID": os.getenv("TENANT_ID", ""),
        # PostgreSQL schema for the order data (default: tenant_<TENANT_ID> when a tenant is set)
        "DATABASE_SCHEMA": os.getenv("DATABASE_SCHEMA", ""),
        # Token claim that must equal TENANT_ID (e.g. tid, org_id) when tenants share an identity provider
        "OIDC_TENANT_CLAIM": os.getenv("OIDC_TENANT_CLAIM", ""),
        # --- Order core database ---
        # postgresql://user:password@host:5432/dbname for orders, bookings, proposals, reference data
        # and entitlements; empty keeps each store in its own SQLite file
        "DATABASE_URL": os.getenv("DATABASE_URL", ""),
        # --- API authentication ---
        # "header" trusts X-User-Id, so it only answers this computer; "oidc" requires bearer tokens
        "AUTH_MODE": os.getenv("AUTH_MODE", "header"),
        "OIDC_ISSUER": os.getenv("OIDC_ISSUER", ""),
        "OIDC_AUDIENCE": os.getenv("OIDC_AUDIENCE", ""),
        # Token claim used as the user ID; must match the IDs in the entitlements store
        "OIDC_USER_CLAIM": os.getenv("OIDC_USER_CLAIM", "sub"),
        # Signing keys location; read from the issuer's discovery document if empty
        "OIDC_JWKS_URL": os.getenv("OIDC_JWKS_URL", ""),
        # --- Notification templates ---
        "NOTIFICATION_TEMPLATE_DIR": os.getenv("NOTIFICATION_TEMPLATE_DIR", "hgraph_notification/templates"),
    }


# Module-level config instance — import this directly
config = load_secure_config()
