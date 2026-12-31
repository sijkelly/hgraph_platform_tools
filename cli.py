#!/usr/bin/env python3
"""
cli.py — Unified CLI for the hgraph_platform_tools project.

Provides a single entry point with subcommands for every module:

    python cli.py book    --input_file trade.json --output_dir output/
    python cli.py entitlements update trader1 Trader
    python cli.py entitlements query trader1
    python cli.py static-admin --init-db --db-path static_data.db
    python cli.py notify   --file trade.json
    python cli.py parse-xsd --xsd path/to/file.xsd
    python cli.py party-subscribe --db-path party_data.db
    python cli.py party-subscribe --init-db --db-path party_data.db
    python cli.py portfolio-subscribe --db-path portfolio_data.db
    python cli.py portfolio-subscribe --init-db --db-path portfolio_data.db
    python cli.py credit-subscribe --db-path credit_data.db
    python cli.py credit-subscribe --init-db --db-path credit_data.db

Can also be installed as a console script via pyproject.toml.
"""

import argparse
import logging
import sys

from hgraph_admin.commands import add_admin_parsers
from hgraph_trade.logging_config import setup_logging

__all__ = ("main",)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Subcommand: book
# ---------------------------------------------------------------------------
def _add_book_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("book", help="Process and book trades")
    p.add_argument("--input_file", type=str, help="Path to a single trade file")
    p.add_argument("--input_dir", type=str, help="Directory of trade files (*.json, *.txt)")
    p.add_argument("--output_dir", type=str, required=True, help="Output directory for booked trades")
    p.add_argument("--fail-fast", action="store_true", help="Stop on first error")
    p.add_argument("--verbose", action="store_true", help="Enable debug logging")
    p.set_defaults(func=_run_book)


def _run_book(args: argparse.Namespace) -> int:
    import glob as globmod
    from hgraph_trade.hgraph_trade_booker.pipeline_result import PipelineResult, TradeResult, TradeStatus
    from hgraph_trade.hgraph_trade_booker.trade_loader import load_trade_from_file
    from hgraph_trade.hgraph_trade_booker.trade_mapper import map_trade_to_model
    from hgraph_trade.hgraph_trade_booker.trade_booker import book_trades_batch

    files: list[str] = []
    if args.input_file:
        files = [args.input_file]
    elif args.input_dir:
        files = sorted(globmod.glob(f"{args.input_dir}/*.json") + globmod.glob(f"{args.input_dir}/*.txt"))
    else:
        logger.error("Provide --input_file or --input_dir")
        return 2

    if not files:
        logger.error("No trade files found")
        return 2

    pipeline = PipelineResult()
    all_messages = []

    for fp in files:
        trade_id = fp
        try:
            trade_data = load_trade_from_file(fp)
            trade_id = trade_data.get("trade_id", fp)
            messages = map_trade_to_model(trade_data, fail_fast=args.fail_fast)
            if not messages:
                raise ValueError("Mapping produced zero trade messages")
            all_messages.extend(messages)
            pipeline.add(
                TradeResult(
                    trade_id=str(trade_id),
                    status=TradeStatus.SUCCESS,
                    message=f"Mapped {len(messages)} message(s)",
                    stage="mapping",
                )
            )
        except Exception as exc:
            pipeline.add(
                TradeResult(
                    trade_id=str(trade_id),
                    status=TradeStatus.MAPPING_FAILED,
                    message=str(exc),
                    error=exc,
                    stage="mapping",
                )
            )
            logger.error("Trade %s failed: %s", trade_id, exc)
            if args.fail_fast:
                break

    if all_messages:
        result = book_trades_batch(all_messages, args.output_dir)
        if result["quarantined"]:
            for qp in result["quarantined"]:
                pipeline.add(
                    TradeResult(
                        trade_id=qp,
                        status=TradeStatus.BOOKING_FAILED,
                        message=f"Quarantined to {qp}",
                        stage="booking",
                    )
                )

    pipeline.finalise()
    print("\n" + pipeline.summary())
    return 0 if pipeline.failure_count == 0 else 1


# ---------------------------------------------------------------------------
# Subcommand: entitlements
# ---------------------------------------------------------------------------
def _add_entitlements_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("entitlements", help="Manage user entitlements")
    sp = p.add_subparsers(dest="ent_command", required=True)

    up = sp.add_parser("update", help="Update a user's role")
    up.add_argument("user_id", type=str, help="User identifier")
    up.add_argument("role", type=str, help="New role")

    qp = sp.add_parser("query", help="Query a user's role")
    qp.add_argument("user_id", type=str, help="User identifier")

    cp = sp.add_parser("check", help="Check if a user has a specific permission")
    cp.add_argument("user_id", type=str, help="User identifier")
    cp.add_argument("action", type=str, help="Action to check (e.g. execute_trade)")

    sp.add_parser("list", help="List every user and their role")

    rp = sp.add_parser("remove", help="Take a user's role away, e.g. when they leave")
    rp.add_argument("user_id", type=str, help="User identifier")

    p.set_defaults(func=_run_entitlements)


def _run_entitlements(args: argparse.Namespace) -> int:
    from hgraph_entitlements import (
        STATIC_ROLES,
        get_db_connection,
        initialize_db,
        get_user_role,
        update_user_role,
        list_user_roles,
        remove_user,
        check_permission,
    )

    conn = get_db_connection()
    initialize_db(conn)

    if args.ent_command == "update":
        try:
            update_user_role(conn, args.user_id, args.role)
            logger.info("Updated user '%s' to role '%s'.", args.user_id, args.role)
        except ValueError as exc:
            logger.error("%s", exc)
            return 1

    elif args.ent_command == "query":
        role = get_user_role(conn, args.user_id)
        if role:
            logger.info("User '%s' has role '%s'. Allowed actions: %s", args.user_id, role, STATIC_ROLES.get(role))
        else:
            logger.warning("User '%s' not found.", args.user_id)
            return 1

    elif args.ent_command == "list":
        for user_id, role in list_user_roles(conn).items():
            print(f"{user_id}\t{role}")

    elif args.ent_command == "remove":
        if not remove_user(conn, args.user_id):
            logger.warning("User '%s' not found.", args.user_id)
            return 1
        logger.info("Removed user '%s': every request they make is now refused.", args.user_id)

    elif args.ent_command == "check":
        allowed = check_permission(args.user_id, args.action, conn=conn)
        if allowed:
            logger.info("User '%s' IS allowed to '%s'.", args.user_id, args.action)
        else:
            logger.info("User '%s' is NOT allowed to '%s'.", args.user_id, args.action)
            return 1

    conn.close()
    return 0


# ---------------------------------------------------------------------------
# Subcommand: static-admin
# ---------------------------------------------------------------------------
def _add_static_admin_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("static-admin", help="Manage static reference data")
    p.add_argument("--init-db", action="store_true", help="Initialise the database schema")
    p.add_argument("--fetch", action="store_true", help="Fetch and store static data from API")
    p.add_argument("--db-path", type=str, default=None, help="Path to SQLite database")
    p.add_argument("--api-url", type=str, default=None, help="API URL for static data")
    p.set_defaults(func=_run_static_admin)


def _run_static_admin(args: argparse.Namespace) -> int:
    from secure_config import config
    from hgraph_static_admin.example_code import init_db, run_pipeline

    db_path = args.db_path or config["STATIC_DATA_DB_PATH"]
    api_url = args.api_url or config["STATIC_DATA_API_URL"]

    if args.init_db:
        init_db(db_path)
        logger.info("Database initialised at %s", db_path)
    if args.fetch:
        run_pipeline(api_url, db_path)
    return 0


# ---------------------------------------------------------------------------
# Subcommand: notify
# ---------------------------------------------------------------------------
def _add_notify_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("notify", help="Send trade notification email")
    p.add_argument("--file", required=True, help="Path to JSON trade file")
    p.set_defaults(func=_run_notify)


def _run_notify(args: argparse.Namespace) -> int:
    from hgraph_notification.scripts.notification_email import (
        load_trade_data,
        event_driven_notification,
    )

    trade_info = load_trade_data(args.file)
    event_driven_notification(trade_info)
    return 0


# ---------------------------------------------------------------------------
# Subcommand: parse-xsd
# ---------------------------------------------------------------------------
def _add_parse_xsd_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("parse-xsd", help="Parse FpML XSD and generate JSON tag dictionary")
    p.add_argument("--xsd", type=str, default=None, help="Path to XSD file")
    p.add_argument("--output", type=str, default=None, help="Output JSON file path")
    p.set_defaults(func=_run_parse_xsd)


def _run_parse_xsd(args: argparse.Namespace) -> int:
    from hgraph_trade.fpml_xsd_reference_files.fpml_XSD_parser import (
        parse_xsd_schema,
        save_fpml_tags,
        DEFAULT_XSD,
        DEFAULT_OUTPUT,
    )

    xsd = args.xsd or DEFAULT_XSD
    output = args.output or DEFAULT_OUTPUT
    fpml_tags = parse_xsd_schema(xsd)
    save_fpml_tags(fpml_tags, output)
    print(f"Done. {len(fpml_tags)} elements written to {output}")
    return 0


# ---------------------------------------------------------------------------
# Subcommand: party-subscribe
# ---------------------------------------------------------------------------
def _add_party_subscribe_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("party-subscribe", help="Subscribe to party data via Kafka")
    p.add_argument("--init-db", action="store_true", help="Initialise the party database schema")
    p.add_argument("--db-path", type=str, default=None, help="Path to the party SQLite database")
    p.add_argument("--bootstrap-servers", type=str, default=None, help="Kafka bootstrap servers")
    p.add_argument("--group-id", type=str, default=None, help="Kafka consumer group")
    p.add_argument("--entity-topic", type=str, default=None, help="Topic for legal entity messages")
    p.add_argument("--relationship-topic", type=str, default=None, help="Topic for trading relationship messages")
    p.set_defaults(func=_run_party_subscribe)


def _run_party_subscribe(args: argparse.Namespace) -> int:
    from secure_config import config
    from hgraph_oms.settings import database_target
    from hgraph_static_admin.party_store import init_party_db

    db_path = args.db_path or database_target(config["PARTY_DB_PATH"])

    if args.init_db:
        init_party_db(db_path)
        if not args.bootstrap_servers:
            return 0  # Just init, don't start subscriber

    from hgraph_static_admin.party_kafka_subscriber import PartyKafkaSubscriber

    subscriber = PartyKafkaSubscriber(
        db_path,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        entity_topic=args.entity_topic,
        relationship_topic=args.relationship_topic,
    )
    try:
        logger.info("Starting party Kafka subscriber...")
        subscriber.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        subscriber.close()
    return 0


# ---------------------------------------------------------------------------
# Subcommand: portfolio-subscribe
# ---------------------------------------------------------------------------
def _add_portfolio_subscribe_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("portfolio-subscribe", help="Subscribe to portfolio data via Kafka")
    p.add_argument("--init-db", action="store_true", help="Initialise the portfolio database schema")
    p.add_argument("--db-path", type=str, default=None, help="Path to the portfolio SQLite database")
    p.add_argument("--bootstrap-servers", type=str, default=None, help="Kafka bootstrap servers")
    p.add_argument("--group-id", type=str, default=None, help="Kafka consumer group")
    p.add_argument("--portfolio-topic", type=str, default=None, help="Topic for portfolio messages")
    p.add_argument("--book-topic", type=str, default=None, help="Topic for book messages")
    p.set_defaults(func=_run_portfolio_subscribe)


def _run_portfolio_subscribe(args: argparse.Namespace) -> int:
    from secure_config import config
    from hgraph_oms.settings import database_target
    from hgraph_static_admin.portfolio_store import init_portfolio_db

    db_path = args.db_path or database_target(config["PORTFOLIO_DB_PATH"])

    if args.init_db:
        init_portfolio_db(db_path)
        if not args.bootstrap_servers:
            return 0  # Just init, don't start subscriber

    from hgraph_static_admin.portfolio_kafka_subscriber import PortfolioKafkaSubscriber

    subscriber = PortfolioKafkaSubscriber(
        db_path,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        portfolio_topic=args.portfolio_topic,
        book_topic=args.book_topic,
    )
    try:
        logger.info("Starting portfolio Kafka subscriber...")
        subscriber.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        subscriber.close()
    return 0


# ---------------------------------------------------------------------------
# Subcommand: ev-rate-subscribe
# ---------------------------------------------------------------------------
def _add_ev_rate_subscribe_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("ev-rate-subscribe", help="Subscribe to EV rate updates via Kafka")
    p.add_argument("--init-db", action="store_true", help="Initialise the EV rate database schema")
    p.add_argument("--db-path", type=str, default=None, help="Path to the EV rate SQLite database")
    p.add_argument("--bootstrap-servers", type=str, default=None, help="Kafka bootstrap servers")
    p.add_argument("--group-id", type=str, default=None, help="Kafka consumer group")
    p.add_argument("--topic", type=str, default=None, help="Kafka topic for EV rate messages")
    p.set_defaults(func=_run_ev_rate_subscribe)


def _run_ev_rate_subscribe(args: argparse.Namespace) -> int:
    from secure_config import config
    from hgraph_oap_adapter.ev_rate_store import init_ev_rate_db

    db_path = args.db_path or config["EV_RATE_DB_PATH"]

    if args.init_db:
        init_ev_rate_db(db_path)
        logger.info("EV rate database initialised at %s", db_path)
        if not args.bootstrap_servers:
            return 0  # Just init, don't start subscriber

    from hgraph_oap_adapter.ev_rate_kafka_subscriber import EVRateKafkaSubscriber

    subscriber = EVRateKafkaSubscriber(
        db_path,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        ev_rate_topic=args.topic,
    )
    try:
        logger.info("Starting EV rate Kafka subscriber...")
        subscriber.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        subscriber.close()
    return 0


# ---------------------------------------------------------------------------
# Subcommand: credit-subscribe
# ---------------------------------------------------------------------------
def _add_credit_subscribe_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("credit-subscribe", help="Subscribe to credit data via Kafka")
    p.add_argument("--init-db", action="store_true", help="Initialise the credit database schema")
    p.add_argument("--db-path", type=str, default=None, help="Path to the credit SQLite database")
    p.add_argument("--bootstrap-servers", type=str, default=None, help="Kafka bootstrap servers")
    p.add_argument("--group-id", type=str, default=None, help="Kafka consumer group")
    p.add_argument("--limit-topic", type=str, default=None, help="Topic for credit limit messages")
    p.add_argument("--utilization-topic", type=str, default=None, help="Topic for credit utilization messages")
    p.set_defaults(func=_run_credit_subscribe)


def _run_credit_subscribe(args: argparse.Namespace) -> int:
    from secure_config import config
    from hgraph_oms.settings import database_target
    from hgraph_static_admin.credit_store import init_credit_db

    db_path = args.db_path or database_target(config["CREDIT_DB_PATH"])

    if args.init_db:
        init_credit_db(db_path)
        if not args.bootstrap_servers:
            return 0  # Just init, don't start subscriber

    from hgraph_static_admin.credit_kafka_subscriber import CreditKafkaSubscriber

    subscriber = CreditKafkaSubscriber(
        db_path,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        limit_topic=args.limit_topic,
        utilization_topic=args.utilization_topic,
    )
    try:
        logger.info("Starting credit Kafka subscriber...")
        subscriber.start()
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        subscriber.close()
    return 0


# ---------------------------------------------------------------------------
# Subcommand: products
# ---------------------------------------------------------------------------
def _add_products_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("products", help="Check a product list and print it as JSON")
    p.add_argument("--file", type=str, default=None, help="List to check (default: PRODUCTS_FILE, or the demo list)")
    p.set_defaults(func=_run_products)


def _run_products(args: argparse.Namespace) -> int:
    import json

    from hgraph_oms.products import load_products, product_row, products_from_settings

    try:
        products = load_products(args.file) if args.file else products_from_settings()
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 1
    print(json.dumps([product_row(product) for product in products], indent=2, ensure_ascii=False))
    return 0


# ---------------------------------------------------------------------------
# Subcommand: serve
# ---------------------------------------------------------------------------
def _add_serve_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("serve", help="Start the OMS API server")
    p.add_argument("--host", type=str, default=None, help="Bind host (default: 127.0.0.1, this computer only)")
    p.add_argument("--port", type=int, default=None, help="Bind port (default: 8000)")
    p.add_argument("--db-dir", type=str, default=None, help="Directory containing SQLite databases")
    p.add_argument("--reload", action="store_true", help="Enable auto-reload for development")
    p.set_defaults(func=_run_serve)


def _run_serve(args: argparse.Namespace) -> int:
    import os

    import uvicorn

    # Set env vars BEFORE importing api_config so the factory picks them up
    if args.db_dir:
        os.environ["API_DB_DIR"] = args.db_dir
    if args.host:
        os.environ["API_HOST"] = args.host
    if args.port:
        os.environ["API_PORT"] = str(args.port)

    from hgraph_api.config import api_config

    host = api_config["API_HOST"]
    port = int(api_config["API_PORT"])

    from hgraph_api.middleware.local_only import check_exposure

    try:
        check_exposure(host)
    except RuntimeError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1

    logger.info("Starting OMS API server on %s:%d (db_dir=%s)", host, port, api_config["API_DB_DIR"])
    uvicorn.run(
        "hgraph_api.app:create_app",
        factory=True,
        host=host,
        port=port,
        reload=args.reload,
    )
    return 0


# ---------------------------------------------------------------------------
# Subcommand: mcp
# ---------------------------------------------------------------------------
def _add_mcp_parser(subparsers: argparse._SubParsersAction) -> None:
    p = subparsers.add_parser("mcp", help="Start the MCP server that gives an AI agent access to the OMS API")
    p.add_argument("--api-url", type=str, default="http://localhost:8000", help="Base URL of the OMS API")
    p.add_argument(
        "--user-id",
        type=str,
        default="ai-agent",
        help="User ID the agent acts as when the API trusts X-User-Id (development). Against an API that "
        "requires tokens, set OMS_TOKEN_URL, OMS_CLIENT_ID and OMS_CLIENT_SECRET, or OMS_API_TOKEN, instead",
    )
    p.set_defaults(func=_run_mcp)


def _run_mcp(args: argparse.Namespace) -> int:
    import httpx

    from hgraph_api.client_auth import client_auth_from_env
    from hgraph_api.mcp_server import OmsApiTools, build_server

    # The MCP stdio transport owns stdout, so all logging must go to stderr
    for handler in logging.getLogger().handlers:
        if isinstance(handler, logging.StreamHandler) and getattr(handler, "stream", None) is sys.stdout:
            handler.setStream(sys.stderr)

    try:
        auth = client_auth_from_env()
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    # With a token the API takes the agent's identity from it, and ignores X-User-Id
    headers = {} if auth else {"X-User-Id": args.user_id}
    with httpx.Client(base_url=args.api_url, headers=headers, auth=auth, timeout=30.0) as http:
        build_server(OmsApiTools(http)).run("stdio")
    return 0


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(
        prog="hgraph",
        description="hgraph_platform_tools — unified command-line interface",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="Enable debug logging (applies to all subcommands)",
    )

    subparsers = parser.add_subparsers(dest="command")
    _add_book_parser(subparsers)
    _add_entitlements_parser(subparsers)
    _add_static_admin_parser(subparsers)
    _add_notify_parser(subparsers)
    _add_parse_xsd_parser(subparsers)
    _add_party_subscribe_parser(subparsers)
    _add_portfolio_subscribe_parser(subparsers)
    _add_ev_rate_subscribe_parser(subparsers)
    _add_credit_subscribe_parser(subparsers)
    _add_products_parser(subparsers)
    _add_serve_parser(subparsers)
    _add_mcp_parser(subparsers)
    add_admin_parsers(subparsers)

    args = parser.parse_args()

    # Global verbose flag (subcommand-level --verbose also works for book)
    verbose = args.verbose or getattr(args, "verbose", False)
    setup_logging(level="DEBUG" if verbose else "INFO")

    if args.command is None:
        parser.print_help()
        sys.exit(0)

    exit_code = args.func(args)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
