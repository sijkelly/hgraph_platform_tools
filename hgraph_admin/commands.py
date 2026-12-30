"""
The ``hgraph-tools customer``, ``prices``, ``backup`` and ``replay`` commands.

Imports happen inside the commands, so that ``hgraph-tools`` works without the API's
optional dependencies when these are not used.
"""

import argparse
import getpass
import json
import logging
import os
import sys

__all__ = ("add_admin_parsers",)


def _add_db_dir(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--db-dir", type=str, default=None, help="The API's database directory (default: API_DB_DIR); SQLite only"
    )


def _add_by(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--by", type=str, default=None, help="Your name, recorded with prices (default: login name)")


def add_admin_parsers(subparsers: argparse._SubParsersAction) -> None:
    """Add the administration commands to ``hgraph-tools``."""
    customer = subparsers.add_parser("customer", help="Set up a customer and check a deployment is ready")
    commands = customer.add_subparsers(dest="customer_command", required=True)

    example = commands.add_parser("example", help="Print a customer file to start from")
    example.set_defaults(func=_run_example)

    setup = commands.add_parser("setup", help="Check a customer file and store what is in it")
    setup.add_argument("--file", type=str, required=True, help="The customer file (JSON), or - for standard input")
    setup.add_argument("--check", action="store_true", help="Say what would change, and change nothing")
    _add_db_dir(setup)
    _add_by(setup)
    setup.set_defaults(func=_run_setup)

    status = commands.add_parser("status", help="Say what would stop this deployment from trading")
    _add_db_dir(status)
    status.set_defaults(func=_run_status)

    prices = subparsers.add_parser("prices", help="Reference prices and exchange rates for the credit check")
    price_commands = prices.add_subparsers(dest="prices_command", required=True)
    listing = price_commands.add_parser("list", help="List them, with who set each and when")
    _add_db_dir(listing)
    listing.set_defaults(func=_run_prices_list)
    setting = price_commands.add_parser("set", help="Set one; it applies from the next order")
    setting.add_argument("name", help="A product, or a currency pair such as EUR/USD")
    setting.add_argument("value", type=float, help="The price in the product's own unit and currency, or the rate")
    _add_db_dir(setting)
    _add_by(setting)
    setting.set_defaults(func=_run_prices_set)
    removing = price_commands.add_parser("remove", help="Remove one, so that the settings apply again")
    removing.add_argument("name", help="A product, or a currency pair such as EUR/USD")
    _add_db_dir(removing)
    removing.set_defaults(func=_run_prices_remove)

    replaying = subparsers.add_parser(
        "replay", help="Decide every recorded order message again, and say where this version differs"
    )
    _add_db_dir(replaying)
    replaying.add_argument("--timings", action="store_true", help="Show how long each part of the engine took")
    replaying.set_defaults(func=_run_replay)

    backup = subparsers.add_parser("backup", help="Back a deployment up to one file, and restore it")
    backup_commands = backup.add_subparsers(dest="backup_command", required=True)
    create = backup_commands.add_parser("create", help="Write a backup and check it; the API can stay running")
    create.add_argument("--to", type=str, required=True, help="The directory to write it to")
    create.add_argument("--keep", type=int, default=None, help="Then delete all but this many of the newest")
    _add_db_dir(create)
    create.set_defaults(func=_run_backup_create)
    verify = backup_commands.add_parser("verify", help="Check that a backup is complete and can be used")
    verify.add_argument("file", help="The backup")
    verify.set_defaults(func=_run_backup_verify)
    restore = backup_commands.add_parser(
        "restore", help="Restore a backup to an empty deployment, with the API stopped"
    )
    restore.add_argument("file", help="The backup")
    _add_db_dir(restore)
    restore.set_defaults(func=_run_backup_restore)


def _db_dir(args: argparse.Namespace) -> str:
    from hgraph_api.config import api_config

    if not args.verbose:  # that each store was opened is noise around what these commands print
        logging.getLogger("hgraph_static_admin").setLevel(logging.WARNING)
    return args.db_dir or os.getenv("API_DB_DIR") or api_config["API_DB_DIR"]


def _by(args: argparse.Namespace) -> str:
    if args.by:
        return args.by
    try:
        return getpass.getuser()
    except (KeyError, OSError):  # a container user with no login name
        return "unknown"


def _fail(problems: object) -> int:
    print(problems, file=sys.stderr)
    return 1


# ---------------------------------------------------------------------------
# customer
# ---------------------------------------------------------------------------


def _run_example(_args: argparse.Namespace) -> int:
    from hgraph_admin.customer_file import EXAMPLE

    print(json.dumps(EXAMPLE, indent=2))
    return 0


def _run_setup(args: argparse.Namespace) -> int:
    from hgraph_admin.customer_file import read_customer_file
    from hgraph_admin.customer_setup import Stores, plan_changes, read_customer

    try:
        data = read_customer_file(args.file)
        stores = Stores(_db_dir(args))
        changes = plan_changes(read_customer(data, stores), stores, set_by=_by(args))
    except (ValueError, RuntimeError) as exc:
        return _fail(f"{exc}\n\nNothing was changed.")
    for change in changes:
        if not args.check:
            change.apply()
        print(f"  {change.description}")
    if not changes:
        print("Nothing to change: everything in the file is already stored.")
    elif args.check:
        print(f"\n{len(changes)} change(s) to make. Nothing was changed: run it again without --check.")
        return 0
    else:
        print(f"\n{len(changes)} change(s) made.")
    print()
    return _print_readiness(stores)


def _run_status(args: argparse.Namespace) -> int:
    from hgraph_admin.customer_setup import Stores

    try:
        stores = Stores(_db_dir(args))
    except (ValueError, RuntimeError) as exc:
        return _fail(exc)
    return _print_readiness(stores)


def _print_readiness(stores) -> int:
    from hgraph_admin.customer_setup import readiness

    try:
        result = readiness(stores)
    except (ValueError, RuntimeError) as exc:
        return _fail(f"Not ready: the API will not start. {exc}")
    print("Not ready to trade:" if result.blockers else "Ready to trade.")
    for blocker in result.blockers:
        print(f"  - {blocker}")
    if result.warnings:
        print("\nWorth checking:")
        for warning in result.warnings:
            print(f"  - {warning}")
    return 1 if result.blockers else 0


# ---------------------------------------------------------------------------
# prices
# ---------------------------------------------------------------------------


def _price_name(text: str) -> tuple[str, str]:
    """Return the kind of rate a name is for, and the name it is stored under."""
    from hgraph_oms.market_rates import FX, PRICE, currency_pair
    from hgraph_oms.products import find_product, products_from_settings

    if pair := currency_pair(text):
        return FX, pair
    return PRICE, find_product(text, products_from_settings()).name


def _run_prices_list(args: argparse.Namespace) -> int:
    from hgraph_admin.customer_setup import Stores
    from hgraph_api.services.credit_rules import credit_rules_from_settings

    try:
        stored = Stores(_db_dir(args)).rates.all()
        settings = credit_rules_from_settings()
    except (ValueError, RuntimeError) as exc:
        return _fail(exc)
    for rate in stored:
        print(f"{rate.name}\t{rate.value:g}\tset by {rate.set_by} at {rate.updated_at}")
    names = {rate.name for rate in stored}
    for name, value in (*settings.reference_prices, *settings.fx_rates):
        kind_name = _price_name(name)[1]
        base, _, quote = kind_name.partition("/")
        if kind_name not in names and f"{quote}/{base}" not in names:
            print(f"{kind_name}\t{value:g}\tfrom the settings")
    return 0


def _run_prices_set(args: argparse.Namespace) -> int:
    from hgraph_admin.customer_setup import Stores

    try:
        store = Stores(_db_dir(args)).rates
        kind, name = _price_name(args.name)
        before = next((rate.value for rate in store.all() if (rate.kind, rate.name) == (kind, name)), None)
        store.set(kind, name, args.value, set_by=_by(args))
    except (ValueError, RuntimeError) as exc:
        return _fail(exc)
    print(f"{name} is now {args.value:g}" + (f" (was {before:g})" if before is not None else ""))
    return 0


def _run_prices_remove(args: argparse.Namespace) -> int:
    from hgraph_admin.customer_setup import Stores

    try:
        store = Stores(_db_dir(args)).rates
        kind, name = _price_name(args.name)
    except (ValueError, RuntimeError) as exc:
        return _fail(exc)
    if not store.remove(kind, name):
        return _fail(f"No value is stored for {name}")
    print(f"Removed {name}: the settings apply again")
    return 0


# ---------------------------------------------------------------------------
# backup
# ---------------------------------------------------------------------------


def _print_backup(summary) -> None:
    print(f"  Taken at   {summary.created_at}" + (f" for {summary.tenant_id}" if summary.tenant_id else ""))
    print(f"  Orders     {summary.orders:,}")
    print(f"  Trades     {summary.rows.get('trade_versions', 0):,} (with corrections), in {summary.files:,} files")
    print(f"  Users      {summary.rows.get('user_entitlements', 0):,}")
    print(f"  All rows   {sum(summary.rows.values()):,}")
    if summary.left_out:
        print(f"  Left out   {', '.join(summary.left_out)}: not the platform's tables, or not used by the API")


def _run_replay(args: argparse.Namespace) -> int:
    from hgraph_api.services.order_engine import ORDER_EVENTS_DB, order_db_target
    from hgraph_oms.decision_replay import replay_decisions
    from hgraph_oms.engine_graph import NodeWork

    work: dict[str, NodeWork] | None = {} if args.timings else None
    try:
        report = replay_decisions(order_db_target(None, _db_dir(args), ORDER_EVENTS_DB), work=work)
    except ValueError as exc:
        return _fail(exc)
    print(f"Decided {report.checked:,} order messages again.")
    if report.hgraph_versions:
        print(f"They were first decided on hgraph {', '.join(report.hgraph_versions)}.")
    if report.not_recorded:
        print(f"Left out {report.not_recorded:,} earlier ones: what they were checked against was not recorded yet.")
    if work:
        print(f"{'Part of the engine':<20}{'runs':>10}{'total ms':>12}{'ms a run':>12}")
        for name, node in sorted(work.items(), key=lambda item: -item[1].seconds):
            each = node.seconds / node.runs if node.runs else 0.0
            print(f"{name:<20}{node.runs:>10,}{node.seconds * 1000:>12,.1f}{each * 1000:>12,.3f}")
    for difference in report.differences:
        print(f"- {difference}")
    if report.differences:
        return _fail(f"{len(report.differences):,} would be decided differently by this version")
    print("Every decision is the same.")
    return 0


def _run_backup_create(args: argparse.Namespace) -> int:
    from hgraph_admin.backup import BackupError, create_backup, prune_backups

    try:
        summary = create_backup(_db_dir(args), args.to)
        print(f"Backed up to {summary.path} and checked it:")
        _print_backup(summary)
        if args.keep is not None:
            for name in prune_backups(args.to, args.keep):
                print(f"Deleted the older backup {name}")
    except Exception as exc:
        return _fail(str(exc) if isinstance(exc, BackupError) else f"The backup failed: {type(exc).__name__}: {exc}")
    return 0


def _run_backup_verify(args: argparse.Namespace) -> int:
    from hgraph_admin.backup import BackupError, verify_backup

    try:
        summary = verify_backup(args.file)
    except BackupError as exc:
        return _fail(exc)
    print(f"{args.file} is complete, and its orders can be rebuilt:")
    _print_backup(summary)
    return 0


def _run_backup_restore(args: argparse.Namespace) -> int:
    from hgraph_admin.backup import BackupError, restore_backup

    try:
        summary = restore_backup(args.file, _db_dir(args))
    except Exception as exc:
        reason = str(exc) if isinstance(exc, BackupError) else f"The restore failed: {type(exc).__name__}: {exc}"
        return _fail(f"{reason}\n\nNothing was restored.")
    print(f"Restored {args.file}:")
    _print_backup(summary)
    print("\nTrades that had not been acknowledged when it was taken are sent when the API starts.")
    return 0
