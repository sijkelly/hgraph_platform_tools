#!/usr/bin/env python3
"""
hgraph_entitlements module: Controls user permissions and handles permission events
using a forward propagated graph approach.
"""

import argparse
import logging
import os
import re
from collections import deque
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from secure_config import config

__all__ = (
    "STATIC_ROLES",
    "EVENT_GRAPH",
    "register_event",
    "dispatch_event",
    "get_db_connection",
    "initialize_db",
    "get_user_role",
    "update_user_role",
    "list_user_roles",
    "remove_user",
    "permission_event_handler",
    "setup_cli",
    "main",
)

logger = logging.getLogger(__name__)

# Static mapping of roles to allowed actions.
# This mapping is hard-coded and changes require a release.
#
# The order API and engine check these (see hgraph_oms.pre_trade and hgraph_api.middleware.auth):
#   view_data      read orders, trades, proposals, credit, parties and portfolios
#   place_order    enter orders and confirm proposals; amend and cancel the orders you entered
#   execute_trade  accept, reject and fill orders; amend (with place_order) and cancel anyone's
#   correct_trade  correct or cancel a booked trade
#   resend_trade   send a trade the ETRM refused to it again; also lets them see the trades
#   propose_order  draft an order for a person to confirm
#   manage_settings  see and change who has which role; change reference prices and exchange rates
#   draft_only     a restriction, not a right: whoever has it can only read and draft, whatever else they
#                  have and whether or not entitlements are enforced
STATIC_ROLES: Dict[str, Set[str]] = {
    "Read_only": {"view_data"},
    "Trader": {"view_data", "execute_trade", "place_order", "correct_trade"},
    "Trading Manager": {"view_data", "execute_trade", "place_order", "correct_trade", "approve_trade"},
    "Ops": {"view_data", "view_logs"},
    "Ops Manager": {"view_data", "view_logs", "manage_ops"},
    "Middle Office": {"view_data", "settle_trade", "resend_trade"},
    "Middle Office Manager": {"view_data", "settle_trade", "approve_settlement", "resend_trade"},
    "FinCon": {"view_data", "view_financials"},
    "FinCon Manager": {"view_data", "view_financials", "approve_financials"},
    "Sales": {"view_data", "place_order", "access_sales_data"},
    "Sales Manager": {"view_data", "place_order", "access_sales_data", "approve_sales"},
    "Production Support": {"view_system_status", "resend_trade"},
    "Production Support Manager": {"view_system_status", "manage_support", "resend_trade"},
    "Dev": {"view_dev_logs"},
    "Dev Manager": {"view_dev_logs", "manage_dev"},
    # Approvers of credit overrides, one approval each; see hgraph_oms.pre_trade.OVERRIDE_ACTIONS
    "Compliance": {"view_data", "approve_override_compliance"},
    "Credit Manager": {"view_data", "approve_override_credit"},
    "Senior Management": {"view_data", "approve_override_senior_management"},
    # Every AI agent's user ID must have this role: it is how the platform knows it is not a person
    "AI Agent": {"view_data", "propose_order", "draft_only"},
    "Super User": {"all_permissions", "manage_settings"},
}

# Forward propagation graph: mapping event names to subscribers (functions)
EVENT_GRAPH: Dict[str, List[Callable[[Any], None]]] = {}


def register_event(event_name: str, handler: Callable[[Any], None]) -> None:
    """Register a handler function for a specific event.

    :param event_name: The name of the event.
    :param handler: Function to call when the event is dispatched.
    """
    EVENT_GRAPH.setdefault(event_name, []).append(handler)


def dispatch_event(event_name: str, payload: Any) -> None:
    """Dispatch an event and propagate it to all registered handlers using a FIFO queue.

    :param event_name: The name of the event.
    :param payload: Data associated with the event.
    """
    queue: deque[Tuple[str, Any]] = deque()
    queue.append((event_name, payload))
    while queue:
        current_event, data = queue.popleft()
        handlers = EVENT_GRAPH.get(current_event, [])
        for handler in handlers:
            handler(data)
            # For simplicity, assume handlers might dispatch further events.
            # In a real system, each handler would call dispatch_event as needed.


def get_db_connection(db_path: str | None = None) -> Any:
    """Create and return a connection to the entitlements database.

    :param db_path: SQLite file path or PostgreSQL URL.  By default, the PostgreSQL database
        configured with ``DATABASE_URL`` (in the tenant's schema), or else the SQLite file
        ``ENTITLEMENTS_DB_PATH``.
    :returns: Database connection object with the ``sqlite3`` connection interface.
    """
    from hgraph_oms.db import connect
    from hgraph_oms.settings import database_target

    if db_path is None:
        db_path = database_target(os.getenv("ENTITLEMENTS_DB_PATH") or config["ENTITLEMENTS_DB_PATH"])
    return connect(db_path)


def initialize_db(conn: Any) -> None:
    """Initialise the entitlements database table if it does not exist.

    :param conn: The database connection.
    """
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS user_entitlements (
            user_id TEXT PRIMARY KEY,
            role TEXT NOT NULL
        )
        """)
    conn.commit()


def get_user_role(conn: Any, user_id: str) -> Optional[str]:
    """Retrieve the role of a user from the entitlements database.

    :param conn: The database connection.
    :param user_id: The unique identifier of the user.
    :returns: The user's role if found; otherwise *None*.
    """
    cursor = conn.cursor()
    cursor.execute("SELECT role FROM user_entitlements WHERE user_id = ?", (user_id,))
    result = cursor.fetchone()
    return result[0] if result else None


def update_user_role(conn: Any, user_id: str, role: str) -> None:
    """Update or insert a user's role in the entitlements database and dispatch an event.

    :param conn: The database connection.
    :param user_id: The unique identifier of the user.
    :param role: The new role for the user.
    :raises ValueError: If *role* is not in ``STATIC_ROLES``.
    """
    cursor = conn.cursor()
    # Validate role using a regex to allow only known roles (for safety)
    if role not in STATIC_ROLES:
        raise ValueError(f"Role '{role}' is not a valid role.")
    cursor.execute(
        """
        INSERT INTO user_entitlements (user_id, role)
        VALUES (?, ?)
        ON CONFLICT(user_id) DO UPDATE SET role=excluded.role
        """,
        (user_id, role),
    )
    conn.commit()
    # Dispatch an event that the user's role has been updated.
    dispatch_event("user_role_updated", {"user_id": user_id, "role": role})


def list_user_roles(conn: Any) -> Dict[str, str]:
    """Return every user's role, by user ID.

    :param conn: The database connection.
    """
    cursor = conn.cursor()
    cursor.execute("SELECT user_id, role FROM user_entitlements ORDER BY user_id")
    return {row[0]: row[1] for row in cursor.fetchall()}


def remove_user(conn: Any, user_id: str) -> bool:
    """Take a user's role away, so that every request they make is refused.

    :param conn: The database connection.
    :param user_id: The unique identifier of the user.
    :returns: Whether they had a role.
    """
    cursor = conn.cursor()
    cursor.execute("DELETE FROM user_entitlements WHERE user_id = ?", (user_id,))
    removed = cursor.rowcount > 0
    conn.commit()
    return removed


def permission_event_handler(payload: Dict[str, Any]) -> None:
    """Example event handler that reacts to user role updates.

    :param payload: Data containing ``user_id`` and new role.
    """
    user_id = payload.get("user_id")
    role = payload.get("role")
    # In a real system, additional propagation (like cache refresh or audit logging) would occur.
    logger.info("User '%s' role updated to '%s'. Allowed actions: %s", user_id, role, STATIC_ROLES.get(role or ""))


def setup_cli() -> argparse.Namespace:
    """Set up the command-line interface for managing user entitlements.

    :returns: Parsed command-line arguments.
    """
    parser = argparse.ArgumentParser(description="Manage hgraph entitlements")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # Command to update a user's role
    update_parser = subparsers.add_parser("update", help="Update a user's role")
    update_parser.add_argument("user_id", type=str, help="User identifier")
    update_parser.add_argument("role", type=str, help="New role for the user")

    # Command to query a user's role
    query_parser = subparsers.add_parser("query", help="Query a user's role")
    query_parser.add_argument("user_id", type=str, help="User identifier")

    return parser.parse_args()


def main() -> None:
    """
    Main function to run the CLI for hgraph entitlements.
    """
    # Register the event handler for user role updates.
    register_event("user_role_updated", permission_event_handler)

    args = setup_cli()
    conn = get_db_connection()
    initialize_db(conn)

    if args.command == "update":
        update_user_role(conn, args.user_id, args.role)
        logger.info("Updated user '%s' to role '%s'.", args.user_id, args.role)
    elif args.command == "query":
        role = get_user_role(conn, args.user_id)
        if role:
            logger.info("User '%s' has role '%s' with allowed actions: %s.", args.user_id, role, STATIC_ROLES.get(role))
        else:
            logger.warning("User '%s' not found.", args.user_id)
    conn.close()


if __name__ == "__main__":
    main()
