"""Fixtures shared by the API tests."""

import pytest

from hgraph_entitlements.example_code import get_db_connection, initialize_db, update_user_role

_ROLES = {"test-user": "Trader", "trader1": "Trader", "trader2": "Trader", "sales1": "Sales", "ai-agent": "AI Agent"}


@pytest.fixture(autouse=True)
def users(tmp_path_factory):
    """Give the tests' users their roles, and return a function that gives a user another.

    Most tests take one user from entering an order to filling it, so self-filling is allowed here;
    ``test_permissions.py`` covers who may do what, including the default.
    """
    # Its own patches, so that a test calling monkeypatch.undo() keeps its users
    patches = pytest.MonkeyPatch()
    patches.setenv("ENTITLEMENTS_DB_PATH", str(tmp_path_factory.mktemp("entitlements") / "entitlements.db"))
    patches.delenv("API_ENFORCE_ENTITLEMENTS", raising=False)
    patches.setenv("ORDER_ALLOW_SELF_FILL", "true")

    def grant(**roles: str) -> None:
        connection = get_db_connection()
        try:
            initialize_db(connection)
            for user_id, role in roles.items():
                update_user_role(connection, user_id.replace("_", "-"), role)
        finally:
            connection.close()

    grant(**{user.replace("-", "_"): role for user, role in _ROLES.items()})
    yield grant
    patches.undo()
