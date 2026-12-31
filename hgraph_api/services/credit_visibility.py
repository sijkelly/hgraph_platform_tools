"""
Who is not shown credit.

Credit is for Sales and for those who decide on it.  A trader works the order, and is told that credit holds it up but
not by how much.  Whoever entered an order is told why it was refused, trader or not.
"""

import re
from typing import Any, Iterable

__all__ = ("CREDIT_IS_HIDDEN", "hides_credit", "without_credit", "without_credit_figures")

CREDIT_IS_HIDDEN = "Credit is shown to Sales and to those who decide on it, not to traders"
_NO_LIMITS = {"requested_limit": None, "current_limit": None, "reason": "", "decision_reason": ""}
# A number on its own, not one within a name, an ID or a date
_FIGURE = re.compile(r"(?<![\w.,-])\d[\d,]*(?:\.\d+)?(?![\w-])")


def hides_credit(actions: Iterable[str]) -> bool:
    """Whether a role with these actions is a trader's, rather than one that also runs the platform."""
    held = set(actions)
    return "execute_trade" in held and "manage_settings" not in held


def without_credit_figures(text: str) -> str:
    """Take the figures out of a reason that is about credit.  Every reason the credit check gives says "credit"."""
    return _FIGURE.sub("[hidden]", text) if "credit" in text.lower() else text


def without_credit(order: dict[str, Any], user_id: str) -> dict[str, Any]:
    """Return an order, as the API represents it, for somebody who is not shown credit."""
    if user_id in order["entered_by"]:
        return order
    reasons = {name: without_credit_figures(order[name]) for name in ("reason", "credit_hold")}
    approvals = [{**approval, "reason": ""} for approval in order["credit_approvals"]]  # free text, so it may have some
    # Its status stays, as it says when the order can be accepted
    extension = order["credit_extension"] and {**order["credit_extension"], **_NO_LIMITS}
    return {**order, **reasons, "credit_approvals": approvals, "credit_extension": extension}
