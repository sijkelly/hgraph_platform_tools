"""Credit set-up shared by tests that need an order to pass the credit check."""

from datetime import date

from hg_oap.credit.credit_limit import CreditLimit, CreditLimitType

from hgraph_static_admin.credit_store import init_credit_db, upsert_credit_limit

__all__ = ("grant_credit",)


def grant_credit(
    db: str,
    counterparty: str = "ACME",
    amount: float = 50_000_000.0,
    *,
    limit_type: CreditLimitType = CreditLimitType.BILATERAL,
    expiry_date: date | None = None,
    **fields,
) -> None:
    """Give a counterparty a credit limit in the credit store at ``db``."""
    init_credit_db(db)
    upsert_credit_limit(
        db,
        CreditLimit(
            counterparty_symbol=counterparty,
            limit_type=limit_type,
            limit_amount=amount,
            expiry_date=expiry_date,
            **fields,
        ),
    )
