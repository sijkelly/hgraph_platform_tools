"""
The file that describes a customer: its people, counterparties, portfolios, credit limits and prices.

Pure functions.  Every entry has the fields of the message the matching Kafka feed
takes, so a customer can start from a file and move to feeds without translating
anything.  The whole file is checked before anything is stored, and every mistake is
reported at once: an unknown field or role is an error, never ignored.
"""

import json
import math
import sys
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Iterable, Mapping

from hg_oap.credit.credit_limit import CreditLimit
from hg_oap.parties.party import LegalEntity
from hg_oap.parties.relationship import TradingRelationship
from hg_oap.portfolio.portfolio_info import BookInfo, PortfolioInfo

from hgraph_entitlements import STATIC_ROLES
from hgraph_oms.market_rates import currency_pair
from hgraph_oms.products import ProductSpec, find_product
from hgraph_static_admin.credit_kafka_subscriber import parse_credit_limit_message
from hgraph_static_admin.party_kafka_subscriber import parse_legal_entity_message, parse_relationship_message
from hgraph_static_admin.portfolio_kafka_subscriber import parse_book_message, parse_portfolio_message

__all__ = ("CustomerFileError", "CustomerFile", "KnownNames", "read_customer_file", "parse_customer", "EXAMPLE")

_FIELDS: dict[str, frozenset[str]] = {
    "users": frozenset({"user_id", "role"}),
    "legal_entities": frozenset(
        {"symbol", "name", "classification", "lei", "jurisdiction", "registration_id", "tax_id", "address"}
    ),
    "trading_relationships": frozenset(
        {
            "internal_party_symbol",
            "external_party_symbol",
            "clearing_status",
            "isda",
            "naesb",
            "eei",
            "dropcopy_enabled",
            "internal_portfolio",
            "external_portfolio",
        }
    ),
    "portfolios": frozenset(
        {
            "symbol",
            "name",
            "portfolio_type",
            "owner",
            "base_currency",
            "legal_entity_symbol",
            "status",
            "parent_portfolio_symbol",
        }
    ),
    "books": frozenset(
        {
            "symbol",
            "name",
            "book_type",
            "owner",
            "base_currency",
            "legal_entity_symbol",
            "portfolio_symbol",
            "status",
        }
    ),
    "credit_limits": frozenset(
        {
            "counterparty_symbol",
            "limit_type",
            "limit_amount",
            "limit_currency",
            "effective_date",
            "expiry_date",
            "status",
            "approved_by",
            "last_review_date",
        }
    ),
}
_PRICES = "reference_prices"
_FX = "fx_rates"
_TENANT = "tenant_id"
_FLAGS = frozenset({"dropcopy_enabled", "credit_support_annex"})
_NUMBERS = frozenset({"limit_amount", "threshold_amount"})
# What the party store keeps of each agreement
_AGREEMENTS = {
    "isda": frozenset({"version", "agreement_date", "credit_support_annex", "threshold_amount", "governing_law"}),
    "naesb": frozenset({"version", "agreement_date"}),
    "eei": frozenset({"version", "agreement_date"}),
}


class CustomerFileError(ValueError):
    """The file has mistakes in it. ``problems`` lists every one found."""

    def __init__(self, problems: Iterable[str]):
        self.problems = tuple(problems)
        super().__init__("\n".join(self.problems))


@dataclass(frozen=True, kw_only=True)
class CustomerFile:
    """What a customer file says, checked."""

    tenant_id: str = ""
    users: dict[str, str] = field(default_factory=dict)
    entities: tuple[LegalEntity, ...] = ()
    relationships: tuple[TradingRelationship, ...] = ()
    portfolios: tuple[PortfolioInfo, ...] = ()
    books: tuple[BookInfo, ...] = ()
    limits: tuple[CreditLimit, ...] = ()
    reference_prices: dict[str, float] = field(default_factory=dict)
    fx_rates: dict[str, float] = field(default_factory=dict)


@dataclass(frozen=True, kw_only=True)
class KnownNames:
    """What is stored already, which the file may refer to without repeating it."""

    entities: Mapping[str, LegalEntity] = field(default_factory=dict)
    portfolios: frozenset[str] = frozenset()


def _no_repeats(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    names = [name for name, _value in pairs]
    if repeated := sorted({name for name in names if names.count(name) > 1}):
        raise ValueError(f"{', '.join(repeated)} given more than once")
    return dict(pairs)


def _not_a_number(text: str) -> float:
    raise ValueError(f"{text} is not a number")


def read_customer_file(path: str) -> dict[str, Any]:
    """Read the JSON in a customer file, or on standard input if ``path`` is ``-``.

    :raises CustomerFileError: If it cannot be read, or is not an object.
    """
    try:
        if path == "-":
            text = sys.stdin.read()
        else:
            with open(path, encoding="utf-8") as file:
                text = file.read()
        data = json.loads(text, object_pairs_hook=_no_repeats, parse_constant=_not_a_number)
    except (OSError, ValueError) as exc:
        raise CustomerFileError([f"{path} cannot be read: {exc}"]) from exc
    if not isinstance(data, dict):
        raise CustomerFileError([f"{path} must hold one JSON object"])
    return data


def _check_fields(row: Any, allowed: frozenset[str]) -> None:
    """Check that a row has only known fields, each holding a plain value of the right kind."""
    if not isinstance(row, dict):
        raise ValueError("must be an object")
    if unknown := sorted(set(row) - allowed):
        raise ValueError(f"unknown field {', '.join(unknown)}")
    for name, value in row.items():
        if name in _AGREEMENTS and allowed is _FIELDS["trading_relationships"]:
            try:
                _check_fields(value, _AGREEMENTS[name])
            except ValueError as exc:
                raise ValueError(f"{name}: {exc}") from None
        elif name in _FLAGS:
            if not isinstance(value, bool):
                raise ValueError(f"{name} must be true or false")
        elif name in _NUMBERS:
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value < math.inf:
                raise ValueError(f"{name} must be a number, zero or more")
        elif not isinstance(value, str) or not value.strip() or value != value.strip():
            raise ValueError(f"{name} must be text, with no spaces around it")


def _user(row: dict[str, Any]) -> tuple[str, str]:
    if missing := [name for name in ("user_id", "role") if name not in row]:
        raise ValueError(f"{' and '.join(missing)} must be given")
    if row["role"] not in STATIC_ROLES:
        raise ValueError(f"role '{row['role']}' does not exist (use one of: {', '.join(STATIC_ROLES)})")
    return row["user_id"], row["role"]


def _limit(row: dict[str, Any], entities: Mapping[str, LegalEntity]) -> CreditLimit:
    limit = parse_credit_limit_message(row)[1]
    assert limit is not None
    if limit.counterparty_symbol not in entities:
        raise ValueError(f"counterparty '{limit.counterparty_symbol}' is not one of the legal entities")
    if not limit.approved_by:
        raise ValueError("approved_by must say who approved the limit")
    if len(limit.limit_currency) != 3 or not limit.limit_currency.isalpha() or not limit.limit_currency.isupper():
        raise ValueError(f"limit_currency must be a code such as USD, not '{limit.limit_currency}'")
    return limit


def _upsert(parse: Callable[[dict[str, Any]], tuple[str, Any]]) -> Callable[[dict[str, Any]], Any]:
    return lambda row: parse(row)[1]


class _Reader:
    """Reads the sections of a file, collecting the mistakes rather than stopping at the first."""

    def __init__(self, data: Mapping[str, Any]):
        self.data = data
        self.problems: list[str] = []

    def section(self, name: str, parse: Callable[[dict[str, Any]], Any], key: Callable[[Any], Any]) -> tuple[Any, ...]:
        """Parse a list of entries. ``key`` identifies one, so that the same thing twice is a mistake."""
        rows = self.data.get(name, [])
        if not isinstance(rows, list):
            self.problems.append(f"{name} must be a list")
            return ()
        found: dict[Any, Any] = {}
        for number, row in enumerate(rows, 1):
            try:
                _check_fields(row, _FIELDS[name])
                item = parse({**row, "action": "UPSERT"})
                if key(item) in found:
                    raise ValueError("is in the file twice")
                found[key(item)] = item
            except ValueError as exc:
                self.problems.append(f"{name}, entry {number}{_label(row)}: {exc}")
        return tuple(found.values())

    def rates(self, name: str, resolve: Callable[[str], str]) -> dict[str, float]:
        rows = self.data.get(name, {})
        if not isinstance(rows, dict):
            self.problems.append(f'{name} must look like {{"NAME": 1.23}}')
            return {}
        found: dict[str, float] = {}
        for text, value in rows.items():
            try:
                resolved = resolve(text)
                if resolved in found:
                    raise ValueError("is in the file twice, under another name")
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < math.inf:
                    raise ValueError("must be a number above zero")
                found[resolved] = float(value)
            except ValueError as exc:
                self.problems.append(f"{name}, {text}: {exc}")
        return found

    def refers(self, section: str, items: Iterable[Any], attribute: str, known: Iterable[str], what: str) -> None:
        """Check that a reference from one entry to another leads somewhere."""
        names = set(known)
        for item in items:
            target = getattr(item, attribute)
            if target is not None and target not in names:
                self.problems.append(f"{section}, {item.symbol}: {attribute} '{target}' is not one of the {what}")


def _label(row: Any) -> str:
    if not isinstance(row, dict):
        return ""
    name = next((row[k] for k in ("user_id", "symbol", "counterparty_symbol", "external_party_symbol") if k in row), "")
    return f" ({name})" if name else ""


def parse_customer(
    data: Mapping[str, Any],
    *,
    products: tuple[ProductSpec, ...],
    known: KnownNames = KnownNames(),
) -> CustomerFile:
    """Check a customer file and turn it into the objects to store.

    :param data: The file's contents.
    :param products: The deployment's product list, which reference prices must be for.
    :param known: What is stored already.
    :raises CustomerFileError: With every mistake found.
    """
    reader = _Reader(data)
    if unknown := sorted(set(data) - set(_FIELDS) - {_PRICES, _FX, _TENANT}):
        reader.problems.append(f"unknown section {', '.join(unknown)}")
    tenant = data.get(_TENANT, "")
    if not isinstance(tenant, str):
        reader.problems.append(f"{_TENANT} must be text")

    users = dict(reader.section("users", _user, lambda user: user[0]))
    entities = reader.section("legal_entities", _upsert(parse_legal_entity_message), lambda e: e.symbol)
    all_entities = {**known.entities, **{e.symbol: e for e in entities}}
    relationships = reader.section(
        "trading_relationships",
        lambda row: parse_relationship_message(row, "", find_entity=all_entities.get)[1],
        lambda r: (r.internal_party.symbol, r.external_party.symbol),
    )
    portfolios = reader.section("portfolios", _upsert(parse_portfolio_message), lambda p: p.symbol)
    books = reader.section("books", _upsert(parse_book_message), lambda b: b.symbol)
    limits = reader.section(
        "credit_limits", lambda row: _limit(row, all_entities), lambda c: (c.counterparty_symbol, c.limit_type)
    )

    portfolio_names = {p.symbol for p in portfolios} | known.portfolios
    reader.refers("portfolios", portfolios, "parent_portfolio_symbol", portfolio_names, "portfolios")
    reader.refers("portfolios", portfolios, "legal_entity_symbol", all_entities, "legal entities")
    reader.refers("books", books, "portfolio_symbol", portfolio_names, "portfolios")
    reader.refers("books", books, "legal_entity_symbol", all_entities, "legal entities")

    prices = reader.rates(_PRICES, lambda name: find_product(name, products).name)
    fx_rates = reader.rates(_FX, _pair)
    for pair in fx_rates:
        base, _, quote = pair.partition("/")
        if base < quote and f"{quote}/{base}" in fx_rates:
            reader.problems.append(f"{_FX}: give either {pair} or {quote}/{base}, not both")

    if reader.problems:
        raise CustomerFileError(reader.problems)
    return CustomerFile(
        tenant_id=tenant,
        users=users,
        entities=entities,
        relationships=relationships,
        portfolios=portfolios,
        books=books,
        limits=limits,
        reference_prices=prices,
        fx_rates=fx_rates,
    )


def _pair(text: str) -> str:
    pair = currency_pair(text)
    if not pair:
        raise ValueError("must be a pair of currency codes such as EUR/USD")
    return pair


# A file to start from. The names are made up.
EXAMPLE: dict[str, Any] = {
    "tenant_id": "",
    "users": [
        {"user_id": "sam.sales@example.com", "role": "Sales"},
        {"user_id": "terry.trader@example.com", "role": "Trader"},
        {"user_id": "casey.credit@example.com", "role": "Credit Manager"},
        {"user_id": "order-agent", "role": "AI Agent"},
    ],
    "legal_entities": [
        {"symbol": "OURDESK", "name": "Our Trading Desk Ltd", "classification": "SD", "jurisdiction": "UK"},
        {"symbol": "ACME", "name": "ACME Energy Corp", "classification": "NFEU", "jurisdiction": "US"},
    ],
    "trading_relationships": [
        {
            "internal_party_symbol": "OURDESK",
            "external_party_symbol": "ACME",
            "clearing_status": "Bilateral",
            "isda": {"version": "2002", "credit_support_annex": True, "governing_law": "English"},
        }
    ],
    "portfolios": [{"symbol": "GAS", "name": "Gas trading", "portfolio_type": "Trading", "base_currency": "USD"}],
    "books": [{"symbol": "GAS-1", "name": "Gas book 1", "book_type": "Trading", "portfolio_symbol": "GAS"}],
    "credit_limits": [
        {
            "counterparty_symbol": "ACME",
            "limit_type": "Bilateral",
            "limit_amount": 50000000,
            "limit_currency": "USD",
            "expiry_date": date(date.today().year + 1, 12, 31).isoformat(),
            "approved_by": "Credit committee",
        }
    ],
    "reference_prices": {"Henry Hub Natural Gas": 4.0},
    "fx_rates": {"EUR/USD": 1.1},
}
