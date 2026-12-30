"""
Turns a booked trade message into a request to book a deal in the ETRM.

The ETRM identifies counterparties, portfolios, price indexes and units by names each customer has chosen,
and books a deal from one of the customer's own templates, or on an instrument if it is a future.
:class:`EtrmMapping` holds those names, and :func:`deal_request` applies them.  Nothing is guessed: a trade that
needs a name the mapping does not have cannot be sent until someone adds it.

The request is this platform's own format and the same for every ETRM.  The customer's side turns it into a deal,
with a small script or an import mapping.  What it must do is in ``docs/etrm.md``.
"""

import json
from dataclasses import dataclass, field, fields
from typing import Any, Iterable, Mapping

from hgraph_oms.power_hours import OFF_PEAK, PEAK
from hgraph_oms.products import ProductSpec, quantity_terms, usable_units
from hgraph_oms.trades import AMEND, CANCEL, NEW

__all__ = ("EtrmProduct", "EtrmMapping", "parse_etrm_mapping", "load_etrm_mapping", "deal_request", "etrm_gaps")

REQUEST_VERSION = "1"

_ACTIONS = {NEW: "new", AMEND: "amend", CANCEL: "cancel"}

_LOADS = {"Peak": PEAK, "OffPeak": OFF_PEAK}

# What an extra field on the deal can be filled with
_INFO_VALUES = ("tradeId", "version", "portfolio", "book", "trader", "changeReason", "executedAt", "exchange")


@dataclass(frozen=True, kw_only=True)
class EtrmProduct:
    """:param template: The deal template, or type of trade, to book.
    :param index: The ETRM index the floating side settles against."""

    template: str
    index: str


@dataclass(frozen=True, kw_only=True)
class EtrmMapping:
    """A customer's ETRM names.

    :param deal_status: The status new and changed deals are given, such as ``Pending`` or ``Validated``.
    :param our_party: Our own side of every deal.
    :param counterparties: The ETRM name for each counterparty symbol.
    :param portfolios: The ETRM portfolio for each ``portfolio`` or, more precisely, ``portfolio/book``.
    :param products: Template and index for each product's ``commodity_reference``, followed by ``/peak`` or
        ``/off-peak`` for power delivered only in those hours, and then by its ``pricing`` if it has one
        (``/average``).
    :param futures: The instrument for each future, by exchange and contract code (``NYMEX NG``).
    :param units: The ETRM's name for each unit.
    :param traders: The ETRM name for each user ID.  Empty: deals are sent without a trader.
    :param extra_fields: Extra fields to fill on the deal: the ETRM field name, and which of our values goes in it.
    """

    deal_status: str
    our_party: str
    counterparties: Mapping[str, str]
    portfolios: Mapping[str, str]
    products: Mapping[str, EtrmProduct]
    units: Mapping[str, str]
    futures: Mapping[str, str] = field(default_factory=dict)
    traders: Mapping[str, str] = field(default_factory=dict)
    extra_fields: Mapping[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# The mapping file
# ---------------------------------------------------------------------------


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be text and not empty")
    return value.strip()


def _names(value: Any, name: str) -> dict[str, str]:
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be an object of names")
    return {key: _text(item, f"{name}: {key}") for key, item in value.items()}


def _known(value: Any, allowed: Iterable[str], name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be an object")
    if unknown := sorted(set(value) - set(allowed)):
        raise ValueError(f"{name} has unknown entries: {', '.join(unknown)}")
    return value


def parse_etrm_mapping(data: Any) -> EtrmMapping:
    """Check a mapping read from JSON.

    :raises ValueError: If anything is missing, unknown or not text.
    """
    data = _known(data, (f.name for f in fields(EtrmMapping)), "The mapping")
    required = ("deal_status", "our_party", "counterparties", "portfolios", "products", "units")
    if missing := [name for name in required if name not in data]:
        raise ValueError(f"The mapping needs {', '.join(missing)}")
    if not isinstance(data["products"], dict):
        raise ValueError("products must be an object")
    products = {}
    for reference, row in data["products"].items():
        name = f"products: {reference}"
        row = _known(row, ("template", "index"), name)
        products[reference] = EtrmProduct(
            template=_text(row.get("template"), f"{name}: template"), index=_text(row.get("index"), f"{name}: index")
        )
    extra_fields = _names(data.get("extra_fields", {}), "extra_fields")
    if unknown := sorted(set(extra_fields.values()) - set(_INFO_VALUES)):
        raise ValueError(f"extra_fields can hold {', '.join(_INFO_VALUES)}, not {', '.join(unknown)}")
    return EtrmMapping(
        deal_status=_text(data["deal_status"], "deal_status"),
        our_party=_text(data["our_party"], "our_party"),
        counterparties=_names(data["counterparties"], "counterparties"),
        portfolios=_names(data["portfolios"], "portfolios"),
        products=products,
        units=_names(data["units"], "units"),
        futures=_names(data.get("futures", {}), "futures"),
        traders=_names(data.get("traders", {}), "traders"),
        extra_fields=extra_fields,
    )


def load_etrm_mapping(path: str) -> EtrmMapping:
    """Read a customer's mapping from a JSON file.

    :raises ValueError: If it cannot be read or is not a valid mapping.
    """
    try:
        with open(path, encoding="utf-8") as file:
            return parse_etrm_mapping(json.load(file))
    except (OSError, ValueError) as exc:
        raise ValueError(f"The ETRM mapping {path} cannot be used: {exc}") from exc


# ---------------------------------------------------------------------------
# Trade message -> deal request
# ---------------------------------------------------------------------------


def _lookup(names: Mapping[str, Any], key: str, what: str) -> Any:
    if not key:
        raise ValueError(f"The trade has no {what}, and the ETRM needs one")
    if key not in names:
        raise ValueError(f"The ETRM mapping has no {what} '{key}'")
    return names[key]


def _portfolio(mapping: EtrmMapping, portfolio: str, book: str) -> str:
    in_book = mapping.portfolios.get(f"{portfolio}/{book}") if portfolio and book else None
    return in_book or _lookup(mapping.portfolios, portfolio, "portfolio")


def _product_key(reference: str, load: str, pricing: str) -> str:
    return "/".join(part for part in (reference, load, pricing) if part) if reference else ""


def _swap_terms(swap: Mapping[str, Any], internal: str, external: str, mapping: EtrmMapping) -> dict[str, Any]:
    fixed = swap["fixedLeg"]
    price, quantity = fixed["fixedPrice"], fixed["notionalQuantity"]
    payer = fixed["payerPartyReference"]["href"]
    periods = swap.get("settlementPeriods")
    load = _LOADS[periods["loadType"]] if periods else ""
    pricing = swap.get("pricing", "")
    key = _product_key(swap["floatingLeg"]["commodity"]["instrumentId"], load, pricing)
    product = _lookup(mapping.products, key, "product")
    if payer not in (internal, external) or internal == external:
        raise ValueError("The trade does not say which side we are on")
    return {
        "template": product.template,
        # The buyer pays the fixed price and receives the index
        "buySell": "Buy" if payer == internal else "Sell",
        "startDate": swap["effectiveDate"]["adjustableDate"]["unadjustedDate"],
        "endDate": swap["terminationDate"]["adjustableDate"]["unadjustedDate"],
        "index": product.index,
        "fixedPrice": price["price"],
        "currency": price["priceCurrency"],
        "priceUnit": _lookup(mapping.units, price["priceUnit"], "unit"),
        "quantity": quantity["quantity"],
        "quantityUnit": _lookup(mapping.units, quantity["quantityUnit"], "unit"),
        "quantityFrequency": quantity["quantityFrequency"],
        "totalQuantity": fixed["totalNotionalQuantity"],
        "totalQuantityUnit": _lookup(mapping.units, fixed["totalNotionalQuantityUnit"], "unit"),
        **({"pricing": pricing} if pricing else {}),
        **({"settlementPeriods": dict(periods)} if periods else {}),
        **({"months": [dict(month) for month in swap["deliveryMonths"]]} if swap.get("deliveryMonths") else {}),
    }


def _future_terms(future: Mapping[str, Any], mapping: EtrmMapping) -> dict[str, Any]:
    if future["buySell"] not in ("buy", "sell"):
        raise ValueError("The trade does not say which side we are on")
    quantity = future["notionalQuantity"]
    return {
        "instrument": _lookup(mapping.futures, f"{future['exchange']} {future['contractCode']}", "future"),
        "contractMonth": future["contractMonth"],
        "buySell": future["buySell"].capitalize(),
        "lots": future["numberOfLots"],
        "price": future["contractPrice"],
        "currency": future["paymentCurrency"],
        "priceUnit": _lookup(mapping.units, future["priceUnit"], "unit"),
        "totalQuantity": quantity["quantity"],
        "totalQuantityUnit": _lookup(mapping.units, quantity["unit"], "unit"),
    }


def deal_request(message: Mapping[str, Any], mapping: EtrmMapping) -> dict[str, Any]:
    """Convert a booked trade message into a deal request.

    ``reference`` is the same on every version of a trade, so the ETRM side can find the deal again.

    :raises ValueError: If the trade is not a commodity swap or future, or needs a name the mapping does not have.
    """
    try:
        action = _ACTIONS[message["messageHeader"]["messageType"]]
        header = message["tradeHeader"]["tradeHeader"]
        economics = message["tradeEconomics"]
        internal, external = (header["parties"][0]["internalParty"], header["parties"][1]["externalParty"])
        portfolio, book = header["portfolio"]["internalPortfolio"], header["book"]["internalBook"]
        values = {
            "tradeId": header["partyTradeIdentifier"]["tradeId"],
            "version": header["partyTradeIdentifier"]["version"],
            "portfolio": portfolio,
            "book": book,
            "trader": header["trader"]["internalTrader"],
            "changeReason": header.get("changeReason", ""),
            # Not on trades booked before they were added
            "executedAt": header.get("executedAt", ""),
            "exchange": header.get("exchange", ""),
        }
        if "commodityFuture" in economics:
            terms = _future_terms(economics["commodityFuture"], mapping)
        else:
            terms = _swap_terms(economics["commoditySwap"], internal, external, mapping)
        request = {
            "requestVersion": REQUEST_VERSION,
            "action": action,
            "reference": values["tradeId"],
            "version": values["version"],
            "changeReason": values["changeReason"],
            "dealStatus": mapping.deal_status,
            "tradeDate": header["tradeDate"],
            "executedAt": values["executedAt"],
            "exchange": values["exchange"],
            "ourParty": mapping.our_party,
            "counterparty": _lookup(mapping.counterparties, external, "counterparty"),
            "portfolio": _portfolio(mapping, portfolio, book),
            **terms,
            "extraFields": {name: str(values[value]) for name, value in mapping.extra_fields.items()},
        }
    except (KeyError, IndexError, TypeError) as exc:
        raise ValueError(f"The trade message is not one that can go to the ETRM: {type(exc).__name__} {exc}") from exc
    if mapping.traders:
        request["trader"] = _lookup(mapping.traders, values["trader"], "trader")
    return request


def etrm_gaps(
    mapping: EtrmMapping,
    *,
    counterparties: Iterable[str],
    portfolios: Iterable[str],
    products: Iterable[ProductSpec],
    traders: Iterable[str],
) -> dict[str, tuple[str, ...]]:
    """Return the names this deployment uses that the mapping does not have, by kind."""
    products = tuple(products)
    swaps = [product for product in products if not product.is_future]
    futures = [product for product in products if product.is_future]
    units = {quantity_terms(unit, product).unit for product in swaps for unit in usable_units(product)}
    units |= {product.price_unit for product in futures}
    # A portfolio may be mapped book by book instead
    mapped_portfolios = {name for key in mapping.portfolios for name in (key, key.partition("/")[0])}
    gaps = {
        "counterparties": set(counterparties) - set(mapping.counterparties),
        "portfolios": set(portfolios) - mapped_portfolios,
        "products": {_product_key(product.commodity_reference, product.load, product.pricing) for product in swaps}
        - set(mapping.products),
        "futures": {f"{product.exchange} {product.contract_code}" for product in futures} - set(mapping.futures),
        "units": units - set(mapping.units),
        "traders": set(traders) - set(mapping.traders) if mapping.traders else set(),
    }
    return {kind: tuple(sorted(names)) for kind, names in gaps.items() if names}
