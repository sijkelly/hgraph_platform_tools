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
from hgraph_trade.hgraph_trade_model.physical import SUB_INSTRUMENT_TO_LEG_KEY

__all__ = (
    "EtrmProduct",
    "EtrmMapping",
    "parse_etrm_mapping",
    "load_etrm_mapping",
    "contract_key",
    "deal_request",
    "etrm_gaps",
)

REQUEST_VERSION = "1"

_ACTIONS = {NEW: "new", AMEND: "amend", CANCEL: "cancel"}

_LOADS = {"Peak": PEAK, "OffPeak": OFF_PEAK}

# What an extra field on the deal can be filled with
_OPTION, _PHYSICAL, _PHYSICAL_INDEX, _BASIS = "option", "physical", "physical-index", "basis"
_INFO_VALUES = ("tradeId", "version", "portfolio", "book", "trader", "changeReason", "executedAt", "exchange")


@dataclass(frozen=True, kw_only=True)
class EtrmProduct:
    """:param template: The deal template, or type of trade, to book.
    :param index: The ETRM index the floating side settles against.
    :param basis_index: The ETRM index that a basis swap's price is a differential to."""

    template: str
    index: str
    basis_index: str = ""


@dataclass(frozen=True, kw_only=True)
class EtrmMapping:
    """A customer's ETRM names.

    :param deal_status: The status new and changed deals are given, such as ``Pending`` or ``Validated``.
    :param our_party: Our own side of every deal.
    :param counterparties: The ETRM name for each counterparty symbol.
    :param portfolios: The ETRM portfolio for each ``portfolio`` or, more precisely, ``portfolio/book``.
    :param products: Template and index for each product's ``commodity_reference``, followed by ``/peak`` or
        ``/off-peak`` for power delivered only in those hours, and then by its ``pricing`` if it has one
        (``/average``).  An option over the counter ends in ``/option``, and a delivery in ``/physical``,
        or ``/physical-index`` if its price is a differential to the index.  A basis swap ends in ``/basis``.
    :param futures: The instrument for each future and listed option, by exchange and contract code: ``NYMEX NG``,
        or ``NYMEX LN/option`` for an option.
    :param delivery_points: The ETRM's location for each physical product's ``delivery_point``.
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
    delivery_points: Mapping[str, str] = field(default_factory=dict)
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
        row = _known(row, ("template", "index", "basis_index"), name)
        products[reference] = EtrmProduct(
            template=_text(row.get("template"), f"{name}: template"),
            index=_text(row.get("index"), f"{name}: index"),
            basis_index=_text(row["basis_index"], f"{name}: basis_index") if "basis_index" in row else "",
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
        delivery_points=_names(data.get("delivery_points", {}), "delivery_points"),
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


def _product_key(reference: str, load: str, pricing: str, form: str = "") -> str:
    return "/".join(part for part in (reference, load, pricing, form) if part) if reference else ""


def _form(product: ProductSpec) -> str:
    """Return the last part of what a product is mapped by, so that it is never booked as a swap by mistake."""
    if product.is_physical:
        return _PHYSICAL_INDEX if product.is_index_priced else _PHYSICAL
    if product.is_basis_swap:
        return _BASIS
    return _OPTION if product.is_option else ""


def _swap_terms(swap: Mapping[str, Any], internal: str, external: str, mapping: EtrmMapping) -> dict[str, Any]:
    is_basis = "floatLeg2" in swap
    # The leg that the buyer pays, and the one they receive
    paid, received = (swap["floatLeg2"], swap["floatLeg1"]) if is_basis else (swap["fixedLeg"], swap["floatingLeg"])
    quantity, payer = paid["notionalQuantity"], paid["payerPartyReference"]["href"]
    periods = swap.get("settlementPeriods")
    load = _LOADS[periods["loadType"]] if periods else ""
    pricing = swap.get("pricing", "")
    key = _product_key(received["commodity"]["instrumentId"], load, pricing, _BASIS if is_basis else "")
    product = _lookup(mapping.products, key, "product")
    total_unit = _lookup(mapping.units, paid["totalNotionalQuantityUnit"], "unit")
    if is_basis:
        if not product.basis_index:
            raise ValueError(f"The ETRM mapping has no basis_index for '{key}'")
        spread = paid["calculation"]["spread"]
        price = {
            "basisIndex": product.basis_index,
            "differential": spread["amount"],
            "currency": spread["currency"],
            "priceUnit": total_unit,
        }
    else:
        fixed = paid["fixedPrice"]
        price = {
            "fixedPrice": fixed["price"],
            "currency": fixed["priceCurrency"],
            "priceUnit": _lookup(mapping.units, fixed["priceUnit"], "unit"),
        }
    if payer not in (internal, external) or internal == external:
        raise ValueError("The trade does not say which side we are on")
    return {
        "template": product.template,
        # The buyer pays the fixed price, or the other index plus the differential, and receives the index
        "buySell": "Buy" if payer == internal else "Sell",
        "startDate": swap["effectiveDate"]["adjustableDate"]["unadjustedDate"],
        "endDate": swap["terminationDate"]["adjustableDate"]["unadjustedDate"],
        "index": product.index,
        **price,
        "quantity": quantity["quantity"],
        "quantityUnit": _lookup(mapping.units, quantity["quantityUnit"], "unit"),
        "quantityFrequency": quantity["quantityFrequency"],
        "totalQuantity": paid["totalNotionalQuantity"],
        "totalQuantityUnit": total_unit,
        **({"pricing": pricing} if pricing else {}),
        **({"settlementPeriods": dict(periods)} if periods else {}),
        **({"months": [dict(month) for month in swap["deliveryMonths"]]} if swap.get("deliveryMonths") else {}),
    }


def _physical_terms(
    deal: Mapping[str, Any], leg: Mapping[str, Any], internal: str, external: str, mapping: EtrmMapping
) -> dict[str, Any]:
    seller = leg["payerPartyReference"]["href"]
    if seller not in (internal, external) or internal == external:
        raise ValueError("The trade does not say which side we are on")
    periods, pricing, floating = deal.get("settlementPeriods"), deal.get("pricing", ""), deal.get("floatingLeg")
    load = _LOADS[periods["loadType"]] if periods else ""
    product = _lookup(
        mapping.products,
        _product_key(deal["commodityReference"], load, pricing, _PHYSICAL_INDEX if floating else _PHYSICAL),
        "product",
    )
    if floating:
        spread = floating["calculation"]["spread"]
        price = {"index": product.index, "differential": spread["amount"], "currency": spread["currency"]}
    else:
        fixed = deal["fixedLeg"]["fixedPrice"]
        price = {"fixedPrice": fixed["price"], "currency": fixed["priceCurrency"]}
    quantity, total = leg["deliveryQuantity"]["physicalQuantity"], leg["deliveryQuantity"]["totalPhysicalQuantity"]
    unit = _lookup(mapping.units, total["quantityUnit"], "unit")
    return {
        "template": product.template,
        "buySell": "Sell" if seller == internal else "Buy",
        "deliveryPoint": _lookup(
            mapping.delivery_points, leg.get("deliveryPoint") or leg.get("deliveryLocation", ""), "delivery point"
        ),
        **({"deliveryTerms": leg["deliveryTerms"]} if leg.get("deliveryTerms") else {}),
        "startDate": deal["effectiveDate"]["adjustableDate"]["unadjustedDate"],
        "endDate": deal["terminationDate"]["adjustableDate"]["unadjustedDate"],
        **price,
        "priceUnit": unit,
        "quantity": quantity["quantity"],
        "quantityUnit": _lookup(mapping.units, quantity["quantityUnit"], "unit"),
        "quantityFrequency": quantity["quantityFrequency"],
        "totalQuantity": total["quantity"],
        "totalQuantityUnit": unit,
        **({"pricing": pricing} if pricing else {}),
        **({"settlementPeriods": dict(periods)} if periods else {}),
        **({"months": [dict(month) for month in deal["deliveryMonths"]]} if deal.get("deliveryMonths") else {}),
    }


def contract_key(exchange: str, contract_code: str, *, option: bool = False) -> str:
    """Return what an exchange's contract is mapped by.  An option can have the same code as its future."""
    return f"{exchange} {contract_code}{'/option' if option else ''}"


def _option_terms(option: Mapping[str, Any], mapping: EtrmMapping) -> dict[str, Any]:
    if option["buySell"] not in ("buy", "sell"):
        raise ValueError("The trade does not say which side we are on")
    terms = {
        "optionType": option["optionType"],
        "exerciseStyle": option["exerciseStyle"],
        "strike": option["strikePrice"],
        "buySell": option["buySell"].capitalize(),
        "premium": option["premium"]["premiumPerUnit"],
        "totalPremium": option["premium"]["totalPremium"],
        "currency": option["paymentCurrency"],
        "priceUnit": _lookup(mapping.units, option["priceUnit"], "unit"),
        "totalQuantity": option["notionalQuantity"]["quantity"],
        "totalQuantityUnit": _lookup(mapping.units, option["notionalQuantity"]["unit"], "unit"),
    }
    if "contractCode" in option:
        return terms | {
            "instrument": _lookup(
                mapping.futures, contract_key(option["exchange"], option["contractCode"], option=True), "listed option"
            ),
            "contractMonth": option["contractMonth"],
            "lots": option["numberOfLots"],
        }
    periods, pricing = option.get("settlementPeriods"), option.get("pricing", "")
    key = _product_key(option["underlyer"], _LOADS[periods["loadType"]] if periods else "", pricing, _OPTION)
    product = _lookup(mapping.products, key, "product")
    quantity = option["deliveryQuantity"]
    return terms | {
        "template": product.template,
        "index": product.index,
        "startDate": option["effectiveDate"],
        "endDate": option["terminationDate"],
        "quantity": quantity["quantity"],
        "quantityUnit": _lookup(mapping.units, quantity["quantityUnit"], "unit"),
        "quantityFrequency": quantity["quantityFrequency"],
        **({"pricing": pricing} if pricing else {}),
        **({"settlementPeriods": dict(periods)} if periods else {}),
        **({"months": [dict(month) for month in option["deliveryMonths"]]} if option.get("deliveryMonths") else {}),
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

    :raises ValueError: If the trade is not a commodity swap, future, option or delivery, or needs a name the mapping does not have.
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
        elif "commodityOption" in economics:
            terms = _option_terms(economics["commodityOption"], mapping)
        else:
            swap = economics["commoditySwap"]  # a delivery is written as one, with a physical leg
            delivery = next((swap[leg] for leg in SUB_INSTRUMENT_TO_LEG_KEY.values() if leg in swap), None)
            if delivery is None:
                terms = _swap_terms(swap, internal, external, mapping)
            else:
                terms = _physical_terms(swap, delivery, internal, external, mapping)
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
    swaps = [product for product in products if not product.is_listed]  # and options over the counter
    futures = [product for product in products if product.is_listed]
    units = {quantity_terms(unit, product).unit for product in swaps for unit in usable_units(product)}
    units |= {product.price_unit for product in futures}
    # A portfolio may be mapped book by book instead
    mapped_portfolios = {name for key in mapping.portfolios for name in (key, key.partition("/")[0])}
    gaps = {
        "counterparties": set(counterparties) - set(mapping.counterparties),
        "portfolios": set(portfolios) - mapped_portfolios,
        "products": {
            _product_key(product.commodity_reference, product.load, product.pricing, _form(product))
            for product in swaps
        }
        - set(mapping.products),
        "futures": {contract_key(p.exchange, p.contract_code, option=p.is_option) for p in futures}
        - set(mapping.futures),
        "delivery_points": {p.delivery_point for p in products if p.is_physical} - set(mapping.delivery_points),
        "units": units - set(mapping.units),
        "traders": set(traders) - set(mapping.traders) if mapping.traders else set(),
    }
    return {kind: tuple(sorted(names)) for kind, names in gaps.items() if names}
