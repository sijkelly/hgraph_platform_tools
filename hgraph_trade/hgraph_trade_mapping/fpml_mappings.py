"""
fpml_mappings.py

This module defines mappings from hgraph-specific trade data fields to FpML-compliant keys
and provides utility functions for converting raw trade data into an FpML-like structure.

Instrument-to-sub-instrument mappings have been moved to instrument_mappings.py.
"""

import json
from typing import Dict, Any
from hgraph_trade.hgraph_trade_mapping.instrument_mappings import map_pricing_instrument

__all__ = (
    "map_hgraph_to_fpml",
    "HGRAPH_TO_FPML_GLOBAL_MAPPING",
    "HGRAPH_TO_FPML_INSTRUMENT_MAPPING",
    "get_global_mapping",
    "get_instrument_mapping",
)


def map_hgraph_to_fpml(trade_data: Dict[str, Any], mapping: Dict[str, str]) -> Dict[str, Any]:
    """
    Recursively map HGraph trade data keys to their corresponding FpML keys using the provided mapping.

    :param trade_data: Dictionary containing HGraph trade data.
    :param mapping: A dictionary mapping hgraph keys to FpML keys.
    :return: A dictionary with keys converted to FpML format.
    """
    mapped_data = {}
    for key, value in trade_data.items():
        if isinstance(value, dict):
            fpml_key = mapping.get(key, key)
            mapped_data[fpml_key] = map_hgraph_to_fpml(value, mapping)  # Recursive mapping for nested dicts
        else:
            fpml_key = mapping.get(key, key)
            mapped_data[fpml_key] = value
    return mapped_data


# Global field mappings: apply to all instruments
HGRAPH_TO_FPML_GLOBAL_MAPPING = {
    "buy_sell": "buySell",
    "currency": "priceUnit",
    "price_unit": "priceUnit",
    "effective_date": "effectiveDate",
    "termination_date": "terminationDate",
    "qty": "quantity",
    "unit": "unit",
    "commodity": "underlyer",
    "asset": "asset",
    "trade_date": "tradeDate",
    "trade_id": "tradeId",
    "internal_party": "internalParty",
    "external_party": "externalParty",
    "internal_portfolio": "internalPortfolio",
    "external_portfolio": "externalPortfolio",
    "internal_trader": "internalTrader",
    "external_trader": "externalTrader",
}

# Instrument-specific mappings: apply only to particular instruments
HGRAPH_TO_FPML_INSTRUMENT_MAPPING = {
    "swap": {
        "fixed_leg_price": "fixedPrice",
        "float_leg_reference": "referencePrice",
        "reset_dates": "resetDates",
        "float_leg1_reference": "floatLeg1Reference",
        "float_leg1_reset_dates": "floatLeg1ResetDates",
        "float_leg2_reference": "floatLeg2Reference",
        "float_leg2_reset_dates": "floatLeg2ResetDates",
        "float_leg2_spread": "spread",
    },
    "option": {
        "strike_price": "strikePrice",
        "exercise_dates": "exerciseDates",
        "premium_payment_date": "premiumPaymentDate",
        "premium_per_unit": "premiumPerUnit",
        "total_premium": "totalPremium",
        "option_type": "exerciseStyle",
        "contract_code": "contractCode",
        "contract_month": "contractMonth",
        "lots": "numberOfLots",
    },
    "forward": {
        "fixed_price": "fixedPrice",
        "delivery_location": "deliveryLocation",
    },
    "future": {
        "contract_price": "contractPrice",
        "contract_code": "contractCode",
        "contract_month": "contractMonth",
        "lots": "numberOfLots",
        "price_unit": "priceUnit",
        "expiry_date": "expiryDate",
        "exchange": "exchange",
        "delivery_location": "deliveryLocation",
    },
    "physical": {
        "sub_instrument_type": "sub_instrument_type",
        "delivery_point": "deliveryPoint",
        "delivery_location": "deliveryLocation",
        "interconnection_point": "interconnectionPoint",
        "delivery_type": "deliveryType",
        "load_type": "loadType",
        "gas_type": "gasType",
        "oil_type": "oilType",
        "oil_grade": "oilGrade",
        "coal_type": "coalType",
        "bullion_type": "bullionType",
        "electricity_type": "electricityType",
        "quantity_unit": "quantityUnit",
        "quantity_frequency": "quantityFrequency",
        "period_multiplier": "periodMultiplier",
        "settlement_currency": "settlementCurrency",
    },
    "swaption": {
        "strike_price": "strikePrice",
        "exercise_dates": "exerciseDates",
        "premium_payment_date": "premiumPaymentDate",
        "premium_per_unit": "premiumPerUnit",
        "total_premium": "totalPremium",
        "premium_currency": "premiumCurrency",
        "option_type": "exerciseStyle",
        "expiration_date": "expirationDate",
        "commencement_date": "commencementDate",
        "swap_effective_date": "swapEffectiveDate",
        "swap_termination_date": "swapTerminationDate",
        "settlement_currency": "settlementCurrency",
    },
    "fx": {
        "trade_date": "tradeDate",
        "settlement_date": "settlementDate",
        "currency_pair": "currencyPair",
        "notional_amount": "notionalAmount",
        "rate": "rate",
    },
    "cash": {
        "payment_date": "paymentDate",
        "payment_amount": "amount",
        "payment_currency": "paymentCurrency",
        "cash_flow_type": "cashFlowType",
        "payer_party": "payerPartyReference",
        "receiver_party": "receiverPartyReference",
        "related_trade_id": "relatedTradeId",
        "description": "description",
    },
}


def get_global_mapping() -> Dict[str, str]:
    """
    Retrieve the global field mapping that applies to all instruments.
    """
    return HGRAPH_TO_FPML_GLOBAL_MAPPING


def get_instrument_mapping(instrument: str) -> Dict[str, str]:
    """
    Retrieve the mapping specific to an instrument.

    :param instrument: The name of the instrument (e.g., "swap", "option").
    :return: The instrument-specific mapping dictionary.
    """
    return HGRAPH_TO_FPML_INSTRUMENT_MAPPING.get(instrument, {})
