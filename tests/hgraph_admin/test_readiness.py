"""Tests for what would stop a deployment from trading."""

from dataclasses import replace
from datetime import date

import pytest
from hg_oap.credit.credit_limit import CreditLimit, CreditLimitType

from hgraph_admin.readiness import DeploymentState, assess
from hgraph_oms.etrm import EtrmMapping, EtrmProduct
from hgraph_oms.exposure import CreditRules
from hgraph_oms.products import DEFAULT_PRODUCTS
from tests.hgraph_oms.test_futures import FUTURE

TODAY = date(2027, 1, 15)


def _limit(counterparty="ACME", **kwargs) -> CreditLimit:
    return CreditLimit(
        counterparty_symbol=counterparty, limit_type=CreditLimitType.BILATERAL, limit_amount=1e6, **kwargs
    )


READY = DeploymentState(
    users={"sam": "Sales", "terry": "Trader"},
    entities=frozenset({"OURDESK", "ACME"}),
    limits=(_limit(),),
    reported=frozenset({"ACME"}),
    rules=CreditRules(
        reference_prices=tuple((product.name, 1.0) for product in DEFAULT_PRODUCTS), fx_rates=(("EUR/USD", 1.1),)
    ),
    internal_party="OURDESK",
    verified_sign_in=True,
    own_products=True,
    delivers_trades=True,
    confirms_trades=True,
)


def test_a_complete_deployment_has_nothing_to_report():
    result = assess(READY, TODAY)
    assert (result.blockers, result.warnings) == ((), ())


@pytest.mark.parametrize(
    "users,self_fill,blocker",
    [
        ({}, False, "Nobody can enter"),
        ({"sam": "Sales"}, False, "Nobody can accept or fill"),
        ({"bot": "AI Agent", "ro": "Read_only"}, False, "Nobody can enter"),
        ({"terry": "Trader"}, False, "only one is set up"),
        ({"terry": "Trader"}, True, ""),
        ({"terry": "Trader", "tom": "Trader"}, False, ""),
        ({"root": "Super User", "sam": "Sales"}, False, ""),
    ],
)
def test_enough_people_to_trade(users, self_fill, blocker):
    blockers = assess(replace(READY, users=users, allow_self_fill=self_fill), TODAY).blockers
    assert blocker in " ".join(blockers) if blocker else blockers == ()


@pytest.mark.parametrize(
    "limits",
    [(), (_limit(expiry_date=date(2027, 1, 14)),), (_limit(effective_date=date(2027, 1, 16)),)],
)
def test_no_limit_in_force_blocks_trading(limits):
    assert "no counterparty has a credit limit in force" in assess(replace(READY, limits=limits), TODAY).blockers[0]


@pytest.mark.parametrize(
    "change,warning",
    [
        ({"verified_sign_in": False}, "anyone who can reach the API"),
        ({"enforce_entitlements": False}, "Roles are not enforced"),
        ({"entities": READY.entities | {"GLOBEX"}}, "no credit limit in force: GLOBEX"),
        ({"reported": frozenset()}, "every fill counts against its limit"),
        ({"limits_from_file": True}, "switch CREDIT_LIMITS_FROM_FILE off"),
        ({"rules": replace(READY.rules, fx_rates=())}, "no EUR/USD exchange rate"),
        ({"rules": replace(READY.rules, reference_prices=())}, "Market orders will be refused"),
        ({"rules": replace(READY.rules, override_approvals=("compliance",))}, "'compliance' approval"),
        ({"rules": replace(READY.rules, limit_extensions=True)}, "Credit Manager role"),
        ({"own_products": False}, "demo product list"),
        ({"internal_party": "INTERNAL"}, "set INTERNAL_PARTY_ID"),
        ({"internal_party": "OTHER"}, "'OTHER', which is not one of the legal entities"),
        ({"delivers_trades": False}, "set ETRM_URL or TRADE_KAFKA_TOPIC"),
        ({"confirms_trades": False}, "set TRADE_REPLY_KAFKA_TOPIC"),
    ],
)
def test_warnings(change, warning):
    result = assess(replace(READY, **change), TODAY)
    assert result.blockers == ()
    assert any(warning in text for text in result.warnings), result.warnings


def test_an_exchange_contract_without_position_limits_is_warned_of():
    for limits, warned in (((), True), ((("all_months", 100.0),), False)):
        rules = replace(READY.rules, products=(*READY.rules.products, replace(FUTURE, position_limits=limits)))
        warnings = assess(replace(READY, rules=rules), TODAY).warnings
        assert any("no position_limits: Henry Hub Future" in text for text in warnings) is warned


def test_names_missing_from_the_etrm_mapping_are_listed():
    mapping = EtrmMapping(
        deal_status="Pending",
        our_party="US",
        counterparties={"ACME": "ACME BU"},
        portfolios={"GAS": "GAS FIN"},
        products={p.commodity_reference: EtrmProduct(template="T", index="I") for p in DEFAULT_PRODUCTS},
        units={"MMBtu": "MMBTU", "MWh": "MWH", "MW": "MW", "bbl": "BBL"},
        traders={"terry": "TERRY"},
    )
    state = replace(READY, etrm=mapping, portfolios=frozenset({"GAS", "POWER"}))
    portfolios, traders = assess(state, TODAY).warnings
    assert "Trades with these portfolios will not reach the ETRM" in portfolios and portfolios.endswith(": POWER")
    assert "Trades with these traders will not reach the ETRM" in traders and traders.endswith(": sam")


@pytest.mark.parametrize(
    "days,warned", [((), True), ((("2026-02", "2026-01-28"),), True), ((("2099-02", "2099-01-28"),), False)]
)
def test_contracts_with_no_last_trading_days_ahead_are_pointed_out(days, warned):
    listed = replace(FUTURE, last_trading_days=days)
    rules = replace(READY.rules, products=(*DEFAULT_PRODUCTS, listed))
    found = assess(replace(READY, rules=rules), date(2026, 12, 30)).warnings
    assert any("last_trading_days for Henry Hub Future" in warning for warning in found) is warned
