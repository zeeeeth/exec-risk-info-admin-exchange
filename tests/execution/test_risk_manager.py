"""Deterministic risk policy tests: exact budgets, windows and reservations."""

import math
import pytest

from execution.component import ExecutionComponent
from execution.risk_manager import (
    AMOUNT_SCALE, InstrumentLimits, RiskManager, RiskRejected, RollingLimit, UserLimits,
    amount_to_units, price_to_units,
)


class Clock:
    def __init__(self):
        self.now = 0

    def __call__(self):
        return self.now

    def at(self, seconds):
        self.now = int(seconds * 1_000_000_000)


@pytest.mark.parametrize("value,units", [(0.1, 1000), (0.2, 2000), (0.1 + 0.2, 3000),
                                         (0.29, 2900), (0.07, 700), (1.2345, 12345)])
def test_wire_prices_and_caps_have_exact_units(value, units):
    assert price_to_units(value) == units
    assert amount_to_units(value) == units


@pytest.mark.parametrize("value", [-1, math.nan, math.inf, -math.inf])
def test_invalid_amounts_rejected(value):
    with pytest.raises(ValueError):
        amount_to_units(value)


@pytest.mark.parametrize("factory", [lambda: RollingLimit(-1, 1), lambda: RollingLimit(1, 0),
                                    lambda: RollingLimit(1, -1), lambda: UserLimits(-1),
                                    lambda: InstrumentLimits(max_outstanding_amount_units=-1)])
def test_invalid_limits_rejected(factory):
    with pytest.raises(ValueError):
        factory()


def test_user_budget_includes_pending_inserts_across_instruments():
    risk = RiskManager()
    risk.set_user_limits("alice", UserLimits(100))
    risk.check_and_reserve_insert("alice", "AAPL", 60, 1000)
    with pytest.raises(RiskRejected, match="User outstanding"):
        risk.check_and_reserve_insert("alice", "MSFT", 60, 1000)
    assert risk.user_outstanding["alice"] == 60
    risk.check_and_reserve_insert("bob", "AAPL", 60, 1000)
    assert risk.user_outstanding["bob"] == 60


@pytest.mark.parametrize("user_cap,instrument_cap,expected", [(10, 100, "User"), (100, 10, "Instrument")])
def test_both_outstanding_scopes_checked(user_cap, instrument_cap, expected):
    risk = RiskManager()
    risk.set_user_limits("alice", UserLimits(user_cap))
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits(max_outstanding_quantity=instrument_cap))
    risk.check_and_reserve_insert("alice", "AAPL", 10, 1000)
    with pytest.raises(RiskRejected, match=expected):
        risk.check_and_reserve_insert("alice", "AAPL", 1, 1000)


def test_instrument_amount_uses_quantity_and_accepts_exact_fractional_boundary():
    risk = RiskManager()
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits(max_outstanding_amount_units=3000))
    risk.check_and_reserve_insert("alice", "AAPL", 3, price_to_units(0.1))
    with pytest.raises(RiskRejected, match="amount"):
        risk.check_and_reserve_insert("alice", "AAPL", 1, price_to_units(0.1))
    risk.check_and_reserve_insert("alice", "MSFT", 100, 1000)
    assert risk.exposure_for("alice", "AAPL").amount_units == 3000


def test_disabled_caps_still_track_exposure_when_later_enabled():
    risk = RiskManager()
    risk.check_and_reserve_insert("alice", "AAPL", 80, 1000)
    risk.set_user_limits("alice", UserLimits(100))
    with pytest.raises(RiskRejected):
        risk.check_and_reserve_insert("alice", "AAPL", 30, 1000)
    assert risk.user_outstanding["alice"] == 80


def test_message_rate_staggered_partial_expiry_and_exact_boundary():
    clock = Clock()
    risk = RiskManager(clock=clock)
    risk.set_user_limits("alice", UserLimits(message_rate_rolling_limit=RollingLimit(3, 10)))
    for second in (0, 3, 6):
        clock.at(second)
        assert risk.check_message_attempt("alice") is None
    clock.at(10)
    assert risk.check_message_attempt("alice") is None
    assert [e.timestamp_ns for e in risk.message_windows["alice"].entries] == [3_000_000_000, 6_000_000_000, 10_000_000_000]
    clock.at(13)
    assert risk.check_message_attempt("alice") is None


def test_rate_rejected_attempt_counts_until_expiry():
    clock = Clock()
    risk = RiskManager(clock=clock)
    risk.set_user_limits("alice", UserLimits(message_rate_rolling_limit=RollingLimit(1, 10)))
    assert risk.check_message_attempt("alice") is None
    assert risk.check_message_attempt("alice") is not None
    assert risk.message_windows["alice"].total == 2
    assert risk.check_message_attempt("bob") is None
    clock.at(10)
    assert risk.check_message_attempt("alice") is None


@pytest.mark.parametrize("amount", [False, True])
def test_instrument_flow_partial_expiry_and_equality(amount):
    clock = Clock()
    risk = RiskManager(clock=clock)
    limit = RollingLimit(10, 10)
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits(
        order_quantity_rolling_limit=RollingLimit() if amount else limit,
        order_amount_rolling_limit=limit if amount else RollingLimit(),
    ))
    risk.check_and_reserve_insert("alice", "AAPL", 4, AMOUNT_SCALE)
    clock.at(3)
    risk.check_and_reserve_insert("alice", "AAPL", 5, AMOUNT_SCALE)
    clock.at(10)
    risk.check_and_reserve_insert("alice", "AAPL", 5, AMOUNT_SCALE)
    windows = risk.amount_windows if amount else risk.quantity_windows
    assert windows[("alice", "AAPL")].total == 10 * (AMOUNT_SCALE if amount else 1)
    with pytest.raises(RiskRejected):
        risk.check_and_reserve_insert("alice", "AAPL", 1, AMOUNT_SCALE)
    clock.at(20)
    risk.check_and_reserve_insert("alice", "AAPL", 10, AMOUNT_SCALE)


def test_independent_windows_and_failed_admission_do_not_charge_other_metrics():
    clock = Clock()
    risk = RiskManager(clock=clock)
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits(
        order_quantity_rolling_limit=RollingLimit(10, 5),
        order_amount_rolling_limit=RollingLimit(15, 60),
    ))
    risk.check_and_reserve_insert("alice", "AAPL", 10, AMOUNT_SCALE)
    clock.at(6)
    with pytest.raises(RiskRejected, match="order-amount"):
        risk.check_and_reserve_insert("alice", "AAPL", 10, AMOUNT_SCALE)
    assert risk.quantity_windows[("alice", "AAPL")].total == 0
    assert risk.amount_windows[("alice", "AAPL")].total == 10 * AMOUNT_SCALE
    assert risk.user_outstanding["alice"] == 10


def test_book_rejection_releases_exposure_without_refunding_flow():
    risk = RiskManager()
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits(order_quantity_rolling_limit=RollingLimit(10, 60)))
    risk.check_and_reserve_insert("alice", "AAPL", 6, 1000)
    risk.release_outstanding("alice", "AAPL", 6, 1000)
    with pytest.raises(RiskRejected, match="rolling"):
        risk.check_and_reserve_insert("alice", "AAPL", 6, 1000)
    assert risk.user_outstanding["alice"] == 0


def test_window_changes_reset_only_changed_metric_and_positive_limit_changes_retain_history():
    risk = RiskManager()
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits(
        order_quantity_rolling_limit=RollingLimit(10, 5), order_amount_rolling_limit=RollingLimit(10, 60)))
    risk.check_and_reserve_insert("alice", "AAPL", 4, AMOUNT_SCALE)
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits(
        order_quantity_rolling_limit=RollingLimit(8, 5), order_amount_rolling_limit=RollingLimit(8, 60)))
    assert risk.quantity_windows[("alice", "AAPL")].total == 4
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits(
        order_quantity_rolling_limit=RollingLimit(8, 7), order_amount_rolling_limit=RollingLimit(8, 60)))
    assert ("alice", "AAPL") not in risk.quantity_windows
    assert risk.amount_windows[("alice", "AAPL")].total == 4 * AMOUNT_SCALE
    risk.set_instrument_limits("alice", "AAPL", InstrumentLimits())
    assert not risk.amount_windows
    assert risk.user_outstanding["alice"] == 4


def test_user_window_reset_and_positive_limit_change():
    risk = RiskManager()
    risk.set_user_limits("alice", UserLimits(message_rate_rolling_limit=RollingLimit(2, 10)))
    risk.check_message_attempt("alice")
    risk.set_user_limits("alice", UserLimits(message_rate_rolling_limit=RollingLimit(1, 10)))
    assert risk.message_windows["alice"].total == 1
    assert risk.check_message_attempt("alice") is not None
    risk.set_user_limits("alice", UserLimits(message_rate_rolling_limit=RollingLimit(1, 20)))
    assert risk.check_message_attempt("alice") is None


def test_many_fractional_partial_fill_cancel_cycles_leave_exact_zero():
    component = ExecutionComponent()
    component.add_instrument("AAPL", 1)
    for order_id in range(1, 301):
        component.record_insert_as_live("alice", 1, order_id, 3, price_to_units(0.1 + 0.2))
        component.update_live_order_on_trade(1, order_id, 1, order_id)
        assert component.risk_manager.exposure_for("alice", "AAPL").amount_units == 6000
        component.cancel_live_order(1, order_id)
        component.cancel_live_order(1, order_id)
        assert component.risk_manager.exposure_for("alice", "AAPL").amount_units == 0
        assert component.risk_manager.user_outstanding["alice"] == 0


def test_seeded_immediate_fill_does_not_release_again_and_full_fill_captures_price():
    component = ExecutionComponent()
    component.add_instrument("AAPL", 1)
    component.record_insert_as_live("alice", 1, 99, 6, 3000, applied_trade_ids={42})
    component.update_live_order_on_trade(1, 99, 4, 42)
    assert component.risk_manager.exposure_for("alice", "AAPL").amount_units == 18000
    component.update_live_order_on_trade(1, 99, 6, 43)
    assert not component.live_orders
    assert component.risk_manager.exposure_for("alice", "AAPL").amount_units == 0
