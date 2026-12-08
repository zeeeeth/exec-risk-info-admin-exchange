"""Shared, synchronous risk admission and exact order-exposure accounting."""

from collections import deque
from dataclasses import dataclass, field
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
import math
import time
from typing import Callable


AMOUNT_SCALE = 10_000
MAX_PRICE_UNITS = 10**15  # Same representable price bound as the order book.
INT32_MAX = 2**31 - 1
INT64_MAX = 2**63 - 1


def _nonnegative_int(value: int, name: str, maximum: int | None = None) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} exceeds its protocol range")


def amount_to_units(value: float) -> int:
    """Round a finite nonnegative wire amount into exact four-decimal units."""
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ValueError("Amount must be a finite nonnegative number")
    if not math.isfinite(value) or value < 0:
        raise ValueError("Amount must be a finite nonnegative number")
    decimal = Decimal(str(value))
    with localcontext() as context:
        context.prec = max(32, len(decimal.as_tuple().digits) + abs(decimal.adjusted()) + 8)
        return int((decimal * AMOUNT_SCALE).to_integral_value(rounding=ROUND_HALF_EVEN))


def price_to_units(price: float) -> int:
    if not math.isfinite(price) or price <= 0 or price * AMOUNT_SCALE > MAX_PRICE_UNITS:
        raise ValueError("Price must be positive, finite and within the representable range")
    # Match the book's fixed-price conversion; never truncate a binary product.
    units = round(price * AMOUNT_SCALE)
    if units <= 0:
        raise ValueError("Price must be positive at four-decimal precision")
    return units


@dataclass(frozen=True)
class RollingLimit:
    limit: int = 0
    window_in_seconds: int = 0

    def __post_init__(self) -> None:
        _nonnegative_int(self.limit, "Rolling limit", INT32_MAX)
        _nonnegative_int(self.window_in_seconds, "Rolling window", INT32_MAX)
        if self.limit and not self.window_in_seconds:
            raise ValueError("A positive rolling limit requires a positive window")


@dataclass(frozen=True)
class UserLimits:
    max_outstanding_quantity: int = 0
    message_rate_rolling_limit: RollingLimit = field(default_factory=RollingLimit)

    def __post_init__(self) -> None:
        _nonnegative_int(self.max_outstanding_quantity, "User quantity limit", INT64_MAX)
        if not isinstance(self.message_rate_rolling_limit, RollingLimit):
            raise ValueError("Invalid message-rate limit")


@dataclass(frozen=True)
class InstrumentLimits:
    max_outstanding_quantity: int = 0
    max_outstanding_amount_units: int = 0
    order_quantity_rolling_limit: RollingLimit = field(default_factory=RollingLimit)
    order_amount_rolling_limit: RollingLimit = field(default_factory=RollingLimit)

    def __post_init__(self) -> None:
        _nonnegative_int(self.max_outstanding_quantity, "Instrument quantity limit", INT64_MAX)
        _nonnegative_int(self.max_outstanding_amount_units, "Instrument amount limit")
        # Persisted amounts must still be representable as a finite wire double.
        try:
            finite = math.isfinite(self.max_outstanding_amount_units / AMOUNT_SCALE)
        except OverflowError:
            finite = False
        if not finite:
            raise ValueError("Instrument amount limit exceeds its protocol range")
        if not isinstance(self.order_quantity_rolling_limit, RollingLimit):
            raise ValueError("Invalid order-quantity rolling limit")
        if not isinstance(self.order_amount_rolling_limit, RollingLimit):
            raise ValueError("Invalid order-amount rolling limit")


@dataclass(frozen=True)
class _WindowEntry:
    timestamp_ns: int
    value: int


@dataclass
class WindowMetric:
    entries: deque[_WindowEntry] = field(default_factory=deque)
    total: int = 0

    def expire(self, now_ns: int, window_in_seconds: int) -> None:
        cutoff = now_ns - window_in_seconds * 1_000_000_000
        while self.entries and self.entries[0].timestamp_ns <= cutoff:
            self.total -= self.entries.popleft().value

    def append(self, now_ns: int, value: int) -> None:
        self.entries.append(_WindowEntry(now_ns, value))
        self.total += value


@dataclass
class Exposure:
    quantity: int = 0
    amount_units: int = 0


class RiskRejected(ValueError):
    """An ordinary admission rejection, to be returned with the client request ID."""


class RiskManager:
    """One manager per Execution component; all methods run in its selector thread."""

    def __init__(
        self,
        user_limits: dict[str, UserLimits] | None = None,
        instrument_limits: dict[tuple[str, str], InstrumentLimits] | None = None,
        clock: Callable[[], int] = time.monotonic_ns,
    ) -> None:
        self.user_limits = dict(user_limits or {})
        self.instrument_limits = dict(instrument_limits or {})
        self.clock = clock
        self.message_windows: dict[str, WindowMetric] = {}
        self.quantity_windows: dict[tuple[str, str], WindowMetric] = {}
        self.amount_windows: dict[tuple[str, str], WindowMetric] = {}
        self.user_outstanding: dict[str, int] = {}
        self.instrument_outstanding: dict[tuple[str, str], Exposure] = {}

    def get_user_limits(self, username: str) -> UserLimits:
        return self.user_limits.get(username, UserLimits())

    def get_instrument_limits(self, username: str) -> dict[str, InstrumentLimits]:
        return {symbol: limits for (owner, symbol), limits in self.instrument_limits.items() if owner == username}

    @staticmethod
    def _new_epoch(previous: RollingLimit, current: RollingLimit) -> bool:
        return (bool(previous.limit) != bool(current.limit)
                or previous.window_in_seconds != current.window_in_seconds)

    def set_user_limits(self, username: str, limits: UserLimits) -> None:
        if not username or not isinstance(limits, UserLimits):
            raise ValueError("Invalid user limits")
        if self._new_epoch(self.get_user_limits(username).message_rate_rolling_limit,
                           limits.message_rate_rolling_limit):
            self.message_windows.pop(username, None)
        self.user_limits[username] = limits

    def set_instrument_limits(self, username: str, symbol: str, limits: InstrumentLimits) -> None:
        if not username or not symbol or not isinstance(limits, InstrumentLimits):
            raise ValueError("Invalid instrument limits")
        key = (username, symbol)
        previous = self.instrument_limits.get(key, InstrumentLimits())
        if self._new_epoch(previous.order_quantity_rolling_limit, limits.order_quantity_rolling_limit):
            self.quantity_windows.pop(key, None)
        if self._new_epoch(previous.order_amount_rolling_limit, limits.order_amount_rolling_limit):
            self.amount_windows.pop(key, None)
        self.instrument_limits[key] = limits

    def check_message_attempt(self, username: str, now_ns: int | None = None) -> str | None:
        limit = self.get_user_limits(username).message_rate_rolling_limit
        if not limit.limit:
            return None
        now = self.clock() if now_ns is None else now_ns
        metric = self.message_windows.setdefault(username, WindowMetric())
        metric.expire(now, limit.window_in_seconds)
        metric.append(now, 1)
        if metric.total > limit.limit:
            return "User message-rate rolling limit exceeded"
        return None

    def exposure_for(self, username: str, symbol: str) -> Exposure:
        exposure = self.instrument_outstanding.get((username, symbol), Exposure())
        return Exposure(exposure.quantity, exposure.amount_units)

    def add_outstanding(self, username: str, symbol: str, quantity: int, price_units: int) -> None:
        _nonnegative_int(quantity, "Quantity")
        _nonnegative_int(price_units, "Price units")
        if not username or not symbol:
            raise ValueError("Exposure requires a username and instrument")
        exposure = self.instrument_outstanding.setdefault((username, symbol), Exposure())
        self.user_outstanding[username] = self.user_outstanding.get(username, 0) + quantity
        exposure.quantity += quantity
        exposure.amount_units += quantity * price_units

    def release_outstanding(self, username: str, symbol: str, quantity: int, price_units: int) -> None:
        _nonnegative_int(quantity, "Quantity")
        _nonnegative_int(price_units, "Price units")
        if not quantity:
            return
        exposure = self.instrument_outstanding.get((username, symbol))
        user_quantity = self.user_outstanding.get(username, 0)
        amount = quantity * price_units
        if exposure is None or exposure.quantity < quantity or exposure.amount_units < amount or user_quantity < quantity:
            raise RuntimeError("Risk exposure accounting underflow")
        exposure.quantity -= quantity
        exposure.amount_units -= amount
        self.user_outstanding[username] = user_quantity - quantity

    def check_and_reserve_insert(
        self, username: str, symbol: str, quantity: int, price_units: int,
        now_ns: int | None = None,
    ) -> None:
        _nonnegative_int(quantity, "Order quantity", INT32_MAX)
        _nonnegative_int(price_units, "Order price", MAX_PRICE_UNITS)
        if not quantity or not price_units or not username or not symbol:
            raise ValueError("Insert requires user, symbol, positive quantity and price")
        now = self.clock() if now_ns is None else now_ns
        user = self.get_user_limits(username)
        key = (username, symbol)
        limits = self.instrument_limits.get(key, InstrumentLimits())
        current = self.exposure_for(username, symbol)
        amount = quantity * price_units
        prospective = [
            (user.max_outstanding_quantity, self.user_outstanding.get(username, 0) + quantity,
             "User outstanding quantity limit exceeded"),
            (limits.max_outstanding_quantity, current.quantity + quantity,
             "Instrument outstanding quantity limit exceeded"),
            (limits.max_outstanding_amount_units, current.amount_units + amount,
             "Instrument outstanding amount limit exceeded"),
        ]
        flow: list[tuple[WindowMetric, int]] = []
        for histories, limit, value, scale, error in [
            (self.quantity_windows, limits.order_quantity_rolling_limit, quantity, 1,
             "Instrument order-quantity rolling limit exceeded"),
            (self.amount_windows, limits.order_amount_rolling_limit, amount, AMOUNT_SCALE,
             "Instrument order-amount rolling limit exceeded"),
        ]:
            if limit.limit:
                metric = histories.setdefault(key, WindowMetric())
                metric.expire(now, limit.window_in_seconds)
                cap = limit.limit * scale
                prospective.append((cap, metric.total + value, error))
                flow.append((metric, value))
        for cap, total, error in prospective:
            if cap and total > cap:
                raise RiskRejected(error)
        # No yield between evaluating any cap and charging all budgets.
        self.add_outstanding(username, symbol, quantity, price_units)
        for metric, value in flow:
            metric.append(now, value)
