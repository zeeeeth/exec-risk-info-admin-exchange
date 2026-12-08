"""
A matching engine for a single instrument's order book.

Resting orders are stored in price levels (see `level.py`), indexed by an
integer "tick" price to avoid floating point equality/ordering pitfalls.
Per the exchange's own precision guarantee (README: "Floating-point
numbers have 4 decimal places of precision"), prices are always converted
to ticks by scaling by a fixed `PRICE_SCALE` of 10000 and rounding to the
nearest integer - *not* by dividing by the instrument's `tick_size`. This
means the internal tick representation is a direct, consistent fixed-point
encoding of the real price (e.g. 150.25 -> 1502500) regardless of what
tick_size an instrument happens to be configured with; `tick_size` is
therefore not used for price<->tick conversion at all. Price levels are
kept in two maps (one per side) plus a sorted list of active tick keys per
side so that best-price lookups and iteration during matching are O(log n).
"""

from __future__ import annotations

import bisect
import math
from dataclasses import dataclass, field
from collections.abc import Iterator

from application.orderbooks.level import Level, Order

# Fixed scale applied to a price to obtain its integer tick representation,
# matching the exchange-wide guarantee of 4 decimal places of precision
# (README: "Floating-point numbers have 4 decimal places of precision").
# Using a fixed scale (rather than dividing by the instrument's tick_size)
# makes the internal tick value a direct, consistent encoding of the real
# price for every instrument, independent of its configured tick_size.
PRICE_SCALE = 10_000

# Upper bound on the magnitude of a price's integer tick representation,
# chosen well within the safe range for 64-bit fields on the wire. Prices
# that would scale beyond this (including NaN/inf, which also fail the
# finiteness check above) are rejected before `round()` is applied, since
# round() raises ValueError for NaN and OverflowError for inf/huge floats.
_MAX_PRICE_TICKS = 10**15

# Number of low bits of an order_id/trade_id reserved for the per-instrument
# sequence counter; the remaining high bits embed the owning order_book_id,
# guaranteeing uniqueness across every OrderBook in every OrderBookShard
# without any cross-shard coordination.
SEQUENCE_BITS = 32
SEQUENCE_MASK = (1 << SEQUENCE_BITS) - 1


class UnknownOrderError(Exception):
    """Raised when an operation references an order_id that is not
    currently resting in the book."""


class InvalidOrderError(Exception):
    """Raised when an incoming order fails basic validation (e.g.
    non-positive quantity or price)."""


class InvalidTickSizeError(Exception):
    """Raised when an OrderBook is constructed with a non-positive
    tick_size, which would otherwise cause a division by zero or make
    price levels meaningless."""


@dataclass
class Fill:
    """One match produced while inserting an aggressive order."""

    trade_id: int
    resting_order_id: int
    resting_username: str
    price_ticks: int
    quantity: int


@dataclass
class InsertResult:
    order_id: int
    timestamp: int
    fills: list[Fill] = field(default_factory=list)

    @property
    def traded_quantity(self) -> int:
        return sum(fill.quantity for fill in self.fills)

    @property
    def trade_ids(self) -> list[int]:
        return [fill.trade_id for fill in self.fills]


@dataclass
class CancelResult:
    order_id: int
    timestamp: int
    remaining_quantity: int
    buy: bool
    price: float


def _make_id(order_book_id: int, sequence: int) -> int:
    """Combine an order_book_id with a locally-incrementing sequence number
    into a single globally-unique 64-bit id (order_id or trade_id), as
    agreed: the high bits identify the owning order book/shard, the low
    `SEQUENCE_BITS` bits are a per-instrument monotonic counter.
    """
    if sequence > SEQUENCE_MASK:
        raise OverflowError(f"Sequence counter for order book {order_book_id} overflowed")
    return (order_book_id << SEQUENCE_BITS) | sequence


class OrderBook:
    """Order book (bids + asks) for a single instrument."""

    def __init__(self, order_book_id: int, symbol: str, tick_size: float) -> None:
        if tick_size <= 0:
            raise InvalidTickSizeError(f"tick_size must be positive, got {tick_size}")

        self.order_book_id = order_book_id
        self.symbol = symbol
        self.tick_size = tick_size
        # tick_size expressed in the same fixed-point tick representation as
        # prices, so incoming order prices can be checked for alignment with
        # a simple integer modulo instead of repeated floating point math.
        self._tick_size_ticks = round(tick_size * PRICE_SCALE)
        if self._tick_size_ticks < 1:
            raise InvalidTickSizeError(f"tick_size {tick_size} is too small to be represented")

        self._bids: dict[int, Level] = {}
        self._asks: dict[int, Level] = {}
        # Ascending-sorted active price-tick keys for each side. Best bid is
        # the max (end of the list), best ask is the min (start of the list).
        self._bid_ticks: list[int] = []
        self._ask_ticks: list[int] = []

        self._orders: dict[int, Order] = {}
        self._usernames: dict[int, str] = {}

        self._next_order_seq = 1
        self._next_trade_seq = 1

    def price_to_ticks(self, price: float) -> int:
        return round(price * PRICE_SCALE)

    def ticks_to_price(self, price_ticks: int) -> float:
        return round(price_ticks / PRICE_SCALE, 4)

    def insert_order(self, buy: bool, price: float, qty: int, username: str, timestamp: int) -> InsertResult:
        if qty <= 0:
            raise InvalidOrderError("quantity must be positive")
        if not username:
            raise InvalidOrderError("username must be set")
        if not math.isfinite(price) or price <= 0:
            raise InvalidOrderError(f"price must be a positive, finite number, got {price}")
        # Reject prices whose fixed-point tick representation would not fit
        # an 8-byte signed integer; round()/the int conversion below would
        # otherwise raise OverflowError on such values.
        if abs(price * PRICE_SCALE) > _MAX_PRICE_TICKS:
            raise InvalidOrderError(f"price {price} is out of the representable range")

        price_ticks = self.price_to_ticks(price)
        if price_ticks % self._tick_size_ticks != 0:
            raise InvalidOrderError(
                f"price {price} does not align with tick_size {self.tick_size} for order book {self.order_book_id}"
            )

        order_id = self._next_id("order")

        fills: list[Fill] = []
        remaining_qty = self._match(order_id, buy, price_ticks, qty, fills)

        if remaining_qty > 0:
            self._rest(order_id, buy, price_ticks, remaining_qty, username, timestamp)
            resting = self._orders[order_id]
            resting.orig_qty = qty
            resting.traded_qty = qty - remaining_qty

        return InsertResult(order_id=order_id, timestamp=timestamp, fills=fills)

    def cancel_order(self, order_id: int, timestamp: int) -> CancelResult:
        order = self._orders.get(order_id)
        if order is None:
            raise UnknownOrderError(f"Unknown order_id {order_id} on order book {self.order_book_id}")

        remaining_qty = order.remaining_qty
        level = order.level
        buy = level.buy
        price = self.ticks_to_price(level.price_ticks)
        level.remove(order)
        if level.is_empty():
            self._remove_level(level)

        del self._orders[order_id]
        self._usernames.pop(order_id, None)

        return CancelResult(
            order_id=order_id,
            timestamp=timestamp,
            remaining_quantity=remaining_qty,
            buy=buy,
            price=price,
        )

    def username_for_order(self, order_id: int) -> str:
        return self._usernames.get(order_id, "")

    def resting_orders(self) -> Iterator[tuple[Order, str]]:
        """All currently resting orders as (order, username), in insertion order.

        `order.remaining_qty` is the quantity still resting; `order.orig_qty`
        and `order.traded_qty` describe the original order and how much of
        it has been filled so far (used for the on-connect state replay).
        """
        for order in self._orders.values():
            yield order, self._usernames.get(order.order_id, "")

    # -- internal helpers -------------------------------------------------

    def _next_id(self, kind: str) -> int:
        if kind == "order":
            sequence = self._next_order_seq
            self._next_order_seq += 1
        else:
            sequence = self._next_trade_seq
            self._next_trade_seq += 1
        return _make_id(self.order_book_id, sequence)

    def _match(self, incoming_order_id: int, buy: bool, price_ticks: int, qty: int, fills: list[Fill]) -> int:
        """Match an incoming order of `qty` against the opposite side of the
        book while prices cross, appending Fills as matches occur. Returns
        the quantity still remaining (unfilled) on the incoming order.
        """
        opposite_ticks = self._ask_ticks if buy else self._bid_ticks
        opposite_levels = self._asks if buy else self._bids

        remaining = qty
        while remaining > 0 and opposite_ticks:
            best_tick = opposite_ticks[0] if buy else opposite_ticks[-1]
            if buy and best_tick > price_ticks:
                break
            if not buy and best_tick < price_ticks:
                break

            level = opposite_levels[best_tick]
            order = level.head
            while remaining > 0 and order is not None:
                trade_qty = min(remaining, order.remaining_qty)
                trade_id = self._next_id("trade")
                fills.append(Fill(
                    trade_id=trade_id,
                    resting_order_id=order.order_id,
                    resting_username=self._usernames.get(order.order_id, ""),
                    price_ticks=best_tick,
                    quantity=trade_qty,
                ))

                remaining -= trade_qty
                next_order = order.next
                if trade_qty == order.remaining_qty:
                    level.remove(order)
                    del self._orders[order.order_id]
                    self._usernames.pop(order.order_id, None)
                else:
                    level.reduce(order, trade_qty)
                order = next_order

            if level.is_empty():
                self._remove_level(level)

        return remaining

    def _rest(self, order_id: int, buy: bool, price_ticks: int, qty: int, username: str, timestamp: int) -> None:
        levels = self._bids if buy else self._asks
        ticks = self._bid_ticks if buy else self._ask_ticks

        level = levels.get(price_ticks)
        if level is None:
            level = Level(price_ticks, buy)
            levels[price_ticks] = level
            bisect.insort(ticks, price_ticks)

        order = level.append(order_id, qty, timestamp)
        self._orders[order_id] = order
        self._usernames[order_id] = username

    def _remove_level(self, level: Level) -> None:
        levels = self._bids if level.buy else self._asks
        ticks = self._bid_ticks if level.buy else self._ask_ticks
        del levels[level.price_ticks]
        idx = bisect.bisect_left(ticks, level.price_ticks)
        if idx < len(ticks) and ticks[idx] == level.price_ticks:
            ticks.pop(idx)
