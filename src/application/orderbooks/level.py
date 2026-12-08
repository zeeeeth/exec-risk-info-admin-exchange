"""
Low-level FIFO price-level data structures backing an OrderBook.

Each Level is a doubly linked list of Orders resting at a single price (in
ticks) on one side of the book, giving O(1) insertion at the back (new
orders join the end of the price-time-priority queue) and O(1)
removal/partial-fill given a direct reference to the Order.
"""

from __future__ import annotations


class Order:
    """A single resting order inside one Level's FIFO queue.

    Tracks both the order's original quantity (`orig_qty`) and how much of
    it has been filled so far (`traded_qty`); `remaining_qty` is the
    quantity still resting in the book and is what matching/cancellation
    actually operate on.
    """

    __slots__ = ("order_id", "level", "timestamp", "orig_qty", "traded_qty", "prev", "next",)

    def __init__(self, order_id: int, level: "Level", orig_qty: int, traded_qty: int, timestamp: int = 0) -> None:
        self.order_id = order_id
        self.level = level
        self.timestamp = timestamp
        self.orig_qty = orig_qty
        self.traded_qty = traded_qty
        self.prev: Order | None = None
        self.next: Order | None = None

    @property
    def remaining_qty(self) -> int:
        return self.orig_qty - self.traded_qty


class Level:
    """All resting orders at a single price (expressed in ticks) on one side
    (buy/sell) of an OrderBook.
    """

    __slots__ = ("price_ticks", "buy", "total_qty", "head", "tail")

    def __init__(self, price_ticks: int, buy: bool) -> None:
        self.price_ticks = price_ticks
        self.buy = buy
        self.total_qty = 0
        self.head: Order | None = None
        self.tail: Order | None = None

    def is_empty(self) -> bool:
        return self.head is None

    def append(self, order_id: int, orig_qty: int, timestamp: int = 0) -> Order:
        """Create a new resting Order and append it to the back of this
        level's FIFO queue (i.e. it is the last one to be matched at this
        price). The order starts out with no fills (`traded_qty=0`).
        """
        order = Order(order_id, self, orig_qty, 0, timestamp)
        order.prev = self.tail
        if self.tail is not None:
            self.tail.next = order
        self.tail = order
        if self.head is None:
            self.head = order
        self.total_qty += order.remaining_qty
        return order

    def remove(self, order: Order) -> None:
        """Fully unlink `order` from this level's queue in O(1), e.g. on
        cancellation or a full fill.
        """
        if order.prev is not None:
            order.prev.next = order.next
        else:
            self.head = order.next
        if order.next is not None:
            order.next.prev = order.prev
        else:
            self.tail = order.prev
        order.prev = None
        order.next = None
        self.total_qty -= order.remaining_qty

    def reduce(self, order: Order, filled_qty: int) -> None:
        """Record a partial fill against a resting order, without removing
        it from the queue.
        """
        order.traded_qty += filled_qty
        self.total_qty -= filled_qty
