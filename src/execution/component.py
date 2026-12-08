"""Core ExecutionComponent managing instrument mapping, pending requests, live orders, and order-book routing."""

import logging
from dataclasses import dataclass, field
from typing import Optional, Dict, Set, Tuple
from connection.ip_address import IpAddress

logger = logging.getLogger(__name__)


@dataclass
class TradeRoute:
    """Tracks per-order notification routing for a trade fill."""
    username: str
    client_connection: Optional["ExecutionClientHandler"] = None  # type: ignore
    awaiting_notification_ids: Set[int] = field(default_factory=set)
    terminal: bool = False


@dataclass
class INSERT:
    """Pending-request context for a forwarded insert order."""
    order_book_id: int
    quantity: int


@dataclass
class CANCEL:
    """Pending-request context for a forwarded cancel order."""
    order_book_id: int
    order_id: int


@dataclass
class PendingRequest:
    """Tracks a pending insert or cancel request that's been forwarded to the order book."""
    client_connection: Optional["ExecutionClientHandler"] = None  # type: ignore
    original_request_id: int = 0
    username: str = ""
    context: Optional["INSERT | CANCEL"] = None


@dataclass
class LiveOrder:
    """Tracks a resting order owned by a username."""
    username: str
    order_book_id: int
    order_id: int
    remaining_quantity: int
    applied_trade_ids: Set[int] = field(default_factory=set)


class ExecutionComponent:
    """Manages instrument mappings, request correlation, live-order ownership, and the order-book connection."""

    def __init__(self):
        # Instrument symbol -> order_book_id mapping
        self.instrument_mapping: Dict[str, int] = {}
        # Reverse mapping: order_book_id -> instrument symbol
        self.reverse_instrument_mapping: Dict[int, str] = {}

        # Internal request ID counter (monotonically increasing)
        self.next_internal_request_id: int = 1

        # Pending requests: internal_request_id -> PendingRequest
        self.pending_requests: Dict[int, PendingRequest] = {}

        # The single active order-book connection, if any
        self.order_book_handler: Optional["ExecutionOrderBookHandler"] = None  # type: ignore

        # Live-order ownership tracking.
        # Key: (order_book_id, order_id)
        self.live_orders: Dict[Tuple[int, int], LiveOrder] = {}
        # username -> set of (order_book_id, order_id)
        self.user_to_orders: Dict[str, Set[Tuple[int, int]]] = {}

        # Trade routes: (order_book_id, order_id) -> TradeRoute
        self.order_routes: Dict[Tuple[int, int], TradeRoute] = {}

        logger.info("ExecutionComponent initialized")

    def add_instrument(self, symbol: str, order_book_id: int) -> None:
        """Add or ignore duplicate instrument announcement."""
        if symbol in self.instrument_mapping:
            logger.warning(
                f"Ignoring duplicate OnInstrument for symbol '{symbol}' "
                f"(existing order_book_id={self.instrument_mapping[symbol]}, "
                f"incoming order_book_id={order_book_id})"
            )
            return
        
        self.instrument_mapping[symbol] = order_book_id
        self.reverse_instrument_mapping[order_book_id] = symbol
        logger.info(f"Added instrument mapping: {symbol} -> order_book_id={order_book_id}")

    def register_order_book_handler(self, handler: "ExecutionOrderBookHandler") -> None:  # type: ignore
        """Register the active order-book handler."""
        self.order_book_handler = handler
        logger.info("Registered order-book handler")

    def get_next_internal_request_id(self) -> int:
        """Return the next monotonically increasing internal request ID."""
        request_id = self.next_internal_request_id
        self.next_internal_request_id += 1
        return request_id

    def resolve_instrument_to_order_book_id(self, symbol: str) -> Optional[int]:
        """Resolve instrument symbol to order_book_id, or None if unknown."""
        return self.instrument_mapping.get(symbol)

    def resolve_order_book_id_to_instrument(self, order_book_id: int) -> Optional[str]:
        """Resolve order_book_id to instrument symbol, or None if unknown."""
        return self.reverse_instrument_mapping.get(order_book_id)

    def register_pending_request(
        self,
        internal_request_id: int,
        client_connection: "ExecutionClientHandler",  # type: ignore
        original_request_id: int,
        username: str,
        context: "INSERT | CANCEL",
    ) -> None:
        """Register a pending request for correlation."""
        self.pending_requests[internal_request_id] = PendingRequest(
            client_connection=client_connection,
            original_request_id=original_request_id,
            username=username,
            context=context,
        )
        logger.debug(
            f"Registered pending request: internal_id={internal_request_id}, "
            f"original_id={original_request_id}"
        )

    def pop_pending_request(self, internal_request_id: int) -> Optional[PendingRequest]:
        """Retrieve and remove a pending request."""
        return self.pending_requests.pop(internal_request_id, None)

    def remove_pending_requests_for_client(self, client_connection: "ExecutionClientHandler") -> list:  # type: ignore
        """Remove all pending requests for a disconnected client."""
        removed_ids = [
            internal_id
            for internal_id, pending in self.pending_requests.items()
            if pending.client_connection is client_connection
        ]
        for internal_id in removed_ids:
            del self.pending_requests[internal_id]
        logger.info(f"Removed {len(removed_ids)} pending requests for disconnected client")
        return removed_ids

    def detach_client_from_pending_requests(
        self, client_connection: "ExecutionClientHandler"  # type: ignore
    ) -> int:
        """Detach a client from all its pending requests without removing them.
        
        This allows late responses to still initialize state/routes without
        attempting delivery to the now-closed client. Returns the count of requests detached.
        """
        detached_count = 0
        for pending in self.pending_requests.values():
            if pending.client_connection is client_connection:
                pending.client_connection = None
                detached_count += 1
        
        if detached_count > 0:
            logger.info(f"Detached {detached_count} pending requests from client")
        
        return detached_count

    # ------------------------------------------------------------------
    # Live-order ownership tracking
    # ------------------------------------------------------------------

    def record_insert_as_live(
        self,
        username: str,
        order_book_id: int,
        order_id: int,
        remaining_quantity: int,
        applied_trade_ids: Optional[Set[int]] = None,
    ) -> None:
        """Record a successful insert's resting remainder as a live order."""
        order_key = (order_book_id, order_id)
        live_order = LiveOrder(
            username=username,
            order_book_id=order_book_id,
            order_id=order_id,
            remaining_quantity=remaining_quantity,
            applied_trade_ids=set(applied_trade_ids) if applied_trade_ids else set(),
        )
        self.live_orders[order_key] = live_order
        self.user_to_orders.setdefault(username, set()).add(order_key)
        logger.debug(
            f"Recorded live order: username={username}, order_book_id={order_book_id}, "
            f"order_id={order_id}, remaining_quantity={remaining_quantity}"
        )

    def update_live_order_on_trade(
        self,
        order_book_id: int,
        order_id: int,
        trade_quantity: int,
        trade_id: int,
    ) -> Optional[int]:
        """Apply a trade fill to a live order, deduplicating by trade_id.

        Returns the new remaining quantity, or None if the order has no live
        entry (unknown, already terminal) or the trade was already applied.
        On full fill the order is removed from tracking.
        """
        order_key = (order_book_id, order_id)
        live_order = self.live_orders.get(order_key)
        if live_order is None:
            return None

        if trade_id in live_order.applied_trade_ids:
            logger.debug(
                f"Ignoring duplicate trade_id={trade_id} for order_book_id={order_book_id}, "
                f"order_id={order_id}"
            )
            return live_order.remaining_quantity

        live_order.applied_trade_ids.add(trade_id)
        live_order.remaining_quantity -= trade_quantity

        if live_order.remaining_quantity <= 0:
            self._remove_live_order(order_key, live_order.username)
            logger.debug(
                f"Order fully filled and removed: order_book_id={order_book_id}, order_id={order_id}"
            )
            return 0

        logger.debug(
            f"Applied trade to live order: order_book_id={order_book_id}, order_id={order_id}, "
            f"remaining_quantity={live_order.remaining_quantity}"
        )
        return live_order.remaining_quantity

    def cancel_live_order(self, order_book_id: int, order_id: int) -> None:
        """Remove a live order following successful cancellation or a cancellation event.

        Idempotent: a no-op if the order is already gone.
        """
        order_key = (order_book_id, order_id)
        live_order = self.live_orders.get(order_key)
        if live_order is None:
            return
        self._remove_live_order(order_key, live_order.username)
        logger.debug(f"Cancelled live order: order_book_id={order_book_id}, order_id={order_id}")

    def get_username_for_order(self, order_book_id: int, order_id: int) -> Optional[str]:
        """Retrieve the owning username for a live order, or None if not live."""
        live_order = self.live_orders.get((order_book_id, order_id))
        return live_order.username if live_order else None

    def _remove_live_order(self, order_key: Tuple[int, int], username: str) -> None:
        """Remove a live order from both indexes."""
        self.live_orders.pop(order_key, None)
        user_orders = self.user_to_orders.get(username)
        if user_orders is not None:
            user_orders.discard(order_key)
            if not user_orders:
                del self.user_to_orders[username]

    # ------------------------------------------------------------------
    # Trade route lifecycle
    # ------------------------------------------------------------------

    def create_route_for_order(
        self,
        order_book_id: int,
        order_id: int,
        username: str,
        client_connection: Optional["ExecutionClientHandler"],  # type: ignore
        awaiting_notification_ids: Set[int],
        terminal: bool = False,
    ) -> TradeRoute:
        """Create a new trade route for an order.
        
        Args:
            order_book_id: order book ID
            order_id: order ID
            username: authenticated submitting user
            client_connection: client connection (may be None for late responses)
            awaiting_notification_ids: immediate trade IDs from insert response
            terminal: set to True if no resting remainder (fully filled immediate)
        
        Returns:
            The newly created TradeRoute
        """
        order_key = (order_book_id, order_id)
        route = TradeRoute(
            username=username,
            client_connection=client_connection,
            awaiting_notification_ids=set(awaiting_notification_ids),
            terminal=terminal,
        )
        self.order_routes[order_key] = route
        logger.debug(
            f"Created trade route: order_book_id={order_book_id}, order_id={order_id}, "
            f"username={username}, terminal={terminal}, awaiting_ids={len(awaiting_notification_ids)}"
        )
        return route

    def get_route(self, order_book_id: int, order_id: int) -> Optional[TradeRoute]:
        """Retrieve a trade route by order key."""
        return self.order_routes.get((order_book_id, order_id))

    def mark_route_terminal(self, order_book_id: int, order_id: int) -> Optional[TradeRoute]:
        """Mark a route as terminal (no more live orders, retire when awaiting is empty).
        
        Returns the route if found, None otherwise.
        """
        route = self.get_route(order_book_id, order_id)
        if route is not None:
            route.terminal = True
            logger.debug(
                f"Marked route terminal: order_book_id={order_book_id}, order_id={order_id}"
            )
        return route

    def retire_terminal_route(self, order_book_id: int, order_id: int) -> bool:
        """Remove a terminal route if its awaiting set is empty.
        
        Returns True if the route was removed, False otherwise.
        """
        route = self.get_route(order_book_id, order_id)
        if route is None:
            return False
        
        if route.terminal and not route.awaiting_notification_ids:
            order_key = (order_book_id, order_id)
            del self.order_routes[order_key]
            logger.debug(
                f"Retired terminal route: order_book_id={order_book_id}, order_id={order_id}"
            )
            return True
        
        return False

    def detach_client_from_routes(self, client_connection: "ExecutionClientHandler") -> int:  # type: ignore
        """Clear client connection from all routes owned by this client.
        
        Returns the number of routes detached.
        """
        detached_count = 0
        for route in self.order_routes.values():
            if route.client_connection is client_connection:
                route.client_connection = None
                detached_count += 1
        
        if detached_count > 0:
            logger.info(f"Detached {detached_count} routes from client")
        
        return detached_count
