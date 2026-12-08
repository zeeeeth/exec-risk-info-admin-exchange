"""Order book handler for Execution component - manages the order-book connection and responses."""

import logging
import socket
from typing import Callable
from connection.connection_handler import ConnectionHandler
from connection.ip_address import IpAddress
from proto import common_pb2, order_book_pb2, execution_pb2

logger = logging.getLogger(__name__)


class ExecutionOrderBookHandler(ConnectionHandler):
    """Handles the connection to the order-book service."""

    def __init__(
        self,
        socket_fd: socket.socket,
        ip_address: IpAddress,
        close_callback: Callable[[], None],
        component: "ExecutionComponent",  # type: ignore
    ) -> None:
        super().__init__(socket_fd, ip_address, close_callback)
        self.component = component

        logger.info(f"ExecutionOrderBookHandler created for {ip_address}")

    def handle_message(self, message_type: int, message: bytes) -> None:
        """Dispatch message based on type."""
        logger.debug(f"Order-book handler received message_type={message_type}")
        
        if message_type == common_pb2.MessageType.ORDER_BOOK_ON_INSTRUMENT_CREATED:
            self._handle_on_instrument(message)
        elif message_type == common_pb2.MessageType.ORDER_BOOK_INSERT_ORDER_RESPONSE:
            self._handle_insert_order_response(message)
        elif message_type == common_pb2.MessageType.ORDER_BOOK_CANCEL_ORDER_RESPONSE:
            self._handle_cancel_order_response(message)
        elif message_type == common_pb2.MessageType.ORDER_BOOK_ON_ORDER_CANCELLED:
            self._handle_on_order_cancelled(message)
        elif message_type == common_pb2.MessageType.ORDER_BOOK_ON_TRADE:
            self._handle_on_trade(message)
        else:
            logger.warning(f"Ignoring unknown message type {message_type} from order book")

    def _handle_on_instrument(self, message: bytes) -> None:
        """Handle OnInstrument announcement from order book."""
        try:
            on_instrument = order_book_pb2.OnInstrument()
            on_instrument.ParseFromString(message)
            
            symbol = on_instrument.instrument.symbol
            order_book_id = on_instrument.order_book_id
            
            logger.debug(
                f"OnInstrument: symbol={symbol}, order_book_id={order_book_id}"
            )
            
            # Add to instrument mapping (duplicates are ignored)
            self.component.add_instrument(symbol, order_book_id)
            
        except Exception:
            logger.exception("Error handling OnInstrument message")
            raise

    def _handle_insert_order_response(self, message: bytes) -> None:
        """Handle InsertOrderResponse from order book, route back to client and create trade route."""
        try:
            orderbook_response = order_book_pb2.InsertOrderResponse()
            orderbook_response.ParseFromString(message)
            
            internal_request_id = orderbook_response.request_id
            logger.debug(
                f"InsertOrderResponse: "
                f"internal_id={internal_request_id}, error_message={orderbook_response.error_message}"
            )
            
            # Retrieve and remove the pending request
            pending_request = self.component.pop_pending_request(internal_request_id)
            if pending_request is None:
                logger.warning(
                    f"Received response for unknown internal_id={internal_request_id} "
                    f"(possibly late or already consumed)"
                )
                return

            context = pending_request.context
            
            # Only process successful responses
            if not orderbook_response.error_message:
                remaining = context.quantity - orderbook_response.traded_quantity
                
                # Seed live-order ownership if there's a remaining quantity
                if remaining > 0:
                    self.component.record_insert_as_live(
                        username=pending_request.username,
                        order_book_id=context.order_book_id,
                        order_id=orderbook_response.order_id,
                        remaining_quantity=remaining,
                        applied_trade_ids=set(orderbook_response.trade_ids),
                    )
                
                # Create trade route for this order
                # Set terminal=True if no resting remainder (fully filled immediate)
                is_terminal = (remaining <= 0)
                self.component.create_route_for_order(
                    order_book_id=context.order_book_id,
                    order_id=orderbook_response.order_id,
                    username=pending_request.username,
                    client_connection=pending_request.client_connection,
                    awaiting_notification_ids=set(orderbook_response.trade_ids),
                    terminal=is_terminal,
                )

            # Build client response
            client_response = execution_pb2.InsertOrderResponse(
                request_id=pending_request.original_request_id,
                error_message=orderbook_response.error_message,
                order_id=orderbook_response.order_id,
                timestamp=orderbook_response.timestamp,
                trade_ids=orderbook_response.trade_ids,
                traded_quantity=orderbook_response.traded_quantity,
            )
            
            # Send back to client only if connected
            client_conn = pending_request.client_connection
            if client_conn is not None:
                try:
                    client_conn.send_message(common_pb2.MessageType.EXEC_INSERT_ORDER_RESPONSE, client_response)
                    logger.info(
                        f"Forwarded response to client "
                        f"(internal_id={internal_request_id}, original_id={pending_request.original_request_id})"
                    )
                except Exception:
                    logger.exception(
                        f"Failed to send insert response to client "
                        f"(internal_id={internal_request_id})"
                    )
                    raise
            else:
                logger.info(
                    f"Skipping client delivery for insert response (client detached) "
                    f"(internal_id={internal_request_id})"
                )
            
        except Exception:
            logger.exception("Error handling InsertOrderResponse")
            raise

    def _handle_cancel_order_response(self, message: bytes) -> None:
        """Handle CancelOrderResponse from order book, route back to client."""
        try:
            orderbook_response = order_book_pb2.CancelOrderResponse()
            orderbook_response.ParseFromString(message)

            internal_request_id = orderbook_response.request_id
            logger.debug(
                f"CancelOrderResponse: "
                f"internal_id={internal_request_id}, error_message={orderbook_response.error_message}"
            )

            # Retrieve and remove the pending request
            pending_request = self.component.pop_pending_request(internal_request_id)
            if pending_request is None:
                logger.warning(
                    f"Received cancel response for unknown internal_id={internal_request_id} "
                    f"(possibly late or already consumed)"
                )
                return

            # The order-book cancel response carries no order ID; recover it
            # from the pending-request context instead.
            context = pending_request.context
            order_book_id = context.order_book_id
            order_id = context.order_id

            # Apply ownership transition only on success; a rejected cancel
            # leaves live ownership untouched.
            if not orderbook_response.error_message:
                self.component.cancel_live_order(order_book_id, order_id)

            # Build client response, echoing the target order ID from context.
            client_response = execution_pb2.CancelOrderResponse(
                request_id=pending_request.original_request_id,
                error_message=orderbook_response.error_message,
                order_id=order_id,
            )

            # Send back to client only if connected
            client_conn = pending_request.client_connection
            if client_conn is not None:
                try:
                    client_conn.send_message(common_pb2.MessageType.EXEC_CANCEL_ORDER_RESPONSE, client_response)
                    logger.info(
                        f"Forwarded cancel response to client "
                        f"(internal_id={internal_request_id}, original_id={pending_request.original_request_id})"
                    )
                except Exception:
                    logger.exception(
                        f"Failed to send cancel response to client "
                        f"(internal_id={internal_request_id})"
                    )
                    raise
            else:
                logger.info(
                    f"Skipping client delivery for cancel response (client detached) "
                    f"(internal_id={internal_request_id})"
                )

        except Exception:
            logger.exception("Error handling CancelOrderResponse")
            raise

    def _handle_on_order_cancelled(self, message: bytes) -> None:
        """Handle OnOrderCancelled event from order book, update live-order ownership and mark route terminal."""
        try:
            event = order_book_pb2.OnOrderCancelled()
            event.ParseFromString(message)

            logger.debug(
                f"OnOrderCancelled: order_book_id={event.order_book_id}, order_id={event.order_id}"
            )

            # Idempotent: a no-op if the order is already gone. This event
            # carries no request ID and never touches pending-request
            # correlation.
            self.component.cancel_live_order(event.order_book_id, event.order_id)
            
            # Mark route terminal
            route = self.component.mark_route_terminal(event.order_book_id, event.order_id)
            if route is not None:
                # Retire if awaiting set is empty
                self.component.retire_terminal_route(event.order_book_id, event.order_id)

        except Exception:
            logger.exception("Error handling OnOrderCancelled")
            raise

    def _close_client_for_trade_failure(self, client_connection: "ExecutionClientHandler") -> None:  # type: ignore
        """Mark a client closed due to trade delivery failure.
        
        Handles trade delivery failures independently so they cannot prevent
        delivery to the other side. Uses consistent close bookkeeping:
        - Detaches from pending requests (don't remove, allow late responses)
        - Detaches from routes
        - Clears the queue
        - Requests transport close
        """
        logger.error(f"Closing client due to trade delivery failure")
        
        if client_connection.closed:
            return
        
        # Perform the same cleanup that on_disconnect does, but then request transport close
        client_connection.closed = True
        
        # Detach from pending requests (don't remove)
        detached_pending = self.component.detach_client_from_pending_requests(client_connection)
        logger.debug(f"Detached {detached_pending} pending requests due to trade failure")
        
        # Detach from routes
        detached_routes = self.component.detach_client_from_routes(client_connection)
        logger.debug(f"Detached from {detached_routes} routes due to trade failure")
        
        # Clear the queue
        client_connection.request_queue.clear()
        
        # Request transport close
        if not client_connection._close_callback_called:
            client_connection._close_callback_called = True
            client_connection.close_callback()

    def _handle_on_trade(self, message: bytes) -> None:
        """Handle OnTrade event from order book: deliver private notifications and update ownership.

        The order book guarantees exactly one OnTrade event per trade on this
        connection, so no notification deduplication is needed here. For each
        routed side of the trade:
        1. Build and deliver OnTrade to the side's submitting connection, if any.
        2. Consume the event's trade ID from awaiting_notification_ids (an
           immediate-fill tracker, not a notification history) regardless of
           delivery outcome.
        3. Mark route terminal if its live order is fully filled or cancelled.
        4. Remove terminal routes once their awaiting set is empty.

        Client delivery failures are handled independently and do not propagate.
        """
        try:
            event = order_book_pb2.OnTrade()
            event.ParseFromString(message)

            logger.debug(
                f"OnTrade: order_book_id={event.order_book_id}, trade_id={event.trade_id}, "
                f"buy_order_id={event.buy_order_id}, sell_order_id={event.sell_order_id}, "
                f"quantity={event.quantity}"
            )

            # Resolve order_book_id to instrument symbol
            symbol = self.component.resolve_order_book_id_to_instrument(event.order_book_id)
            if symbol is None:
                logger.error(
                    f"Failed to resolve instrument for order_book_id={event.order_book_id}, "
                    f"skipping delivery but continuing quantity accounting"
                )
            
            # Determine aggressor side
            aggressor_side = event.aggressor_side if hasattr(event, 'aggressor_side') else common_pb2.Side.BUY
            
            # Capture both routes before updating live orders (which may remove entries)
            buy_route = self.component.get_route(event.order_book_id, event.buy_order_id)
            sell_route = self.component.get_route(event.order_book_id, event.sell_order_id)
            
            # Update both sides of the trade (dedup by trade_id inside update_live_order_on_trade)
            for order_id in (event.buy_order_id, event.sell_order_id):
                self.component.update_live_order_on_trade(
                    order_book_id=event.order_book_id,
                    order_id=order_id,
                    trade_quantity=event.quantity,
                    trade_id=event.trade_id,
                )
            
            # Deliver notifications to each routed side independently
            for route, side, order_id in [
                (buy_route, common_pb2.Side.BUY, event.buy_order_id),
                (sell_route, common_pb2.Side.SELL, event.sell_order_id),
            ]:
                if route is None:
                    continue

                try:
                    # Capture the recipient locally: a disconnect/close callback
                    # triggered during delivery to the other side (or even this
                    # one) can clear route.client_connection concurrently.
                    recipient = route.client_connection

                    if recipient is None or symbol is None:
                        logger.debug(
                            f"Skipping delivery (no client or unresolved symbol): "
                            f"trade_id={event.trade_id}, order_id={order_id}"
                        )
                        continue

                    # Determine if this side is the aggressor
                    is_aggressive = (side == aggressor_side)

                    # Build OnTrade message
                    on_trade = execution_pb2.OnTrade(
                        trade_id=event.trade_id,
                        order_id=order_id,
                        instrument_symbol=symbol,
                        side=side,
                        price=event.price,
                        quantity=event.quantity,
                        timestamp=event.timestamp,
                        is_aggressive=is_aggressive,
                    )

                    # Attempt delivery
                    try:
                        recipient.send_message(
                            common_pb2.MessageType.EXEC_ON_TRADE,
                            on_trade,
                        )
                        logger.debug(
                            f"Delivered trade notification: "
                            f"trade_id={event.trade_id}, order_id={order_id}, "
                            f"side={side}, is_aggressive={is_aggressive}"
                        )
                    except Exception:
                        logger.exception(
                            f"Failed to deliver trade notification to client: "
                            f"trade_id={event.trade_id}, order_id={order_id}"
                        )
                        # Close this client; the other side's delivery is
                        # unaffected since each route is handled independently.
                        self._close_client_for_trade_failure(recipient)
                finally:
                    # This event's trade ID is no longer awaited by this route,
                    # regardless of whether delivery succeeded, failed, or was
                    # skipped (no client/symbol). No replay is expected, so
                    # there is nothing to retry later for this trade ID.
                    route.awaiting_notification_ids.discard(event.trade_id)
            
            # Mark routes terminal if their live order is fully filled or cancelled
            for route, order_id in [
                (buy_route, event.buy_order_id),
                (sell_route, event.sell_order_id),
            ]:
                if route is None:
                    continue
                
                # Check if live order is gone (fully filled or cancelled)
                live_order = self.component.live_orders.get((event.order_book_id, order_id))
                if live_order is None:
                    self.component.mark_route_terminal(event.order_book_id, order_id)
                
                # Retire if terminal and awaiting is empty
                self.component.retire_terminal_route(event.order_book_id, order_id)

        except Exception:
            logger.exception("Error handling OnTrade")
            raise

    def forward_insert_to_orderbook(
        self, insert_request: order_book_pb2.InsertOrderRequest, internal_request_id: int
    ) -> None:
        """Forward an insert request to the order book."""
        logger.debug(
            f"Forwarding insert to order book "
            f"(internal_id={internal_request_id})"
        )
        self.send_message(common_pb2.MessageType.ORDER_BOOK_INSERT_ORDER_REQUEST, insert_request)

    def forward_cancel_to_orderbook(
        self, cancel_request: order_book_pb2.CancelOrderRequest, internal_request_id: int
    ) -> None:
        """Forward a cancel request to the order book."""
        logger.debug(
            f"Forwarding cancel to order book "
            f"(internal_id={internal_request_id})"
        )
        self.send_message(common_pb2.MessageType.ORDER_BOOK_CANCEL_ORDER_REQUEST, cancel_request)

    def on_disconnect(self) -> None:
        """Handle order-book disconnection.

        No recovery or cleanup is implemented here: the connection is assumed
        stable for the process lifetime. Future disconnect/outage handling
        will live on the order-book side, not in Execution.
        """
        logger.error("Order-book connection disconnected!")
