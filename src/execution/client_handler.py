"""Client handler for Execution component - manages login, insert, and cancel order requests."""

import logging
import socket
from collections import deque
from typing import Callable, Optional, List
from connection.connection_handler import ConnectionHandler
from connection.ip_address import IpAddress
from authentication.authenticator import Authenticator, Role, Service
from execution.component import INSERT, CANCEL
from proto import common_pb2, execution_pb2, order_book_pb2

logger = logging.getLogger(__name__)


class ExecutionClientHandler(ConnectionHandler):
    """Handles client connections: login, insert and cancel order requests."""

    def __init__(
        self,
        socket_fd: socket.socket,
        ip_address: IpAddress,
        close_callback: Callable[[], None],
        authenticator: Authenticator,
        component: "ExecutionComponent",  # type: ignore
    ) -> None:
        super().__init__(socket_fd, ip_address, close_callback)
        self.authenticator = authenticator
        self.component = component
        
        # Session state
        self.username: Optional[str] = None
        self.services: List[Service] = []
        
        # Request queue for ordered processing (FIFO per client)
        self.request_queue: deque = deque()
        
        # Client close state
        self.closed: bool = False
        self._close_callback_called: bool = False
        
        logger.info(f"ExecutionClientHandler created for {ip_address}")

    def _perform_cleanup(self) -> None:
        """Detach the connection from ongoing work. 
        
        Perform internal cleanup without invoking transport close callback.
        
        This is used by on_disconnect() (transport-initiated close) to avoid
        double-closing. For intentional closes initiated by handlers, use _close_client().
        """
        self.closed = True
        logger.debug(f"Performing cleanup for {self.ip_address} (username={self.username})")
        
        # Detach (not remove) pending requests to allow late responses
        detached_ids = self.component.detach_client_from_pending_requests(self)
        logger.debug(f"Detached {detached_ids} pending requests during cleanup")
        
        # Detach from all trade routes
        detached_count = self.component.detach_client_from_routes(self)
        logger.debug(f"Detached from {detached_count} trade routes during cleanup")
        
        # Clear the request queue
        self.request_queue.clear()

    def _close_client(self) -> None:
        """Idempotent close path: guard against recursive close calls.
        
        Used for intentional closes initiated by handlers (login failure, unknown message, etc).
        For transport-initiated disconnect, use on_disconnect() instead.
        """
        if self.closed:
            return
        
        logger.info(f"Closing ExecutionClientHandler for {self.ip_address} (username={self.username})")
        
        # Perform cleanup
        self._perform_cleanup()
        
        # Invoke close callback at most once (request transport to close)
        if not self._close_callback_called:
            self._close_callback_called = True
            self.close_callback()

    def handle_message(self, message_type: int, message: bytes) -> None:
        """Queue message and process requests in order."""
        logger.debug(f"Client handler received message_type={message_type}")
        
        # Reject messages from closed clients
        if self.closed:
            logger.warning(f"Ignoring message from closed client: message_type={message_type}")
            return
        
        # Enqueue the request
        self.request_queue.append((message_type, message))
        
        # Process all queued requests in order
        self._process_queued_requests()

    def _process_queued_requests(self) -> None:
        """Process all requests in the queue in order of arrival.
        
        Only processes while client is open. Dequeues before dispatch to avoid
        double-pop if a handler calls _close_client().
        """
        while self.request_queue and not self.closed:
            # Dequeue before dispatch to avoid double-pop if handler closes client
            message_type, message_bytes = self.request_queue.popleft()
            
            logger.debug(f"Processing queued request: message_type={message_type}")
            
            try:
                # Dispatch to appropriate handler
                if message_type == common_pb2.MessageType.AUTH_LOGIN_REQUEST:
                    self._handle_login(message_bytes)
                elif message_type == common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST:
                    self._handle_insert_order(message_bytes)
                elif message_type == common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST:
                    self._handle_cancel_order(message_bytes)
                else:
                    # Unknown message type from client - close client
                    logger.warning(f"Unknown message type from client: {message_type}")
                    self._close_client()
                    return
            except Exception:
                # Malformed/garbage request bytes (e.g. an invalid protobuf
                # payload) or any other unexpected failure while handling this
                # message are reachable from the network. TcpConnectionManager
                # re-raises exceptions out of handle_message, which would
                # otherwise crash the entire process for every other connection
                # too (see OrderBookShard.handle_request for the same precedent).
                # Log it, send a best-effort typed rejection for the request
                # kind we were processing, and keep this connection open.
                logger.exception(
                    f"Failed to handle message of type {message_type} from {self.ip_address}; rejecting it"
                )
                self._send_malformed_request_rejection(message_type)

    def _send_malformed_request_rejection(self, message_type: int) -> None:
        """Best-effort typed error response for a request that failed to process.

        request_id is always 0: a request that failed during parsing/handling
        cannot be trusted to carry a real request_id. This is an uncorrelated
        rejection, not tied to any specific outstanding request.
        """
        try:
            if message_type == common_pb2.MessageType.AUTH_LOGIN_REQUEST:
                response = common_pb2.LoginResponse(
                    request_id=0,
                    error_message="Malformed login request",
                )
                self.send_message(common_pb2.MessageType.AUTH_LOGIN_RESPONSE, response)
            elif message_type == common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST:
                response = execution_pb2.InsertOrderResponse(
                    request_id=0,
                    error_message="Malformed insert request",
                )
                self.send_message(common_pb2.MessageType.EXEC_INSERT_ORDER_RESPONSE, response)
            elif message_type == common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST:
                response = execution_pb2.CancelOrderResponse(
                    request_id=0,
                    order_id=0,
                    error_message="Malformed cancel request",
                )
                self.send_message(common_pb2.MessageType.EXEC_CANCEL_ORDER_RESPONSE, response)
            else:
                logger.warning(f"No rejection response available for message_type={message_type}")
        except Exception:
            logger.exception(f"Failed to send malformed-request rejection to {self.ip_address}")

    def _handle_login(self, message: bytes) -> None:
        """Handle login request with duplicate login detection and service checks."""
        try:
            login_request = common_pb2.LoginRequest()
            login_request.ParseFromString(message)
            logger.debug(f"Login request from {self.ip_address}: username={login_request.username}")
            
            # Check for duplicate login attempt
            if self.username is not None:
                logger.warning(
                    f"Duplicate login attempt for {login_request.username} "
                    f"(already logged in as {self.username})"
                )
                error_response = common_pb2.LoginResponse(
                    request_id=login_request.request_id,
                    error_message="Already logged in",
                )
                try:
                    self.send_message(common_pb2.MessageType.AUTH_LOGIN_RESPONSE, error_response)
                except Exception:
                    logger.exception("Failed to send duplicate login error response")
                self._close_client()
                return
            
            # Authenticate
            authenticated, services = self.authenticator.authenticate(
                login_request.username,
                login_request.password,
                Role.CLIENT,
            )
            
            if not authenticated:
                logger.warning(f"Login failed for {login_request.username}")
                error_response = common_pb2.LoginResponse(
                    request_id=login_request.request_id,
                    error_message="Invalid username or password",
                )
                try:
                    self.send_message(common_pb2.MessageType.AUTH_LOGIN_RESPONSE, error_response)
                except Exception:
                    logger.exception("Failed to send auth failure response")
                self._close_client()
                return
            
            # Check for Execution service permission
            if Service.EXECUTION not in services:
                logger.warning(f"User {login_request.username} missing EXECUTION service")
                error_response = common_pb2.LoginResponse(
                    request_id=login_request.request_id,
                    error_message="User does not have EXECUTION service",
                )
                try:
                    self.send_message(common_pb2.MessageType.AUTH_LOGIN_RESPONSE, error_response)
                except Exception:
                    logger.exception("Failed to send service permission error response")
                self._close_client()
                return
            
            # Store session
            self.username = login_request.username
            self.services = services
            logger.info(f"Login successful for {self.username}, services={[s.value for s in services]}")
            
            # Send success response
            success_response = common_pb2.LoginResponse(
                request_id=login_request.request_id,
                error_message="",
            )
            self.send_message(common_pb2.MessageType.AUTH_LOGIN_RESPONSE, success_response)
            
        except Exception:
            logger.exception("Error handling login request")
            raise

    def _handle_insert_order(self, message: bytes) -> None:
        """Handle insert order request."""
        try:
            insert_request = execution_pb2.InsertOrderRequest()
            insert_request.ParseFromString(message)
            logger.debug(
                f"Insert order request from {self.ip_address}: "
                f"request_id={insert_request.request_id}, "
                f"symbol={insert_request.instrument_symbol}"
            )
            
            # Check authentication
            if self.username is None:
                logger.warning("Insert from unauthenticated client, rejecting")
                error_response = execution_pb2.InsertOrderResponse(
                    request_id=insert_request.request_id,
                    error_message="Not authenticated",
                )
                self.send_message(common_pb2.MessageType.EXEC_INSERT_ORDER_RESPONSE, error_response)
                return
            
            # Check authorization
            if Service.EXECUTION not in self.services:
                logger.warning(f"User {self.username} missing EXECUTION service, rejecting insert")
                error_response = execution_pb2.InsertOrderResponse(
                    request_id=insert_request.request_id,
                    error_message="User does not have EXECUTION service",
                )
                self.send_message(common_pb2.MessageType.EXEC_INSERT_ORDER_RESPONSE, error_response)
                return
            
            # Resolve instrument to order_book_id
            order_book_id = self.component.resolve_instrument_to_order_book_id(
                insert_request.instrument_symbol
            )
            if order_book_id is None:
                logger.warning(f"Unknown instrument: {insert_request.instrument_symbol}")
                error_response = execution_pb2.InsertOrderResponse(
                    request_id=insert_request.request_id,
                    error_message=f"Unknown instrument: {insert_request.instrument_symbol}",
                )
                self.send_message(common_pb2.MessageType.EXEC_INSERT_ORDER_RESPONSE, error_response)
                return
            
            # Get the active order-book handler
            order_book_handler = self.component.order_book_handler
            if order_book_handler is None:
                logger.error("Order-book handler not available")
                error_response = execution_pb2.InsertOrderResponse(
                    request_id=insert_request.request_id,
                    error_message="Order book unavailable",
                )
                self.send_message(common_pb2.MessageType.EXEC_INSERT_ORDER_RESPONSE, error_response)
                return
            
            # Assign internal request ID
            internal_request_id = self.component.get_next_internal_request_id()
            
            # Register pending request
            self.component.register_pending_request(
                internal_request_id=internal_request_id,
                client_connection=self,
                original_request_id=insert_request.request_id,
                username=self.username,
                context=INSERT(order_book_id=order_book_id, quantity=insert_request.quantity),
            )
            
            # Build order-book insert request
            orderbook_insert_request = order_book_pb2.InsertOrderRequest(
                request_id=internal_request_id,
                order_book_id=order_book_id,
                side=insert_request.side,
                price=insert_request.price,
                quantity=insert_request.quantity,
                username=self.username,
            )
            
            # Forward to order book
            order_book_handler.forward_insert_to_orderbook(orderbook_insert_request, internal_request_id)
            logger.info(
                f"Forwarded insert to order book "
                f"(internal_id={internal_request_id})"
            )
            
        except Exception:
            logger.exception("Error handling insert order request")
            raise

    def _handle_cancel_order(self, message: bytes) -> None:
        """Handle cancel order request."""
        try:
            cancel_request = execution_pb2.CancelOrderRequest()
            cancel_request.ParseFromString(message)
            logger.debug(
                f"Cancel order request from {self.ip_address}: "
                f"request_id={cancel_request.request_id}, "
                f"symbol={cancel_request.instrument_symbol}, "
                f"order_id={cancel_request.order_id}"
            )

            # Check authentication
            if self.username is None:
                logger.warning("Cancel from unauthenticated client, rejecting")
                error_response = execution_pb2.CancelOrderResponse(
                    request_id=cancel_request.request_id,
                    error_message="Not authenticated",
                    order_id=cancel_request.order_id,
                )
                self.send_message(common_pb2.MessageType.EXEC_CANCEL_ORDER_RESPONSE, error_response)
                return

            # Check authorization
            if Service.EXECUTION not in self.services:
                logger.warning(f"User {self.username} missing EXECUTION service, rejecting cancel")
                error_response = execution_pb2.CancelOrderResponse(
                    request_id=cancel_request.request_id,
                    error_message="User does not have EXECUTION service",
                    order_id=cancel_request.order_id,
                )
                self.send_message(common_pb2.MessageType.EXEC_CANCEL_ORDER_RESPONSE, error_response)
                return

            # Resolve instrument to order_book_id
            order_book_id = self.component.resolve_instrument_to_order_book_id(
                cancel_request.instrument_symbol
            )
            if order_book_id is None:
                logger.warning(f"Unknown instrument: {cancel_request.instrument_symbol}")
                error_response = execution_pb2.CancelOrderResponse(
                    request_id=cancel_request.request_id,
                    error_message=f"Unknown instrument: {cancel_request.instrument_symbol}",
                    order_id=cancel_request.order_id,
                )
                self.send_message(common_pb2.MessageType.EXEC_CANCEL_ORDER_RESPONSE, error_response)
                return

            # Validate ownership. Unknown order and wrong-owner are reported
            # identically so existence of another user's order is not leaked.
            owner = self.component.get_username_for_order(order_book_id, cancel_request.order_id)
            if owner is None or owner != self.username:
                logger.warning(
                    f"User {self.username} attempted to cancel order_id={cancel_request.order_id} "
                    f"it does not own (order_book_id={order_book_id})"
                )
                error_response = execution_pb2.CancelOrderResponse(
                    request_id=cancel_request.request_id,
                    error_message="Order not found or not owned by user",
                    order_id=cancel_request.order_id,
                )
                self.send_message(common_pb2.MessageType.EXEC_CANCEL_ORDER_RESPONSE, error_response)
                return

            # Get the active order-book handler
            order_book_handler = self.component.order_book_handler
            if order_book_handler is None:
                logger.error("Order-book handler not available")
                error_response = execution_pb2.CancelOrderResponse(
                    request_id=cancel_request.request_id,
                    error_message="Order book unavailable",
                    order_id=cancel_request.order_id,
                )
                self.send_message(common_pb2.MessageType.EXEC_CANCEL_ORDER_RESPONSE, error_response)
                return

            # Assign internal request ID
            internal_request_id = self.component.get_next_internal_request_id()

            # Register pending request
            self.component.register_pending_request(
                internal_request_id=internal_request_id,
                client_connection=self,
                original_request_id=cancel_request.request_id,
                username=self.username,
                context=CANCEL(order_book_id=order_book_id, order_id=cancel_request.order_id),
            )

            # Build order-book cancel request
            orderbook_cancel_request = order_book_pb2.CancelOrderRequest(
                request_id=internal_request_id,
                order_book_id=order_book_id,
                order_id=cancel_request.order_id,
            )

            # Forward to order book
            order_book_handler.forward_cancel_to_orderbook(orderbook_cancel_request, internal_request_id)
            logger.info(
                f"Forwarded cancel to order book "
                f"(internal_id={internal_request_id})"
            )

        except Exception:
            logger.exception("Error handling cancel order request")
            raise

    def on_disconnect(self) -> None:
        """Handle transport-initiated client disconnection.
        
        Transport has already closed the socket and unregistered the connection,
        so we only perform local cleanup without requesting another transport close.
        """
        logger.info(f"Client {self.ip_address} disconnecting (username={self.username})")
        logger.debug(f"Queue depth at disconnect: {len(self.request_queue)}")
        
        # Perform cleanup without invoking close_callback (transport already closed)
        self._perform_cleanup()


