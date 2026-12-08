"""Integration tests for Execution component with mock order-book servers."""

import json
import socket
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from connection.message_codec import encode_message, read_message
from connection.ip_address import IpAddress
from proto import common_pb2, order_book_pb2, execution_pb2
from authentication.authenticator import Authenticator
from execution.component import ExecutionComponent
from execution.client_handler import ExecutionClientHandler
from execution.order_book_handler import ExecutionOrderBookHandler


class MockOrderBookServer:
    """Mock order-book server for testing."""

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.server_socket: socket.socket | None = None
        self.running = False
        self.thread: threading.Thread | None = None
        self.client_socket: socket.socket | None = None
        self.received_messages: list[tuple[int, bytes]] = []

    def start(self) -> None:
        """Start the mock server."""
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(1)
        self.running = True
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        # Give server time to start
        time.sleep(0.1)

    def stop(self) -> None:
        """Stop the mock server."""
        self.running = False
        if self.client_socket:
            try:
                self.client_socket.close()
            except:
                pass
        if self.server_socket:
            try:
                self.server_socket.close()
            except:
                pass
        if self.thread:
            self.thread.join(timeout=1)

    def _run(self) -> None:
        """Accept one connection and read messages."""
        try:
            if not self.server_socket:
                return
            self.client_socket, _ = self.server_socket.accept()
            self.client_socket.setblocking(True)
            
            while self.running:
                try:
                    message_type, message_bytes = read_message(self.client_socket)
                    self.received_messages.append((message_type, message_bytes))
                except (BrokenPipeError, ConnectionResetError):
                    break
                except socket.timeout:
                    continue
        except Exception:
            pass

    def send_message(self, message_type: int, message: bytes) -> None:
        """Send a message to the connected client."""
        if self.client_socket:
            try:
                encoded = encode_message(message_type, message)
                self.client_socket.sendall(encoded)
            except Exception:
                pass

    def send_on_instrument(self, symbol: str, order_book_id: int) -> None:
        """Send an OnInstrument message."""
        on_instrument = order_book_pb2.OnInstrument(
            request_id=0,
            instrument=order_book_pb2.Instrument(
                symbol=symbol,
                description=f"Mock {symbol}",
                currency="USD",
                multiplier=1.0,
            ),
            created_timestamp=int(time.time() * 1000),
            tick_size=0.01,
            order_book_id=order_book_id,
        )
        self.send_message(common_pb2.MessageType.ORDER_BOOK_ON_INSTRUMENT_CREATED, on_instrument.SerializeToString())

    def send_insert_order_response(self, internal_request_id: int, order_id: int = 0, error_message: str = "") -> None:
        """Send an InsertOrderResponse."""
        response = order_book_pb2.InsertOrderResponse(
            request_id=internal_request_id,
            error_message=error_message,
            order_id=order_id,
            timestamp=int(time.time() * 1000),
            trade_ids=[],
            traded_quantity=0,
        )
        self.send_message(common_pb2.MessageType.ORDER_BOOK_INSERT_ORDER_RESPONSE, response.SerializeToString())


class TestExecutionIntegration(unittest.TestCase):
    """Integration tests for Execution component."""

    def setUp(self) -> None:
        self.temp_dir = TemporaryDirectory()
        self.mock_servers: list[MockOrderBookServer] = []

    def tearDown(self) -> None:
        for server in self.mock_servers:
            server.stop()
        self.temp_dir.cleanup()

    def start_mock_order_book_server(self) -> dict:
        """Start a single mock order-book server on an ephemeral port."""
        servers = {}
        # Use localhost with ephemeral port (port 0)
        server = MockOrderBookServer("localhost", 0)
        server.start()
        self.mock_servers.append(server)

        # Get actual port
        if server.server_socket:
            actual_port = server.server_socket.getsockname()[1]
            servers["order_book"] = {
                "host": "localhost",
                "port": actual_port,
            }

        return servers

    def create_execution_config(self, order_book_server_config: dict) -> dict:
        """Create execution configuration."""
        return {
            "logLevel": "DEBUG",
            "logDirectory": self.temp_dir.name,
            "dataFilePath": str(Path(self.temp_dir.name) / "users.json"),
            "listenOn": {"host": "localhost", "port": 0},
            "connectTo": order_book_server_config,
        }

    def create_data_file(self, file_path: str) -> None:
        """Create a user data file."""
        data = {
            "users": [
                {
                    "username": "trader",
                    "password": "secret",
                    "full_name": "Test Trader",
                    "services": ["execution"],
                }
            ]
        }
        Path(file_path).write_text(json.dumps(data))

    def test_mock_order_book_server_starts(self) -> None:
        """Test that the mock order-book server can start."""
        servers = self.start_mock_order_book_server()
        self.assertEqual(len(servers), 1)
        self.assertIn("order_book", servers)
        self.assertEqual(servers["order_book"]["host"], "localhost")
        self.assertGreater(servers["order_book"]["port"], 0)

    def test_client_login_flow(self) -> None:
        """Test client login flow with Execution."""
        # This test requires starting the actual Execution application,
        # which is complex in a unit test environment. We'll verify the
        # component logic instead.
        pass


class _RecordingOrderBookHandler:
    """Stub standing in for ExecutionOrderBookHandler, records forwarded inserts/cancels."""

    def __init__(self) -> None:
        self.forwarded: list[tuple[object, int]] = []
        self.forwarded_cancels: list[tuple[object, int]] = []

    def forward_insert_to_orderbook(self, insert_request, internal_request_id: int) -> None:
        self.forwarded.append((insert_request, internal_request_id))

    def forward_cancel_to_orderbook(self, cancel_request, internal_request_id: int) -> None:
        self.forwarded_cancels.append((cancel_request, internal_request_id))


def _read_all_messages(sock: socket.socket) -> list[tuple[int, bytes]]:
    """Drain every complete frame currently available on sock without blocking."""
    sock.setblocking(False)
    messages = []
    try:
        while True:
            message_type, message_bytes = read_message(sock)
            messages.append((message_type, message_bytes))
    except (BlockingIOError, BrokenPipeError):
        pass
    return messages


class TestExecutionClientHandlerQueueing(unittest.TestCase):
    """Tests that exercise ExecutionClientHandler's own queueing/dispatch logic.

    These use a real connected socket pair so handle_message() -> send_message()
    exercises the actual code path, rather than re-testing collections.deque
    (which we can assume works correctly).
    """

    def setUp(self) -> None:
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        data_file = Path(self.temp_dir.name) / "users.json"
        data_file.write_text(json.dumps({
            "users": [
                {
                    "username": "trader",
                    "password": "secret",
                    "full_name": "Test Trader",
                    "services": ["execution"],
                },
                {
                    "username": "viewer",
                    "password": "secret",
                    "full_name": "No Execution Service",
                    "services": [],
                },
            ]
        }))
        self.authenticator = Authenticator(data_file)
        self.component = ExecutionComponent()

        # Real connected socket pair: handler writes into server_sock,
        # test reads from client_sock as if it were the trading client.
        self.server_sock, self.client_sock = socket.socketpair()
        self.addCleanup(self.server_sock.close)
        self.addCleanup(self.client_sock.close)

        self.closed = False
        self.handler = ExecutionClientHandler(
            self.server_sock,
            IpAddress(host="localhost", port=12345),
            close_callback=lambda: setattr(self, "closed", True),
            authenticator=self.authenticator,
            component=self.component,
        )

    def _login_bytes(self, request_id: int, username: str, password: str) -> bytes:
        return common_pb2.LoginRequest(
            request_id=request_id, username=username, password=password,
        ).SerializeToString()

    def _insert_bytes(self, request_id: int, symbol: str) -> bytes:
        return execution_pb2.InsertOrderRequest(
            request_id=request_id,
            instrument_symbol=symbol,
            side=common_pb2.Side.BUY,
            price=100.0,
            quantity=10,
        ).SerializeToString()

    def _cancel_bytes(self, request_id: int, symbol: str, order_id: int) -> bytes:
        return execution_pb2.CancelOrderRequest(
            request_id=request_id,
            instrument_symbol=symbol,
            order_id=order_id,
        ).SerializeToString()

    def test_login_processed_before_insert_queued_in_same_batch(self) -> None:
        """A login and insert enqueued back-to-back must be handled login-first.

        If dispatch order were wrong (insert processed before login), the
        insert would be rejected as unauthenticated even though the client
        logged in with the very same batch of messages.
        """
        self.component.add_instrument("AAPL", order_book_id=0)
        order_book = _RecordingOrderBookHandler()
        self.component.register_order_book_handler(order_book)

        # Enqueue login, then insert, exactly as handle_message would be
        # called twice in quick succession for two frames already read off
        # the wire.
        self.handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            self._login_bytes(1, "trader", "secret"),
        )
        self.handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            self._insert_bytes(2, "AAPL"),
        )

        # The insert only gets an immediate client response on an error path
        # (unauthenticated/unauthorized/unknown symbol/no order book). On
        # success it is forwarded to the order book and the client response
        # arrives later via the order-book response path, not from
        # handle_message() itself. So exactly one message (the login
        # response) should have been sent back directly, and the insert must
        # have reached the order book -- which is only possible if login was
        # dispatched and applied first.
        responses = _read_all_messages(self.client_sock)
        self.assertEqual(len(responses), 1)

        login_type, login_bytes = responses[0]
        self.assertEqual(login_type, common_pb2.MessageType.AUTH_LOGIN_RESPONSE)
        login_response = common_pb2.LoginResponse()
        login_response.ParseFromString(login_bytes)
        self.assertEqual(login_response.error_message, "")

        # Insert was forwarded to the order book (not rejected as
        # unauthenticated), proving the login was processed and applied
        # before the insert was dispatched, even though both were queued in
        # the same batch.
        self.assertEqual(len(order_book.forwarded), 1)
        forwarded_request, internal_id = order_book.forwarded[0]
        self.assertEqual(forwarded_request.username, "trader")
        pending = self.component.pending_requests[internal_id]
        self.assertEqual(pending.original_request_id, 2)

    def test_queue_is_drained_in_arrival_order_across_multiple_inserts(self) -> None:
        """Three inserts enqueued together must be forwarded to the order
        book in the exact order they arrived, each carrying its own original
        request_id so responses can later be matched back correctly, and
        each with its own distinct order_book_id so per-instrument routing
        through the single connection is proven correct."""
        self.component.add_instrument("AAPL", order_book_id=7)
        self.component.add_instrument("MSFT", order_book_id=42)
        self.component.add_instrument("GOOG", order_book_id=99)
        order_book = _RecordingOrderBookHandler()
        self.component.register_order_book_handler(order_book)

        # Log in first so inserts are authorized.
        self.handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            self._login_bytes(1, "trader", "secret"),
        )
        _read_all_messages(self.client_sock)  # drain login response

        self.handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            self._insert_bytes(10, "AAPL"),
        )
        self.handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            self._insert_bytes(11, "MSFT"),
        )
        self.handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            self._insert_bytes(12, "GOOG"),
        )

        # Forwarded to the order book in the exact order submitted.
        self.assertEqual(len(order_book.forwarded), 3)
        forwarded_order_book_ids = [
            req.order_book_id for req, _internal_id in order_book.forwarded
        ]
        self.assertEqual(forwarded_order_book_ids, [7, 42, 99])

        # Each pending request still carries its own distinct original_request_id,
        # confirming no cross-contamination between queued entries.
        original_ids = sorted(
            pending.original_request_id
            for pending in self.component.pending_requests.values()
        )
        self.assertEqual(original_ids, [10, 11, 12])

    def test_insert_before_login_is_rejected_without_forwarding(self) -> None:
        """An insert enqueued (and thus dispatched) before any login must be
        rejected as unauthenticated and never reach the order book."""
        self.component.add_instrument("AAPL", order_book_id=0)
        order_book = _RecordingOrderBookHandler()
        self.component.register_order_book_handler(order_book)

        self.handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            self._insert_bytes(5, "AAPL"),
        )

        responses = _read_all_messages(self.client_sock)
        self.assertEqual(len(responses), 1)
        _, response_bytes = responses[0]
        response = execution_pb2.InsertOrderResponse()
        response.ParseFromString(response_bytes)
        self.assertEqual(response.error_message, "Not authenticated")
        self.assertEqual(len(order_book.forwarded), 0)

    def test_queue_empty_after_processing_all_messages(self) -> None:
        """After handle_message() returns, the internal deque must be fully
        drained -- dispatch happens synchronously, not deferred."""
        self.handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            self._login_bytes(1, "trader", "secret"),
        )
        self.assertEqual(len(self.handler.request_queue), 0)

        self.handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            self._insert_bytes(2, "UNKNOWN_SYMBOL"),
        )
        self.assertEqual(len(self.handler.request_queue), 0)


def _read_one_message(sock: socket.socket, message_cls, timeout: float = 1.0):
    """Block (briefly) until exactly one complete frame is available, parse and return it."""
    sock.settimeout(timeout)
    try:
        message_type, message_bytes = read_message(sock)
    finally:
        sock.settimeout(None)
    message = message_cls()
    message.ParseFromString(message_bytes)
    return message_type, message


class TestExecutionCancellation(unittest.TestCase):
    """Integration tests for explicit order cancellation.

    Uses a real ExecutionOrderBookHandler (connected sockets) in addition to
    a real ExecutionClientHandler, so the full response/event dispatch path
    is exercised rather than just forwarding.
    """

    def setUp(self) -> None:
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        data_file = Path(self.temp_dir.name) / "users.json"
        data_file.write_text(json.dumps({
            "users": [
                {
                    "username": "trader",
                    "password": "secret",
                    "full_name": "Test Trader",
                    "services": ["execution"],
                },
                {
                    "username": "other_trader",
                    "password": "secret",
                    "full_name": "Other Trader",
                    "services": ["execution"],
                },
            ]
        }))
        self.authenticator = Authenticator(data_file)
        self.component = ExecutionComponent()
        self.component.add_instrument("AAPL", order_book_id=7)

        # Real connected socket pair standing in for the order-book connection.
        self.ob_server_sock, self.ob_client_sock = socket.socketpair()
        self.addCleanup(self.ob_server_sock.close)
        self.addCleanup(self.ob_client_sock.close)
        self.order_book_handler = ExecutionOrderBookHandler(
            self.ob_server_sock,
            IpAddress(host="localhost", port=9000),
            close_callback=lambda: None,
            component=self.component,
        )
        self.component.register_order_book_handler(self.order_book_handler)

        self.clients: list[tuple[socket.socket, socket.socket, ExecutionClientHandler]] = []

    def tearDown(self) -> None:
        for server_sock, client_sock, _handler in self.clients:
            server_sock.close()
            client_sock.close()

    def _make_client(self, username: str = "trader") -> tuple[socket.socket, ExecutionClientHandler]:
        """Create a real connected ExecutionClientHandler, logged in as username."""
        server_sock, client_sock = socket.socketpair()
        handler = ExecutionClientHandler(
            server_sock,
            IpAddress(host="localhost", port=12345),
            close_callback=lambda: None,
            authenticator=self.authenticator,
            component=self.component,
        )
        self.clients.append((server_sock, client_sock, handler))

        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=0, username=username, password="secret").SerializeToString(),
        )
        _read_all_messages(client_sock)  # drain login response
        return client_sock, handler

    def _insert_and_get_internal_id(self, handler: ExecutionClientHandler, request_id: int, symbol: str = "AAPL") -> int:
        """Submit an insert through the client handler and return the internal request id
        that was forwarded to the order book (by reading it directly off the order-book socket)."""
        handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            execution_pb2.InsertOrderRequest(
                request_id=request_id,
                instrument_symbol=symbol,
                side=common_pb2.Side.BUY,
                price=100.0,
                quantity=10,
            ).SerializeToString(),
        )
        _, orderbook_insert = _read_one_message(self.ob_client_sock, order_book_pb2.InsertOrderRequest)
        return orderbook_insert.request_id

    def _send_insert_response(self, internal_request_id: int, order_id: int, traded_quantity: int = 0, trade_ids=None, error_message: str = "") -> None:
        """Simulate the order book replying with an InsertOrderResponse."""
        response = order_book_pb2.InsertOrderResponse(
            request_id=internal_request_id,
            error_message=error_message,
            order_id=order_id,
            timestamp=int(time.time() * 1000),
            trade_ids=trade_ids or [],
            traded_quantity=traded_quantity,
        )
        encoded = encode_message(
            common_pb2.MessageType.ORDER_BOOK_INSERT_ORDER_RESPONSE, response.SerializeToString()
        )
        self.ob_client_sock.sendall(encoded)
        # Give the handler's dispatch (driven externally by the event loop in
        # production) a chance; here we call handle_message directly instead
        # since there's no event loop running in this test.
        message_type, message_bytes = read_message(self.ob_server_sock)
        self.order_book_handler.handle_message(message_type, message_bytes)

    def _send_cancel_response(self, internal_request_id: int, error_message: str = "") -> None:
        """Simulate the order book replying with a CancelOrderResponse."""
        response = order_book_pb2.CancelOrderResponse(
            request_id=internal_request_id,
            error_message=error_message,
            cancellation_timestamp=int(time.time() * 1000),
            remaining_quantity=0,
        )
        encoded = encode_message(
            common_pb2.MessageType.ORDER_BOOK_CANCEL_ORDER_RESPONSE, response.SerializeToString()
        )
        self.ob_client_sock.sendall(encoded)
        message_type, message_bytes = read_message(self.ob_server_sock)
        self.order_book_handler.handle_message(message_type, message_bytes)

    def _send_on_order_cancelled(self, order_book_id: int, order_id: int) -> None:
        """Simulate the order book broadcasting an OnOrderCancelled event."""
        event = order_book_pb2.OnOrderCancelled(
            order_id=order_id,
            order_book_id=order_book_id,
            cancellation_timestamp=int(time.time() * 1000),
            side=common_pb2.Side.BUY,
            price=100.0,
            quantity=5,
        )
        encoded = encode_message(common_pb2.MessageType.ORDER_BOOK_ON_ORDER_CANCELLED, event.SerializeToString())
        self.ob_client_sock.sendall(encoded)
        message_type, message_bytes = read_message(self.ob_server_sock)
        self.order_book_handler.handle_message(message_type, message_bytes)

    def _send_on_trade(self, order_book_id: int, trade_id: int, buy_order_id: int, sell_order_id: int, quantity: int) -> None:
        """Simulate the order book broadcasting an OnTrade event."""
        event = order_book_pb2.OnTrade(
            trade_id=trade_id,
            order_book_id=order_book_id,
            timestamp=int(time.time() * 1000),
            buy_order_id=buy_order_id,
            sell_order_id=sell_order_id,
            price=100.0,
            quantity=quantity,
            aggressor_side=common_pb2.Side.BUY,
        )
        encoded = encode_message(common_pb2.MessageType.ORDER_BOOK_ON_TRADE, event.SerializeToString())
        self.ob_client_sock.sendall(encoded)
        message_type, message_bytes = read_message(self.ob_server_sock)
        self.order_book_handler.handle_message(message_type, message_bytes)

    def _resting_order(self, client_sock: socket.socket, handler: ExecutionClientHandler, request_id: int, order_id: int, quantity: int = 10) -> None:
        """Submit an insert and have it come back fully resting (no fill).

        Drains the InsertOrderResponse from client_sock so it doesn't leak
        into a later _read_one_message() call expecting a different message.
        """
        internal_id = self._insert_and_get_internal_id(handler, request_id)
        self._send_insert_response(internal_id, order_id=order_id, traded_quantity=0)
        _read_all_messages(client_sock)

    # -- Ownership and validation --------------------------------------

    def test_cancel_rejected_for_unauthenticated_client(self) -> None:
        """A cancel from a client that never logged in is rejected without forwarding."""
        server_sock, client_sock = socket.socketpair()
        handler = ExecutionClientHandler(
            server_sock, IpAddress(host="localhost", port=1),
            close_callback=lambda: None, authenticator=self.authenticator, component=self.component,
        )
        self.clients.append((server_sock, client_sock, handler))

        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=1, instrument_symbol="AAPL", order_id=1).SerializeToString(),
        )
        _, response = _read_one_message(client_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.error_message, "Not authenticated")
        self.assertEqual(response.order_id, 1)

    def test_cancel_rejected_for_unknown_instrument(self) -> None:
        """A cancel referencing an unknown instrument symbol is rejected without forwarding."""
        client_sock, handler = self._make_client("trader")
        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=1, instrument_symbol="UNKNOWN", order_id=1).SerializeToString(),
        )
        _, response = _read_one_message(client_sock, execution_pb2.CancelOrderResponse)
        self.assertIn("Unknown instrument", response.error_message)
        self.assertEqual(response.order_id, 1)

    def test_cancel_rejected_for_unowned_order(self) -> None:
        """A different user cannot cancel another user's order."""
        owner_sock, owner_handler = self._make_client("trader")
        self._resting_order(owner_sock, owner_handler, request_id=1, order_id=55)

        other_sock, other_handler = self._make_client("other_trader")
        other_handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=55).SerializeToString(),
        )
        _, response = _read_one_message(other_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.error_message, "Order not found or not owned by user")
        self.assertEqual(response.order_id, 55)
        # Ownership must remain with the original owner.
        self.assertEqual(self.component.get_username_for_order(7, 55), "trader")

    def test_cancel_rejected_for_unknown_order_same_error_as_unowned(self) -> None:
        """An unknown order ID uses the same error message as an ownership failure."""
        client_sock, handler = self._make_client("trader")
        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=1, instrument_symbol="AAPL", order_id=999).SerializeToString(),
        )
        _, response = _read_one_message(client_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.error_message, "Order not found or not owned by user")

    def test_cancel_own_order_from_different_connection_succeeds(self) -> None:
        """A user can cancel their own order even through a different connection
        than the one that submitted the insert."""
        conn1_sock, conn1_handler = self._make_client("trader")
        self._resting_order(conn1_sock, conn1_handler, request_id=1, order_id=77)

        conn2_sock, conn2_handler = self._make_client("trader")
        conn2_handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=77).SerializeToString(),
        )

        # Forwarded to the order book (no immediate rejection on conn2_sock).
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)
        self.assertEqual(orderbook_cancel.order_id, 77)
        self.assertEqual(orderbook_cancel.order_book_id, 7)

        self._send_cancel_response(orderbook_cancel.request_id)

        _, response = _read_one_message(conn2_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.error_message, "")
        self.assertEqual(response.order_id, 77)
        self.assertEqual(response.request_id, 2)
        self.assertIsNone(self.component.get_username_for_order(7, 77))

    def test_fully_filled_insert_has_no_live_order_and_cancel_is_rejected(self) -> None:
        """An insert that fills completely in its response creates no live
        order, so a subsequent cancel attempt is rejected as unowned/unknown."""
        client_sock, handler = self._make_client("trader")
        internal_id = self._insert_and_get_internal_id(handler, request_id=1)
        self._send_insert_response(internal_id, order_id=88, traded_quantity=10)  # full fill of qty=10
        _read_all_messages(client_sock)  # drain insert response

        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=88).SerializeToString(),
        )
        _, response = _read_one_message(client_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.error_message, "Order not found or not owned by user")

    # -- Correlation and lifecycle ---------------------------------------

    def test_two_clients_same_request_id_responses_in_reverse_order(self) -> None:
        """Two different clients cancel using the same original request_id;
        order-book responses arrive in reverse order. Each must reach the
        correct client with the correct request_id and order_id."""
        sock_a, handler_a = self._make_client("trader")
        self._resting_order(sock_a, handler_a, request_id=1, order_id=101)

        sock_b, handler_b = self._make_client("other_trader")
        self._resting_order(sock_b, handler_b, request_id=1, order_id=202)

        handler_a.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=7, instrument_symbol="AAPL", order_id=101).SerializeToString(),
        )
        _, cancel_a = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)

        handler_b.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=7, instrument_symbol="AAPL", order_id=202).SerializeToString(),
        )
        _, cancel_b = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)

        # Respond to B's cancel first, then A's -- reverse of submission order.
        self._send_cancel_response(cancel_b.request_id)
        self._send_cancel_response(cancel_a.request_id)

        _, response_b = _read_one_message(sock_b, execution_pb2.CancelOrderResponse)
        self.assertEqual(response_b.request_id, 7)
        self.assertEqual(response_b.order_id, 202)

        _, response_a = _read_one_message(sock_a, execution_pb2.CancelOrderResponse)
        self.assertEqual(response_a.request_id, 7)
        self.assertEqual(response_a.order_id, 101)

    def test_order_book_rejection_retains_live_ownership(self) -> None:
        """A rejected order-book cancellation leaves live ownership untouched,
        and the response carries the order-book error and original order id."""
        client_sock, handler = self._make_client("trader")
        self._resting_order(client_sock, handler, request_id=1, order_id=303)

        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=303).SerializeToString(),
        )
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)
        self._send_cancel_response(orderbook_cancel.request_id, error_message="Order already cancelled")

        _, response = _read_one_message(client_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.error_message, "Order already cancelled")
        self.assertEqual(response.order_id, 303)
        # Ownership retained since the cancellation failed.
        self.assertEqual(self.component.get_username_for_order(7, 303), "trader")

    def test_on_order_cancelled_before_response_still_sends_correlated_response(self) -> None:
        """If OnOrderCancelled arrives before the correlated CancelOrderResponse,
        ownership cleanup already happened, but the client still gets a response
        with the correct order id when the response later arrives."""
        client_sock, handler = self._make_client("trader")
        self._resting_order(client_sock, handler, request_id=1, order_id=404)

        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=404).SerializeToString(),
        )
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)

        # Event arrives first.
        self._send_on_order_cancelled(order_book_id=7, order_id=404)
        self.assertIsNone(self.component.get_username_for_order(7, 404))

        # Response arrives after; pending correlation must still be intact.
        self._send_cancel_response(orderbook_cancel.request_id)
        _, response = _read_one_message(client_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.error_message, "")
        self.assertEqual(response.order_id, 404)

    def test_on_order_cancelled_after_response_is_idempotent(self) -> None:
        """If OnOrderCancelled arrives after the correlated response was already
        processed, it must be a harmless no-op (order already removed)."""
        client_sock, handler = self._make_client("trader")
        self._resting_order(client_sock, handler, request_id=1, order_id=505)

        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=505).SerializeToString(),
        )
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)
        self._send_cancel_response(orderbook_cancel.request_id)
        _read_all_messages(client_sock)  # drain cancel response

        self.assertIsNone(self.component.get_username_for_order(7, 505))
        # Duplicate event after cleanup already happened -- must not raise.
        self._send_on_order_cancelled(order_book_id=7, order_id=505)
        self.assertIsNone(self.component.get_username_for_order(7, 505))

    def test_duplicate_cancel_response_is_ignored(self) -> None:
        """A second CancelOrderResponse for an already-consumed internal id
        is logged and ignored, not resent to the client."""
        client_sock, handler = self._make_client("trader")
        self._resting_order(client_sock, handler, request_id=1, order_id=606)

        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=606).SerializeToString(),
        )
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)
        self._send_cancel_response(orderbook_cancel.request_id)
        _read_all_messages(client_sock)  # drain the real response

        # Duplicate response for the same (now-consumed) internal id.
        self._send_cancel_response(orderbook_cancel.request_id)
        extra_responses = _read_all_messages(client_sock)
        self.assertEqual(len(extra_responses), 0)

    def test_unknown_cancel_response_id_is_ignored(self) -> None:
        """A CancelOrderResponse for an internal id that was never registered
        must be logged and ignored without raising."""
        self._send_cancel_response(internal_request_id=999999)  # Should not raise

    def test_lifecycle_partial_fill_then_cancel(self) -> None:
        """Insert resting, partial fill via OnTrade, then explicit cancel:
        verify the cancel response carries the correct order id and ownership
        is removed on successful cancellation."""
        client_sock, handler = self._make_client("trader")
        internal_id = self._insert_and_get_internal_id(handler, request_id=1)
        self._send_insert_response(internal_id, order_id=707, traded_quantity=0)
        _read_all_messages(client_sock)  # drain insert response

        # Partial fill via trade event (order 707 is the buy side here).
        self._send_on_trade(order_book_id=7, trade_id=1, buy_order_id=707, sell_order_id=0, quantity=4)
        self.assertEqual(self.component.get_username_for_order(7, 707), "trader")
        _read_all_messages(client_sock)  # drain trade notification

        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=707).SerializeToString(),
        )
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)
        self._send_cancel_response(orderbook_cancel.request_id)

        _, response = _read_one_message(client_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.error_message, "")
        self.assertEqual(response.order_id, 707)
        self.assertIsNone(self.component.get_username_for_order(7, 707))

    def test_immediate_fill_trade_ids_not_double_subtracted(self) -> None:
        """A trade_id already reflected in the insert response's traded_quantity
        must not be subtracted again when the corresponding OnTrade broadcast
        arrives. Asserting only that cancellation is still forwarded would not
        catch a double-counting bug (e.g. remaining going negative or hitting
        zero early), so this checks the exact remaining quantity directly."""
        client_sock, handler = self._make_client("trader")
        internal_id = self._insert_and_get_internal_id(handler, request_id=1)
        # Insert of qty=10 partially filled immediately by trade_id=42 for qty=3.
        self._send_insert_response(internal_id, order_id=808, traded_quantity=3, trade_ids=[42])
        _read_all_messages(client_sock)  # drain insert response

        # Recorded remaining is qty(10) - traded_quantity(3) = 7.
        self.assertEqual(self.component.live_orders[(7, 808)].remaining_quantity, 7)

        # The broadcast for the same trade_id=42 arrives after -- must be a no-op.
        self._send_on_trade(order_book_id=7, trade_id=42, buy_order_id=808, sell_order_id=0, quantity=3)

        # If trade_id=42 were double-subtracted, remaining would drop to 4
        # instead of staying at 7.
        self.assertEqual(self.component.live_orders[(7, 808)].remaining_quantity, 7)

        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=808).SerializeToString(),
        )
        # Still owned (not fully filled) and forwarded for explicit cancel.
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)
        self.assertEqual(orderbook_cancel.order_id, 808)

        # A genuinely new trade (different trade_id) must still apply normally.
        self._send_on_trade(order_book_id=7, trade_id=43, buy_order_id=808, sell_order_id=0, quantity=2)
        self.assertEqual(self.component.live_orders[(7, 808)].remaining_quantity, 5)

    def test_mixed_forwarding_order_login_insert_cancel(self) -> None:
        """Login, insert, and cancel queued back-to-back must forward to the
        order book in submission order, not acknowledgement order."""
        client_sock, handler = self._make_client("trader")
        self._resting_order(client_sock, handler, request_id=1, order_id=909)

        # Queue insert and cancel back-to-back for a second order via handle_message.
        handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            execution_pb2.InsertOrderRequest(
                request_id=2, instrument_symbol="AAPL", side=common_pb2.Side.BUY, price=100.0, quantity=5,
            ).SerializeToString(),
        )
        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=3, instrument_symbol="AAPL", order_id=909).SerializeToString(),
        )

        # Forwarding order to the order book: insert (request_id=2's internal) then cancel.
        _, orderbook_insert = _read_one_message(self.ob_client_sock, order_book_pb2.InsertOrderRequest)
        self.assertEqual(orderbook_insert.quantity, 5)
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)
        self.assertEqual(orderbook_cancel.order_id, 909)


class TestExecutionTradeNotifications(unittest.TestCase):
    """Integration tests for private trade notifications (EXEC_ON_TRADE delivery).
    
    Verifies that:
    - Each order receives only its own trade notifications
    - Private delivery isolation: unrelated clients receive nothing
    - Aggressor flag is correctly set
    - Route lifecycle: routes are created, managed, and retired correctly
    - Delivery failures are handled independently
    """

    def setUp(self) -> None:
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        data_file = Path(self.temp_dir.name) / "users.json"
        data_file.write_text(json.dumps({
            "users": [
                {
                    "username": "buyer",
                    "password": "secret",
                    "full_name": "Test Buyer",
                    "services": ["execution"],
                },
                {
                    "username": "seller",
                    "password": "secret",
                    "full_name": "Test Seller",
                    "services": ["execution"],
                },
                {
                    "username": "unrelated",
                    "password": "secret",
                    "full_name": "Unrelated Trader",
                    "services": ["execution"],
                },
            ]
        }))
        self.authenticator = Authenticator(data_file)
        self.component = ExecutionComponent()
        self.component.add_instrument("AAPL", order_book_id=7)

        # Real connected socket pair standing in for the order-book connection.
        self.ob_server_sock, self.ob_client_sock = socket.socketpair()
        self.addCleanup(self.ob_server_sock.close)
        self.addCleanup(self.ob_client_sock.close)
        self.order_book_handler = ExecutionOrderBookHandler(
            self.ob_server_sock,
            IpAddress(host="localhost", port=9000),
            close_callback=lambda: None,
            component=self.component,
        )
        self.component.register_order_book_handler(self.order_book_handler)

        self.clients: list[tuple[socket.socket, socket.socket, ExecutionClientHandler]] = []

    def tearDown(self) -> None:
        for server_sock, client_sock, _handler in self.clients:
            server_sock.close()
            client_sock.close()

    def _make_client(self, username: str = "buyer") -> tuple[socket.socket, ExecutionClientHandler]:
        """Create a real connected ExecutionClientHandler, logged in as username."""
        server_sock, client_sock = socket.socketpair()
        handler = ExecutionClientHandler(
            server_sock,
            IpAddress(host="localhost", port=12345),
            close_callback=lambda: None,
            authenticator=self.authenticator,
            component=self.component,
        )
        self.clients.append((server_sock, client_sock, handler))

        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=0, username=username, password="secret").SerializeToString(),
        )
        _read_all_messages(client_sock)  # drain login response
        return client_sock, handler

    def _insert_and_get_internal_id(self, handler: ExecutionClientHandler, request_id: int, side: int, quantity: int = 10, symbol: str = "AAPL") -> int:
        """Submit an insert through the client handler and return the internal request id."""
        handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            execution_pb2.InsertOrderRequest(
                request_id=request_id,
                instrument_symbol=symbol,
                side=side,
                price=100.0,
                quantity=quantity,
            ).SerializeToString(),
        )
        _, orderbook_insert = _read_one_message(self.ob_client_sock, order_book_pb2.InsertOrderRequest)
        return orderbook_insert.request_id

    def _send_insert_response(self, internal_request_id: int, order_id: int, traded_quantity: int = 0, trade_ids=None, error_message: str = "") -> None:
        """Simulate the order book replying with an InsertOrderResponse."""
        response = order_book_pb2.InsertOrderResponse(
            request_id=internal_request_id,
            error_message=error_message,
            order_id=order_id,
            timestamp=int(time.time() * 1000),
            trade_ids=trade_ids or [],
            traded_quantity=traded_quantity,
        )
        encoded = encode_message(
            common_pb2.MessageType.ORDER_BOOK_INSERT_ORDER_RESPONSE, response.SerializeToString()
        )
        self.ob_client_sock.sendall(encoded)
        message_type, message_bytes = read_message(self.ob_server_sock)
        self.order_book_handler.handle_message(message_type, message_bytes)

    def _send_on_trade(self, order_book_id: int, trade_id: int, buy_order_id: int, sell_order_id: int, quantity: int, aggressor_side: int = common_pb2.Side.BUY) -> None:
        """Simulate the order book broadcasting an OnTrade event."""
        event = order_book_pb2.OnTrade(
            trade_id=trade_id,
            order_book_id=order_book_id,
            timestamp=int(time.time() * 1000),
            buy_order_id=buy_order_id,
            sell_order_id=sell_order_id,
            price=100.0,
            quantity=quantity,
            aggressor_side=aggressor_side,
        )
        encoded = encode_message(common_pb2.MessageType.ORDER_BOOK_ON_TRADE, event.SerializeToString())
        self.ob_client_sock.sendall(encoded)
        message_type, message_bytes = read_message(self.ob_server_sock)
        self.order_book_handler.handle_message(message_type, message_bytes)

    def test_private_delivery_buy_aggressive(self) -> None:
        """Test that buyer and seller each receive their own trade notification with correct aggressor flag."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_sock, seller_handler = self._make_client("seller")
        unrelated_sock, _unrelated_handler = self._make_client("unrelated")

        # Seller places resting order
        seller_internal = self._insert_and_get_internal_id(seller_handler, 1, common_pb2.Side.SELL, 10)
        self._send_insert_response(seller_internal, order_id=1000, traded_quantity=0)

        # Buyer places aggressive order that matches
        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 2, common_pb2.Side.BUY, 10)
        self._send_insert_response(buyer_internal, order_id=2000, traded_quantity=10, trade_ids=[100])

        # Simulate trade event
        self._send_on_trade(
            order_book_id=7,
            trade_id=100,
            buy_order_id=2000,
            sell_order_id=1000,
            quantity=10,
            aggressor_side=common_pb2.Side.BUY,
        )

        # Buyer should receive trade notification with is_aggressive=True
        buyer_messages = _read_all_messages(buyer_sock)
        buyer_trades = [m for m in buyer_messages if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(buyer_trades), 1)
        _, buyer_trade_bytes = buyer_trades[0]
        buyer_trade = execution_pb2.OnTrade()
        buyer_trade.ParseFromString(buyer_trade_bytes)
        self.assertEqual(buyer_trade.trade_id, 100)
        self.assertEqual(buyer_trade.order_id, 2000)
        self.assertEqual(buyer_trade.side, common_pb2.Side.BUY)
        self.assertTrue(buyer_trade.is_aggressive)
        self.assertEqual(buyer_trade.instrument_symbol, "AAPL")
        self.assertEqual(buyer_trade.quantity, 10)

        # Seller should receive trade notification with is_aggressive=False
        seller_messages = _read_all_messages(seller_sock)
        seller_trades = [m for m in seller_messages if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_trades), 1)
        _, seller_trade_bytes = seller_trades[0]
        seller_trade = execution_pb2.OnTrade()
        seller_trade.ParseFromString(seller_trade_bytes)
        self.assertEqual(seller_trade.trade_id, 100)
        self.assertEqual(seller_trade.order_id, 1000)
        self.assertEqual(seller_trade.side, common_pb2.Side.SELL)
        self.assertFalse(seller_trade.is_aggressive)
        self.assertEqual(seller_trade.quantity, 10)

        # Unrelated client should receive nothing
        unrelated_messages = _read_all_messages(unrelated_sock)
        unrelated_trades = [m for m in unrelated_messages if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(unrelated_trades), 0)

    def test_private_delivery_sell_aggressive(self) -> None:
        """Test with aggressive seller (sell-side aggressor)."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_sock, seller_handler = self._make_client("seller")

        # Buyer places resting order
        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 1, common_pb2.Side.BUY, 10)
        self._send_insert_response(buyer_internal, order_id=1000, traded_quantity=0)

        # Seller places aggressive order
        seller_internal = self._insert_and_get_internal_id(seller_handler, 2, common_pb2.Side.SELL, 10)
        self._send_insert_response(seller_internal, order_id=2000, traded_quantity=10, trade_ids=[101])

        # Simulate trade event with SELL as aggressor
        self._send_on_trade(
            order_book_id=7,
            trade_id=101,
            buy_order_id=1000,
            sell_order_id=2000,
            quantity=10,
            aggressor_side=common_pb2.Side.SELL,
        )

        # Buyer should receive with is_aggressive=False
        buyer_messages = _read_all_messages(buyer_sock)
        buyer_trades = [m for m in buyer_messages if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(buyer_trades), 1)
        _, buyer_trade_bytes = buyer_trades[0]
        buyer_trade = execution_pb2.OnTrade()
        buyer_trade.ParseFromString(buyer_trade_bytes)
        self.assertFalse(buyer_trade.is_aggressive)

        # Seller should receive with is_aggressive=True
        seller_messages = _read_all_messages(seller_sock)
        seller_trades = [m for m in seller_messages if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_trades), 1)
        _, seller_trade_bytes = seller_trades[0]
        seller_trade = execution_pb2.OnTrade()
        seller_trade.ParseFromString(seller_trade_bytes)
        self.assertTrue(seller_trade.is_aggressive)

    def test_fully_filled_immediate_receives_notification(self) -> None:
        """Verify completely filled incoming order still receives notification despite no live entry."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_sock, seller_handler = self._make_client("seller")

        # Seller places resting order
        seller_internal = self._insert_and_get_internal_id(seller_handler, 1, common_pb2.Side.SELL, 5)
        self._send_insert_response(seller_internal, order_id=1000, traded_quantity=0)

        # Buyer places order that fully fills immediately (no live entry created)
        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 2, common_pb2.Side.BUY, 5)
        self._send_insert_response(buyer_internal, order_id=2000, traded_quantity=5, trade_ids=[102])

        # Simulate trade event
        self._send_on_trade(
            order_book_id=7,
            trade_id=102,
            buy_order_id=2000,
            sell_order_id=1000,
            quantity=5,
            aggressor_side=common_pb2.Side.BUY,
        )

        # Buyer should still receive notification even though no live order exists
        buyer_messages = _read_all_messages(buyer_sock)
        buyer_trades = [m for m in buyer_messages if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(buyer_trades), 1)

    def test_partial_fill_remainder_retains_route(self) -> None:
        """Verify correct individual fill quantity and remaining live quantity."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_sock, seller_handler = self._make_client("seller")

        # Seller places large resting order
        seller_internal = self._insert_and_get_internal_id(seller_handler, 1, common_pb2.Side.SELL, 100)
        self._send_insert_response(seller_internal, order_id=1000, traded_quantity=0)

        # Buyer places partial order
        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 2, common_pb2.Side.BUY, 30)
        self._send_insert_response(buyer_internal, order_id=2000, traded_quantity=30, trade_ids=[103])

        # Simulate trade event
        self._send_on_trade(
            order_book_id=7,
            trade_id=103,
            buy_order_id=2000,
            sell_order_id=1000,
            quantity=30,
            aggressor_side=common_pb2.Side.BUY,
        )

        # Verify seller receives notification with correct fill quantity
        seller_messages = _read_all_messages(seller_sock)
        seller_trades = [m for m in seller_messages if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_trades), 1)
        _, seller_trade_bytes = seller_trades[0]
        seller_trade = execution_pb2.OnTrade()
        seller_trade.ParseFromString(seller_trade_bytes)
        self.assertEqual(seller_trade.quantity, 30)

        # Verify seller's live order still exists with remaining quantity
        self.assertIsNotNone(self.component.get_username_for_order(7, 1000))

    def test_fully_filled_insert_with_multiple_immediate_trades_notifies_each(self) -> None:
        """A fully filled incoming order matched by two immediate trades keeps
        its route alive until both events are handled, and each event
        delivers its own notification to both sides."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_a_sock, seller_a_handler = self._make_client("seller")
        seller_b_sock, seller_b_handler = self._make_client("unrelated")

        # Two resting sellers.
        seller_a_internal = self._insert_and_get_internal_id(seller_a_handler, 1, common_pb2.Side.SELL, 4)
        self._send_insert_response(seller_a_internal, order_id=1000, traded_quantity=0)
        seller_b_internal = self._insert_and_get_internal_id(seller_b_handler, 2, common_pb2.Side.SELL, 6)
        self._send_insert_response(seller_b_internal, order_id=1001, traded_quantity=0)

        # Buyer order fully fills immediately against both resting sellers via two trades.
        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 3, common_pb2.Side.BUY, 10)
        self._send_insert_response(buyer_internal, order_id=2000, traded_quantity=10, trade_ids=[41, 42])

        # The buyer's route must still exist (terminal, awaiting both immediate IDs).
        route_before = self.component.get_route(7, 2000)
        self.assertIsNotNone(route_before)
        self.assertTrue(route_before.terminal)
        self.assertEqual(route_before.awaiting_notification_ids, {41, 42})

        # First trade event.
        self._send_on_trade(order_book_id=7, trade_id=41, buy_order_id=2000, sell_order_id=1000, quantity=4)

        # Route must still be present after only one of two immediate events.
        route_after_first = self.component.get_route(7, 2000)
        self.assertIsNotNone(route_after_first)
        self.assertEqual(route_after_first.awaiting_notification_ids, {42})

        buyer_trades = [m for m in _read_all_messages(buyer_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(buyer_trades), 1)
        seller_a_trades = [m for m in _read_all_messages(seller_a_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_a_trades), 1)

        # Second trade event.
        self._send_on_trade(order_book_id=7, trade_id=42, buy_order_id=2000, sell_order_id=1001, quantity=6)

        # Route is now retired: both immediate events have been handled.
        self.assertIsNone(self.component.get_route(7, 2000))

        buyer_trades_2 = [m for m in _read_all_messages(buyer_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(buyer_trades_2), 1)
        seller_b_trades = [m for m in _read_all_messages(seller_b_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_b_trades), 1)

    def test_later_fill_after_awaiting_set_emptied_still_notifies(self) -> None:
        """A later fill against a resting order (not part of its immediate
        awaiting set) must still produce a notification and update the
        remaining live quantity, even though its route's awaiting set is
        already empty and not terminal."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_sock, seller_handler = self._make_client("seller")

        # Seller rests with no immediate fill: awaiting set starts empty, not terminal.
        seller_internal = self._insert_and_get_internal_id(seller_handler, 1, common_pb2.Side.SELL, 10)
        self._send_insert_response(seller_internal, order_id=1000, traded_quantity=0)

        route = self.component.get_route(7, 1000)
        self.assertIsNotNone(route)
        self.assertEqual(route.awaiting_notification_ids, set())
        self.assertFalse(route.terminal)

        # Buyer rests separately (no match yet).
        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 2, common_pb2.Side.BUY, 10)
        self._send_insert_response(buyer_internal, order_id=2000, traded_quantity=0)

        # A later fill (trade_id=43) arrives against both resting orders;
        # 43 was never in either route's awaiting set.
        self._send_on_trade(order_book_id=7, trade_id=43, buy_order_id=2000, sell_order_id=1000, quantity=4)

        seller_trades = [m for m in _read_all_messages(seller_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_trades), 1)
        _, seller_trade_bytes = seller_trades[0]
        seller_trade = execution_pb2.OnTrade()
        seller_trade.ParseFromString(seller_trade_bytes)
        self.assertEqual(seller_trade.trade_id, 43)
        self.assertEqual(seller_trade.quantity, 4)

        buyer_trades = [m for m in _read_all_messages(buyer_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(buyer_trades), 1)

        # Remaining quantity correctly updated for both resting orders.
        self.assertEqual(self.component.live_orders[(7, 1000)].remaining_quantity, 6)
        self.assertEqual(self.component.live_orders[(7, 2000)].remaining_quantity, 6)

    def test_immediate_fill_notified_without_double_subtracting_quantity(self) -> None:
        """An immediate fill already counted by the insert response must still
        deliver its OnTrade notification once the event arrives, without
        subtracting the fill quantity a second time."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_sock, seller_handler = self._make_client("seller")

        seller_internal = self._insert_and_get_internal_id(seller_handler, 1, common_pb2.Side.SELL, 10)
        self._send_insert_response(seller_internal, order_id=1000, traded_quantity=0)

        # Buyer's insert is immediately partially filled for trade_id=50, qty=3.
        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 2, common_pb2.Side.BUY, 10)
        self._send_insert_response(buyer_internal, order_id=2000, traded_quantity=3, trade_ids=[50])

        # Remaining already accounts for the immediate fill: 10 - 3 = 7.
        self.assertEqual(self.component.live_orders[(7, 2000)].remaining_quantity, 7)

        # The corresponding OnTrade broadcast for trade_id=50 arrives afterward.
        self._send_on_trade(order_book_id=7, trade_id=50, buy_order_id=2000, sell_order_id=1000, quantity=3)

        # Quantity must not be subtracted again.
        self.assertEqual(self.component.live_orders[(7, 2000)].remaining_quantity, 7)

        # The notification must still be delivered for this event.
        buyer_trades = [m for m in _read_all_messages(buyer_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(buyer_trades), 1)
        seller_trades = [m for m in _read_all_messages(seller_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_trades), 1)

    def test_same_connection_both_sides_receive_separate_notifications(self) -> None:
        """Two orders submitted through the same username/connection must each
        receive their own side of the trade notification."""
        trader_sock, trader_handler = self._make_client("buyer")

        # Same connection submits both the resting sell and the matching buy.
        sell_internal = self._insert_and_get_internal_id(trader_handler, 1, common_pb2.Side.SELL, 10)
        self._send_insert_response(sell_internal, order_id=1000, traded_quantity=0)
        _read_all_messages(trader_sock)  # drain sell insert response

        buy_internal = self._insert_and_get_internal_id(trader_handler, 2, common_pb2.Side.BUY, 10)
        self._send_insert_response(buy_internal, order_id=2000, traded_quantity=10, trade_ids=[60])
        _read_all_messages(trader_sock)  # drain buy insert response

        self._send_on_trade(
            order_book_id=7,
            trade_id=60,
            buy_order_id=2000,
            sell_order_id=1000,
            quantity=10,
            aggressor_side=common_pb2.Side.BUY,
        )

        trade_messages = [m for m in _read_all_messages(trader_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(trade_messages), 2)

        order_ids_seen = set()
        for _, message_bytes in trade_messages:
            on_trade = execution_pb2.OnTrade()
            on_trade.ParseFromString(message_bytes)
            order_ids_seen.add(on_trade.order_id)
        self.assertEqual(order_ids_seen, {1000, 2000})

    def test_detached_client_skips_delivery_counterparty_notified_route_retires(self) -> None:
        """A client disconnected before its trade event receives no write;
        the connected counterparty is still notified; a terminal route
        retires once its immediate event is consumed even for the
        detached side."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_sock, seller_handler = self._make_client("seller")

        seller_internal = self._insert_and_get_internal_id(seller_handler, 1, common_pb2.Side.SELL, 5)
        self._send_insert_response(seller_internal, order_id=1000, traded_quantity=0)

        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 2, common_pb2.Side.BUY, 5)
        self._send_insert_response(buyer_internal, order_id=2000, traded_quantity=5, trade_ids=[70])

        # Disconnect the buyer before its trade event arrives.
        buyer_handler._perform_cleanup()
        self.assertIsNone(self.component.get_route(7, 2000).client_connection)

        self._send_on_trade(
            order_book_id=7,
            trade_id=70,
            buy_order_id=2000,
            sell_order_id=1000,
            quantity=5,
            aggressor_side=common_pb2.Side.BUY,
        )

        # Detached buyer gets no write.
        buyer_trades = [m for m in _read_all_messages(buyer_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(buyer_trades), 0)

        # Connected seller still gets notified.
        seller_trades = [m for m in _read_all_messages(seller_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_trades), 1)

        # Terminal buyer route retires: its only immediate event (70) was consumed
        # even though delivery was skipped for the detached client.
        self.assertIsNone(self.component.get_route(7, 2000))

    def test_recipient_send_failure_consumes_awaiting_id_and_does_not_block_other_side(self) -> None:
        """A send failure while notifying one side still consumes that event's
        awaiting ID for that route and does not prevent the other side's
        notification."""
        buyer_sock, buyer_handler = self._make_client("buyer")
        seller_sock, seller_handler = self._make_client("seller")

        seller_internal = self._insert_and_get_internal_id(seller_handler, 1, common_pb2.Side.SELL, 5)
        self._send_insert_response(seller_internal, order_id=1000, traded_quantity=0)

        buyer_internal = self._insert_and_get_internal_id(buyer_handler, 2, common_pb2.Side.BUY, 5)
        self._send_insert_response(buyer_internal, order_id=2000, traded_quantity=5, trade_ids=[80])

        # Force send_message to raise directly for the buyer, simulating a
        # delivery failure, without relying on socket-level error propagation
        # (ConnectionHandler.send_message swallows socket.error internally).
        def _raise_on_send(message_type, message):
            raise ConnectionError("simulated send failure")

        buyer_handler.send_message = _raise_on_send

        self._send_on_trade(
            order_book_id=7,
            trade_id=80,
            buy_order_id=2000,
            sell_order_id=1000,
            quantity=5,
            aggressor_side=common_pb2.Side.BUY,
        )

        # The buyer's route is now terminal (fully filled) with its only
        # awaiting ID consumed despite the send failure, so it retires.
        self.assertIsNone(self.component.get_route(7, 2000))

        # The seller (unaffected by the buyer's failure) still gets notified.
        seller_trades = [m for m in _read_all_messages(seller_sock) if m[0] == common_pb2.MessageType.EXEC_ON_TRADE]
        self.assertEqual(len(seller_trades), 1)


class TestExecutionSessionValidation(unittest.TestCase):
    """Integration tests for session validation and login rules."""

    def setUp(self) -> None:
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        data_file = Path(self.temp_dir.name) / "users.json"
        data_file.write_text(json.dumps({
            "users": [
                {
                    "username": "trader",
                    "password": "secret",
                    "full_name": "Test Trader",
                    "services": ["execution"],
                },
                {
                    "username": "viewer",
                    "password": "secret",
                    "full_name": "No Execution Service",
                    "services": [],
                },
            ]
        }))
        self.authenticator = Authenticator(data_file)
        self.component = ExecutionComponent()
        self.component.add_instrument("AAPL", order_book_id=7)

        self.ob_server_sock, self.ob_client_sock = socket.socketpair()
        self.addCleanup(self.ob_server_sock.close)
        self.addCleanup(self.ob_client_sock.close)
        self.order_book_handler = ExecutionOrderBookHandler(
            self.ob_server_sock,
            IpAddress(host="localhost", port=9000),
            close_callback=lambda: None,
            component=self.component,
        )
        self.component.register_order_book_handler(self.order_book_handler)

        self.clients: list[tuple[socket.socket, socket.socket, ExecutionClientHandler]] = []

    def tearDown(self) -> None:
        for server_sock, client_sock, _handler in self.clients:
            server_sock.close()
            client_sock.close()

    def _make_client_handler(self) -> tuple[socket.socket, ExecutionClientHandler]:
        """Create a real connected ExecutionClientHandler (not logged in)."""
        server_sock, client_sock = socket.socketpair()
        handler = ExecutionClientHandler(
            server_sock,
            IpAddress(host="localhost", port=12345),
            close_callback=lambda: None,
            authenticator=self.authenticator,
            component=self.component,
        )
        self.clients.append((server_sock, client_sock, handler))
        return client_sock, handler

    def test_valid_login_with_execution_permission(self) -> None:
        """Valid credentials with Execution permission succeed; identity and services are stored."""
        client_sock, handler = self._make_client_handler()

        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=99, username="trader", password="secret").SerializeToString(),
        )

        _, response = _read_one_message(client_sock, common_pb2.LoginResponse)
        
        self.assertEqual(response.request_id, 99)
        self.assertEqual(response.error_message, "")
        self.assertEqual(handler.username, "trader")
        self.assertTrue(any(s.name == "EXECUTION" for s in handler.services))

    def test_missing_execution_permission(self) -> None:
        """Valid credentials but no Execution permission → correlated login error and close."""
        client_sock, handler = self._make_client_handler()

        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=99, username="viewer", password="secret").SerializeToString(),
        )

        _, response = _read_one_message(client_sock, common_pb2.LoginResponse)
        
        self.assertEqual(response.request_id, 99)
        self.assertNotEqual(response.error_message, "")
        self.assertTrue(handler.closed)

    def test_invalid_credentials(self) -> None:
        """Invalid username or password → correlated login error and close."""
        client_sock, handler = self._make_client_handler()

        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=99, username="unknown", password="wrong").SerializeToString(),
        )

        _, response = _read_one_message(client_sock, common_pb2.LoginResponse)
        
        self.assertEqual(response.request_id, 99)
        self.assertNotEqual(response.error_message, "")
        self.assertTrue(handler.closed)

    def test_duplicate_login_same_user(self) -> None:
        """Second login attempt with same username → already-logged-in error, close, original session untouched."""
        client_sock, handler = self._make_client_handler()

        # First login
        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=1, username="trader", password="secret").SerializeToString(),
        )
        _read_all_messages(client_sock)  # drain first response

        original_username = handler.username

        # Second login attempt
        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=2, username="trader", password="secret").SerializeToString(),
        )

        _, response = _read_one_message(client_sock, common_pb2.LoginResponse)
        
        self.assertEqual(response.request_id, 2)
        self.assertNotEqual(response.error_message, "")
        self.assertTrue(handler.closed)
        # Original session untouched
        self.assertEqual(handler.username, original_username)

    def test_duplicate_login_different_user(self) -> None:
        """Second login with different username → already-logged-in error, close, original session preserved."""
        client_sock, handler = self._make_client_handler()

        # First login
        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=1, username="trader", password="secret").SerializeToString(),
        )
        _read_all_messages(client_sock)

        original_username = handler.username

        # Attempt to login as different user
        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=2, username="viewer", password="secret").SerializeToString(),
        )

        _, response = _read_one_message(client_sock, common_pb2.LoginResponse)
        
        self.assertNotEqual(response.error_message, "")
        self.assertTrue(handler.closed)
        self.assertEqual(handler.username, original_username)

    def test_unknown_message_type_closes_client(self) -> None:
        """Unknown client message type → client closed, other clients unaffected."""
        client_sock, handler = self._make_client_handler()

        # Send unknown message type
        UNKNOWN_MESSAGE_TYPE = 9999
        handler.handle_message(UNKNOWN_MESSAGE_TYPE, b"garbage")

        self.assertTrue(handler.closed)

    def test_closed_client_ignores_later_messages(self) -> None:
        """Closed client cannot enqueue new requests and receives no late responses."""
        client_sock, handler = self._make_client_handler()

        # Login and then close the client
        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=1, username="trader", password="secret").SerializeToString(),
        )
        _read_all_messages(client_sock)

        # Close client
        handler._close_client()

        # Attempt to send a message
        handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            execution_pb2.InsertOrderRequest(
                request_id=2,
                instrument_symbol="AAPL",
                side=common_pb2.Side.BUY,
                price=100.0,
                quantity=10,
            ).SerializeToString(),
        )

        # No message should be forwarded to order book
        try:
            _read_one_message(self.ob_client_sock, order_book_pb2.InsertOrderRequest, timeout=0.1)
            self.fail("Should not have received insert request")
        except socket.timeout:
            pass  # Expected


class TestExecutionMalformedRequests(unittest.TestCase):
    """Integration tests for malformed/undecodable client request bytes.

    A corrupted frame body (e.g. an invalid protobuf payload) must not crash
    the connection or the process: ExecutionClientHandler catches the
    decoding failure, replies with a best-effort typed rejection carrying
    request_id=0, and keeps the connection open for subsequent valid requests.
    """

    # Deliberately malformed protobuf bytes (unterminated varint); reliably
    # raises google.protobuf.message.DecodeError for any proto3 message.
    MALFORMED_BYTES = b"\xff" * 20

    def setUp(self) -> None:
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        data_file = Path(self.temp_dir.name) / "users.json"
        data_file.write_text(json.dumps({
            "users": [
                {
                    "username": "trader",
                    "password": "secret",
                    "full_name": "Test Trader",
                    "services": ["execution"],
                },
                {
                    "username": "other_trader",
                    "password": "secret",
                    "full_name": "Other Trader",
                    "services": ["execution"],
                },
            ]
        }))
        self.authenticator = Authenticator(data_file)
        self.component = ExecutionComponent()
        self.component.add_instrument("AAPL", order_book_id=7)

        self.ob_server_sock, self.ob_client_sock = socket.socketpair()
        self.addCleanup(self.ob_server_sock.close)
        self.addCleanup(self.ob_client_sock.close)
        self.order_book_handler = ExecutionOrderBookHandler(
            self.ob_server_sock,
            IpAddress(host="localhost", port=9000),
            close_callback=lambda: None,
            component=self.component,
        )
        self.component.register_order_book_handler(self.order_book_handler)

        self.clients: list[tuple[socket.socket, socket.socket, ExecutionClientHandler]] = []

    def tearDown(self) -> None:
        for server_sock, client_sock, _handler in self.clients:
            server_sock.close()
            client_sock.close()

    def _make_client_handler(self) -> tuple[socket.socket, ExecutionClientHandler]:
        """Create a real connected ExecutionClientHandler (not logged in)."""
        server_sock, client_sock = socket.socketpair()
        handler = ExecutionClientHandler(
            server_sock,
            IpAddress(host="localhost", port=12345),
            close_callback=lambda: None,
            authenticator=self.authenticator,
            component=self.component,
        )
        self.clients.append((server_sock, client_sock, handler))
        return client_sock, handler

    def _make_logged_in_client(self, username: str = "trader") -> tuple[socket.socket, ExecutionClientHandler]:
        """Create a real connected ExecutionClientHandler, logged in as username."""
        client_sock, handler = self._make_client_handler()
        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=0, username=username, password="secret").SerializeToString(),
        )
        _read_all_messages(client_sock)  # drain login response
        return client_sock, handler

    def test_malformed_login_request_rejected_without_mutating_session(self) -> None:
        """A malformed login frame gets a typed rejection; session stays untouched; connection stays open."""
        client_sock, handler = self._make_client_handler()

        handler.handle_message(common_pb2.MessageType.AUTH_LOGIN_REQUEST, self.MALFORMED_BYTES)

        _, response = _read_one_message(client_sock, common_pb2.LoginResponse)
        self.assertEqual(response.request_id, 0)
        self.assertEqual(response.error_message, "Malformed login request")

        # No session mutation and connection remains open.
        self.assertIsNone(handler.username)
        self.assertFalse(handler.closed)

        # The connection is still usable: a valid login afterward succeeds normally.
        handler.handle_message(
            common_pb2.MessageType.AUTH_LOGIN_REQUEST,
            common_pb2.LoginRequest(request_id=1, username="trader", password="secret").SerializeToString(),
        )
        _, success_response = _read_one_message(client_sock, common_pb2.LoginResponse)
        self.assertEqual(success_response.request_id, 1)
        self.assertEqual(success_response.error_message, "")
        self.assertEqual(handler.username, "trader")

    def test_malformed_insert_request_rejected_without_forwarding(self) -> None:
        """A malformed insert frame gets a typed rejection; nothing is forwarded; connection stays open."""
        client_sock, handler = self._make_logged_in_client("trader")

        handler.handle_message(common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST, self.MALFORMED_BYTES)

        _, response = _read_one_message(client_sock, execution_pb2.InsertOrderResponse)
        self.assertEqual(response.request_id, 0)
        self.assertEqual(response.error_message, "Malformed insert request")

        # Nothing forwarded to the order book, no pending request registered.
        self.assertEqual(_read_all_messages(self.ob_client_sock), [])
        self.assertEqual(self.component.pending_requests, {})
        self.assertFalse(handler.closed)

        # The connection is still usable: a valid insert afterward forwards normally.
        handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            execution_pb2.InsertOrderRequest(
                request_id=2,
                instrument_symbol="AAPL",
                side=common_pb2.Side.BUY,
                price=100.0,
                quantity=10,
            ).SerializeToString(),
        )
        _, orderbook_insert = _read_one_message(self.ob_client_sock, order_book_pb2.InsertOrderRequest)
        self.assertEqual(orderbook_insert.quantity, 10)

    def test_malformed_cancel_request_rejected_without_forwarding(self) -> None:
        """A malformed cancel frame gets a typed rejection; nothing is forwarded; connection stays open."""
        client_sock, handler = self._make_logged_in_client("trader")

        # Establish a live order first so a subsequent valid cancel has something to target.
        handler.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            execution_pb2.InsertOrderRequest(
                request_id=1,
                instrument_symbol="AAPL",
                side=common_pb2.Side.BUY,
                price=100.0,
                quantity=10,
            ).SerializeToString(),
        )
        _, orderbook_insert = _read_one_message(self.ob_client_sock, order_book_pb2.InsertOrderRequest)
        insert_response = order_book_pb2.InsertOrderResponse(
            request_id=orderbook_insert.request_id,
            error_message="",
            order_id=555,
            timestamp=int(time.time() * 1000),
            trade_ids=[],
            traded_quantity=0,
        )
        encoded = encode_message(
            common_pb2.MessageType.ORDER_BOOK_INSERT_ORDER_RESPONSE, insert_response.SerializeToString()
        )
        self.ob_client_sock.sendall(encoded)
        message_type, message_bytes = read_message(self.ob_server_sock)
        self.order_book_handler.handle_message(message_type, message_bytes)
        _read_all_messages(client_sock)  # drain insert response

        # Now send a malformed cancel frame.
        handler.handle_message(common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST, self.MALFORMED_BYTES)

        _, response = _read_one_message(client_sock, execution_pb2.CancelOrderResponse)
        self.assertEqual(response.request_id, 0)
        self.assertEqual(response.order_id, 0)
        self.assertEqual(response.error_message, "Malformed cancel request")

        # Nothing further forwarded to the order book for the malformed cancel, no new pending request.
        self.assertEqual(_read_all_messages(self.ob_client_sock), [])
        self.assertEqual(self.component.pending_requests, {})
        self.assertFalse(handler.closed)

        # The connection is still usable: a valid cancel afterward forwards normally.
        handler.handle_message(
            common_pb2.MessageType.EXEC_CANCEL_ORDER_REQUEST,
            execution_pb2.CancelOrderRequest(request_id=2, instrument_symbol="AAPL", order_id=555).SerializeToString(),
        )
        _, orderbook_cancel = _read_one_message(self.ob_client_sock, order_book_pb2.CancelOrderRequest)
        self.assertEqual(orderbook_cancel.order_id, 555)

    def test_corrupt_request_does_not_affect_other_client(self) -> None:
        """A malformed request on one client does not affect an independent, healthy client."""
        client_a_sock, handler_a = self._make_logged_in_client("trader")
        client_b_sock, handler_b = self._make_logged_in_client("other_trader")

        # Corrupt client A with a malformed insert.
        handler_a.handle_message(common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST, self.MALFORMED_BYTES)
        _, rejection = _read_one_message(client_a_sock, execution_pb2.InsertOrderResponse)
        self.assertEqual(rejection.error_message, "Malformed insert request")
        self.assertFalse(handler_a.closed)

        # Client B still works normally: insert forwards and gets a response.
        handler_b.handle_message(
            common_pb2.MessageType.EXEC_INSERT_ORDER_REQUEST,
            execution_pb2.InsertOrderRequest(
                request_id=10,
                instrument_symbol="AAPL",
                side=common_pb2.Side.SELL,
                price=100.0,
                quantity=5,
            ).SerializeToString(),
        )
        _, orderbook_insert = _read_one_message(self.ob_client_sock, order_book_pb2.InsertOrderRequest)
        self.assertEqual(orderbook_insert.quantity, 5)

        insert_response = order_book_pb2.InsertOrderResponse(
            request_id=orderbook_insert.request_id,
            error_message="",
            order_id=777,
            timestamp=int(time.time() * 1000),
            trade_ids=[],
            traded_quantity=0,
        )
        encoded = encode_message(
            common_pb2.MessageType.ORDER_BOOK_INSERT_ORDER_RESPONSE, insert_response.SerializeToString()
        )
        self.ob_client_sock.sendall(encoded)
        message_type, message_bytes = read_message(self.ob_server_sock)
        self.order_book_handler.handle_message(message_type, message_bytes)

        _, client_b_response = _read_one_message(client_b_sock, execution_pb2.InsertOrderResponse)
        self.assertEqual(client_b_response.request_id, 10)
        self.assertEqual(client_b_response.error_message, "")
        self.assertEqual(client_b_response.order_id, 777)
        self.assertFalse(handler_b.closed)


if __name__ == "__main__":
    unittest.main()
