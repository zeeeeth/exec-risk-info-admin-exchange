"""
A module representing an OrderBookShard which tracks and manages assigned orderbooks.

An OrderBookShard is one deployable instance of the order-book component
(README: "the order book ... must be a dedicated separate component ...
Orderbook cannot be combined with other components"). A deployment may run
several OrderBookShard processes, each owning a disjoint subset of
instruments/order_book_ids; which ids a given shard owns is decided
entirely outside this class (by the admin component / routing layer) -
OrderBookShard itself is agnostic and simply creates/serves whatever
order_book_ids it is told about via ADMIN_CREATE_INSTRUMENT_REQUEST.

This component is purely internal: it has authRequired=false and performs
no authentication of its own. Every message it receives is assumed to come
from another trusted internal component (e.g. admin, execution) and to be
well-formed.
"""

from __future__ import annotations

import logging
import time

from application.application import BaseApplication
from application.orderbooks.connection_handler import (
    OrderBookConnectionHandler,
    OrderBookConnectionHandlerFactory,
)
from application.orderbooks.orderbook import (
    InsertResult,
    InvalidOrderError,
    InvalidTickSizeError,
    OrderBook,
    UnknownOrderError,
)
from connection.ip_address import IpAddress
from connection.tcp_connection_manager import TcpConnectionManager
from proto import admin_pb2, common_pb2, order_book_pb2

logger = logging.getLogger(__name__)


def _now_ns() -> int:
    return time.time_ns()


class OrderBookShard(BaseApplication):
    """
    Class representing a shard containing zero or more order books. Handles
    incoming requests and forwards the respective requests to the
    individual order books and handles the responses from the orderbooks.
    """

    def __init__(self, config_schema, app_name: str | None = None) -> None:
        super().__init__(config_schema, app_name)
        self._order_books: dict[int, OrderBook] = {}
        self._connections: set[OrderBookConnectionHandler] = set()
        self._instruments: dict[int, order_book_pb2.OnInstrument] = {}

    def _start(self) -> None:
        logger.info("Starting the order book shard...")
        connection_handler_factory = OrderBookConnectionHandlerFactory(self)
        tcp_connection_manager = TcpConnectionManager()

        server_ip_address = IpAddress(
            host=self._config["listenOn"]["host"],
            port=self._config["listenOn"]["port"])
        logger.info(f"Starting server on {server_ip_address}")
        with tcp_connection_manager.listen(server_ip_address, connection_handler_factory):
            logger.info("Server started.")
            logger.info("Running event loop until interrupted.")
            while True:
                tcp_connection_manager.wait_for_events()

    # -- connection bookkeeping --------------------------------------------

    def register_connection(self, connection: OrderBookConnectionHandler) -> None:
        self._connections.add(connection)
        # State broadcast on connect: one OnInstrument per existing order book,
        # then one OnOrderInserted per currently resting order in that book.
        for order_book_id, instrument in self._instruments.items():
            connection.send_message(common_pb2.ORDER_BOOK_ON_INSTRUMENT_CREATED, instrument)
            order_book = self._order_books[order_book_id]
            for order, username in order_book.resting_orders():
                connection.send_message(common_pb2.ORDER_BOOK_ON_ORDER_INSERTED, order_book_pb2.OnOrderInserted(
                    order_id=order.order_id,
                    order_book_id=order_book_id,
                    timestamp=order.timestamp,
                    side=common_pb2.BUY if order.level.buy else common_pb2.SELL,
                    price=order_book.ticks_to_price(order.level.price_ticks),
                    quantity=order.orig_qty,
                    username=username,
                    traded_quantity=order.traded_qty,
                ))

    def unregister_connection(self, connection: OrderBookConnectionHandler) -> None:
        self._connections.discard(connection)

    # -- request dispatch ---------------------------------------------------

    def handle_request(self, connection: OrderBookConnectionHandler, message_type: int, message: bytes) -> None:
        logger.info(f"Received message of type {message_type} from {connection.ip_address}")
        try:
            if message_type == common_pb2.ADMIN_CREATE_INSTRUMENT_REQUEST:
                self._handle_create_instrument(connection, message)
            elif message_type == common_pb2.ORDER_BOOK_INSERT_ORDER_REQUEST:
                self._handle_insert_order(connection, message)
            elif message_type == common_pb2.ORDER_BOOK_CANCEL_ORDER_REQUEST:
                self._handle_cancel_order(connection, message)
            else:
                logger.warning(f"Unsupported message type {message_type} from {connection.ip_address}, ignoring")
        except Exception:
            # This component is authRequired=false on an open TCP port, so
            # malformed/garbage bytes (e.g. an invalid protobuf payload, or
            # any other unexpected failure in a handler) are reachable from
            # the network. TcpConnectionManager re-raises exceptions out of
            # handle_message, which would otherwise crash the entire
            # process for every other connection too. Log and drop the
            # offending message instead; a malformed request cannot be
            # replied to meaningfully anyway since it may not even contain
            # a usable request_id.
            logger.exception(
                f"Failed to handle message of type {message_type} from {connection.ip_address}; dropping it"
            )

    # -- ADMIN_CREATE_INSTRUMENT_REQUEST -----------------------------------

    def _handle_create_instrument(self, connection: OrderBookConnectionHandler, message: bytes) -> None:
        request = OrderBookConnectionHandler._deserialize_message(admin_pb2.CreateInstrumentRequest, message)
        order_book_id = request.order_book_id
        # order_book_id is always echoed back, even on error, so the caller
        # (the admin component) can match this response to the request it
        # sent regardless of the outcome.
        response = admin_pb2.CreateInstrumentResponse(request_id=request.request_id, order_book_id=order_book_id)

        if order_book_id in self._order_books:
            response.error_message = f"Order book {order_book_id} already exists"
            connection.send_message(common_pb2.ADMIN_CREATE_INSTRUMENT_RESPONSE, response)
            return

        timestamp = _now_ns()
        try:
            order_book = OrderBook(
                order_book_id=order_book_id,
                symbol=request.instrument.symbol,
                tick_size=request.tick_size,
            )
        except InvalidTickSizeError as e:
            response.error_message = str(e)
            connection.send_message(common_pb2.ADMIN_CREATE_INSTRUMENT_RESPONSE, response)
            return
        self._order_books[order_book_id] = order_book
        self._instruments[order_book_id] = order_book_pb2.OnInstrument(
            instrument=request.instrument,
            created_timestamp=timestamp,
            tick_size=request.tick_size,
            order_book_id=order_book_id,
        )

        response.created_timestamp = timestamp
        connection.send_message(common_pb2.ADMIN_CREATE_INSTRUMENT_RESPONSE, response)

        self._broadcast(common_pb2.ORDER_BOOK_ON_INSTRUMENT_CREATED, self._instruments[order_book_id])

    # -- ORDER_BOOK_INSERT_ORDER_REQUEST -----------------------------------

    def _handle_insert_order(self, connection: OrderBookConnectionHandler, message: bytes) -> None:
        request = OrderBookConnectionHandler._deserialize_message(order_book_pb2.InsertOrderRequest, message)
        response = order_book_pb2.InsertOrderResponse(request_id=request.request_id)

        order_book = self._order_books.get(request.order_book_id)
        if order_book is None:
            response.error_message = f"Unknown order_book_id {request.order_book_id}"
            connection.send_message(common_pb2.ORDER_BOOK_INSERT_ORDER_RESPONSE, response)
            return

        # proto3 enums are "open": any int32 round-trips on the wire even if
        # it is not one of the declared Side values, so this must be
        # checked explicitly rather than inferring SELL for anything that
        # isn't BUY.
        if request.side not in (common_pb2.BUY, common_pb2.SELL):
            response.error_message = f"Invalid side {request.side}"
            connection.send_message(common_pb2.ORDER_BOOK_INSERT_ORDER_RESPONSE, response)
            return
        buy = request.side == common_pb2.BUY
        timestamp = _now_ns()
        try:
            result = order_book.insert_order(
                buy=buy,
                price=request.price,
                qty=request.quantity,
                username=request.username,
                timestamp=timestamp,
            )
        except InvalidOrderError as e:
            response.error_message = str(e)
            connection.send_message(common_pb2.ORDER_BOOK_INSERT_ORDER_RESPONSE, response)
            return

        response.order_id = result.order_id
        response.timestamp = result.timestamp
        response.trade_ids.extend(result.trade_ids)
        response.traded_quantity = result.traded_quantity
        connection.send_message(common_pb2.ORDER_BOOK_INSERT_ORDER_RESPONSE, response)

        inserted_event = order_book_pb2.OnOrderInserted(
            order_id=result.order_id,
            order_book_id=order_book.order_book_id,
            timestamp=result.timestamp,
            side=request.side,
            price=request.price,
            quantity=request.quantity,
            username=request.username,
            traded_quantity=result.traded_quantity,
            trade_ids=result.trade_ids,
        )
        self._broadcast(common_pb2.ORDER_BOOK_ON_ORDER_INSERTED, inserted_event)

        self._broadcast_trades(order_book, result, aggressor_buy=buy, aggressor_order_id=result.order_id)

    def _broadcast_trades(self, order_book: OrderBook, result: InsertResult, aggressor_buy: bool, aggressor_order_id: int) -> None:
        for fill in result.fills:
            buy_order_id = aggressor_order_id if aggressor_buy else fill.resting_order_id
            sell_order_id = fill.resting_order_id if aggressor_buy else aggressor_order_id
            trade_event = order_book_pb2.OnTrade(
                trade_id=fill.trade_id,
                order_book_id=order_book.order_book_id,
                timestamp=result.timestamp,
                buy_order_id=buy_order_id,
                sell_order_id=sell_order_id,
                price=order_book.ticks_to_price(fill.price_ticks),
                quantity=fill.quantity,
                aggressor_side=common_pb2.BUY if aggressor_buy else common_pb2.SELL,
            )
            self._broadcast(common_pb2.ORDER_BOOK_ON_TRADE, trade_event)

    # -- ORDER_BOOK_CANCEL_ORDER_REQUEST -----------------------------------

    def _handle_cancel_order(self, connection: OrderBookConnectionHandler, message: bytes) -> None:
        request = OrderBookConnectionHandler._deserialize_message(order_book_pb2.CancelOrderRequest, message)
        response = order_book_pb2.CancelOrderResponse(request_id=request.request_id)

        order_book = self._order_books.get(request.order_book_id)
        if order_book is None:
            response.error_message = f"Unknown order_book_id {request.order_book_id}"
            connection.send_message(common_pb2.ORDER_BOOK_CANCEL_ORDER_RESPONSE, response)
            return

        timestamp = _now_ns()
        try:
            result = order_book.cancel_order(request.order_id, timestamp)
        except UnknownOrderError as e:
            response.error_message = str(e)
            connection.send_message(common_pb2.ORDER_BOOK_CANCEL_ORDER_RESPONSE, response)
            return

        response.cancellation_timestamp = result.timestamp
        response.remaining_quantity = result.remaining_quantity
        connection.send_message(common_pb2.ORDER_BOOK_CANCEL_ORDER_RESPONSE, response)

        cancelled_event = order_book_pb2.OnOrderCancelled(
            order_id=result.order_id,
            cancellation_timestamp=result.timestamp,
            order_book_id=order_book.order_book_id,
            side=common_pb2.BUY if result.buy else common_pb2.SELL,
            price=result.price,
            quantity=result.remaining_quantity,
        )
        self._broadcast(common_pb2.ORDER_BOOK_ON_ORDER_CANCELLED, cancelled_event)

    # -- broadcast helper ----------------------------------------------------

    def _broadcast(self, message_type: int, message) -> None:
        for connection in list(self._connections):
            connection.send_message(message_type, message)
