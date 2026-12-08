"""
TCP connection plumbing for OrderBookShard.

Mirrors `sample_app/connection_handler.py`'s factory pattern, but instead of
echoing messages back it decodes the known request types and forwards them
to the owning OrderBookShard for business logic, then uses the inherited
`send_message` helper to reply/broadcast.
"""

from __future__ import annotations

import logging
import socket
from typing import TYPE_CHECKING, Callable

from connection.connection_handler import ConnectionHandler, ConnectionHandlerFactory
from connection.ip_address import IpAddress

if TYPE_CHECKING:
    from application.orderbooks.orderbookshard import OrderBookShard

logger = logging.getLogger(__name__)


class OrderBookConnectionHandler(ConnectionHandler):
    def __init__(self, socket_fd: socket.socket, ip_address: IpAddress,
                 close_callback: Callable[[], None], shard: "OrderBookShard") -> None:
        super().__init__(socket_fd, ip_address, close_callback)
        self._shard = shard

    def handle_message(self, message_type: int, message: bytes) -> None:
        self._shard.handle_request(self, message_type, message)

    def on_disconnect(self) -> None:
        logger.info(f"Client {self.ip_address} disconnected")
        self._shard.unregister_connection(self)


class OrderBookConnectionHandlerFactory(ConnectionHandlerFactory[OrderBookConnectionHandler]):
    def __init__(self, shard: "OrderBookShard") -> None:
        self._shard = shard

    def on_new_connection(self, socket_fd: socket.socket, ip_address: IpAddress,
                          close_callback: Callable[[], None]) -> OrderBookConnectionHandler:
        handler = OrderBookConnectionHandler(socket_fd, ip_address, close_callback, self._shard)
        self._shard.register_connection(handler)
        return handler

    def on_connection_closed(self, connection_handler: OrderBookConnectionHandler) -> None:
        self._shard.unregister_connection(connection_handler)
