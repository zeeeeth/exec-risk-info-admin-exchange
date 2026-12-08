"""Main entry point for the Execution component."""

import logging
from pathlib import Path
from typing import Callable
import socket

from application.application import BaseApplication
from authentication.authenticator import Authenticator, Role
from connection.ip_address import IpAddress
from connection.tcp_connection_manager import TcpConnectionManager
from connection.connection_handler import ConnectionHandlerFactory

from execution.component import ExecutionComponent
from execution.client_handler import ExecutionClientHandler
from execution.order_book_handler import ExecutionOrderBookHandler

logger = logging.getLogger(__name__)


class ExecutionClientHandlerFactory(ConnectionHandlerFactory[ExecutionClientHandler]):
    """Factory for creating client handlers."""

    def __init__(self, authenticator: Authenticator, component: ExecutionComponent) -> None:
        self.authenticator = authenticator
        self.component = component

    def on_new_connection(
        self,
        socket_fd: socket.socket,
        ip_address: IpAddress,
        close_callback: Callable[[], None],
    ) -> ExecutionClientHandler:
        return ExecutionClientHandler(socket_fd, ip_address, close_callback, self.authenticator, self.component)

    def on_connection_closed(self, connection_handler: ExecutionClientHandler) -> None:
        pass


class ExecutionOrderBookHandlerFactory(ConnectionHandlerFactory[ExecutionOrderBookHandler]):
    """Factory for creating the order book connection handler."""

    def __init__(self, component: ExecutionComponent) -> None:
        self.component = component

    def on_new_connection(
        self,
        socket_fd: socket.socket,
        ip_address: IpAddress,
        close_callback: Callable[[], None],
    ) -> ExecutionOrderBookHandler:
        handler = ExecutionOrderBookHandler(socket_fd, ip_address, close_callback, self.component)
        self.component.register_order_book_handler(handler)
        return handler

    def on_connection_closed(self, connection_handler: ExecutionOrderBookHandler) -> None:
        pass


class ExecutionApplication(BaseApplication):
    """Execution component application."""

    def _start(self) -> None:
        logger.info("Starting Execution component...")

        # Initialize authenticator
        data_file_path = self._config.get("dataFilePath")
        authenticator = Authenticator(data_file_path)
        logger.info(f"Authenticator initialized from {data_file_path}")

        # Initialize execution component
        component = ExecutionComponent()

        # Create TCP connection manager
        tcp_connection_manager = TcpConnectionManager()

        # Establish outbound connection to the order book
        connect_to_config = self._config.get("connectTo", {})
        if "order_book" not in connect_to_config:
            raise RuntimeError("Missing configuration for order_book")

        order_book_config = connect_to_config["order_book"]
        order_book_address = IpAddress(host=order_book_config["host"], port=order_book_config["port"])

        logger.info(f"Connecting to order book at {order_book_address}...")
        try:
            handler_factory = ExecutionOrderBookHandlerFactory(component)
            tcp_connection_manager.connect(order_book_address, handler_factory)
            logger.info("Successfully connected to order book")
        except Exception as e:
            logger.error(f"Failed to connect to order book at {order_book_address}: {e}")
            raise

        # Set up client listener
        listen_config = self._config.get("listenOn", {})
        client_address = IpAddress(host=listen_config["host"], port=listen_config["port"])
        client_handler_factory = ExecutionClientHandlerFactory(authenticator, component)

        logger.info(f"Starting client listener on {client_address}...")
        with tcp_connection_manager.listen(client_address, client_handler_factory):
            logger.info("Client listener started")
            logger.info("Running event loop until interrupted...")
            while True:
                tcp_connection_manager.wait_for_events(timeout_in_seconds=0.1)


def main() -> None:
    """Entry point for the execution-app console script."""
    config_schema_path = Path(__file__).parent.parent / "application" / "config_schema.json"
    app = ExecutionApplication(config_schema=config_schema_path, app_name="execution")
    app.run()


if __name__ == "__main__":
    main()
