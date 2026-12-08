"""Start the unchanged real book with a preseeded instrument for TCP tests.

Admin bootstrap is outside risk implementation; this fixture exercises real
book handlers/matching plus Execution startup without depending on Admin.
"""

from pathlib import Path

from application.orderbooks.orderbook import OrderBook
from application.orderbooks.orderbookshard import OrderBookShard
from proto import common_pb2, order_book_pb2


if __name__ == "__main__":
    app = OrderBookShard(Path("src/application/config_schema.json"), "order_book")
    app._order_books[3] = OrderBook(3, "AAPL", 0.0001)
    app._instruments[3] = order_book_pb2.OnInstrument(
        order_book_id=3, tick_size=0.0001,
        instrument=common_pb2.Instrument(symbol="AAPL", currency="USD", multiplier=1),
    )
    app.run()
