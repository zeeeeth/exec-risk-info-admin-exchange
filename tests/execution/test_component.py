"""Unit tests for ExecutionComponent."""

import unittest
from execution.component import ExecutionComponent, INSERT, CANCEL, TradeRoute


class TestExecutionComponent(unittest.TestCase):
    """Test ExecutionComponent functionality."""

    def setUp(self) -> None:
        self.component = ExecutionComponent()

    def test_add_instrument(self) -> None:
        """Test adding an instrument to the mapping."""
        self.component.add_instrument("AAPL", 10)
        self.assertEqual(self.component.resolve_instrument_to_order_book_id("AAPL"), 10)

    def test_ignore_duplicate_instrument(self) -> None:
        """Test that duplicate instruments are ignored."""
        self.component.add_instrument("AAPL", 10)
        self.component.add_instrument("AAPL", 20)  # Should be ignored
        self.assertEqual(self.component.resolve_instrument_to_order_book_id("AAPL"), 10)

    def test_resolve_unknown_instrument(self) -> None:
        """Test that unknown instruments return None."""
        result = self.component.resolve_instrument_to_order_book_id("UNKNOWN")
        self.assertIsNone(result)

    def test_monotonic_request_id_generation(self) -> None:
        """Test that request IDs are monotonically increasing."""
        ids = [self.component.get_next_internal_request_id() for _ in range(10)]
        self.assertEqual(ids, sorted(ids))
        self.assertEqual(ids[0], 1)
        self.assertEqual(ids[-1], 10)

    def test_register_and_retrieve_pending_request(self) -> None:
        """Test pending request registration and retrieval."""
        class MockClient:
            pass

        client = MockClient()
        self.component.register_pending_request(
            internal_request_id=1,
            client_connection=client,
            original_request_id=100,
            username="trader",
            context=INSERT(order_book_id=10, quantity=50),
        )

        pending = self.component.pop_pending_request(1)
        self.assertIsNotNone(pending)
        self.assertEqual(pending.original_request_id, 100)
        self.assertEqual(pending.username, "trader")
        self.assertIsInstance(pending.context, INSERT)
        self.assertEqual(pending.context.order_book_id, 10)
        self.assertEqual(pending.context.quantity, 50)

    def test_register_and_retrieve_pending_cancel_request(self) -> None:
        """Test pending cancel request registration and retrieval."""
        class MockClient:
            pass

        client = MockClient()
        self.component.register_pending_request(
            internal_request_id=1,
            client_connection=client,
            original_request_id=7,
            username="trader",
            context=CANCEL(order_book_id=10, order_id=99),
        )

        pending = self.component.pop_pending_request(1)
        self.assertIsNotNone(pending)
        self.assertEqual(pending.original_request_id, 7)
        self.assertEqual(pending.username, "trader")
        self.assertIsInstance(pending.context, CANCEL)
        self.assertEqual(pending.context.order_book_id, 10)
        self.assertEqual(pending.context.order_id, 99)

    def test_pending_request_removed_after_retrieval(self) -> None:
        """Test that pending requests are removed after retrieval."""
        class MockClient:
            pass

        client = MockClient()
        self.component.register_pending_request(
            internal_request_id=1,
            client_connection=client,
            original_request_id=100,
            username="trader",
            context=INSERT(order_book_id=10, quantity=50),
        )

        # First retrieval succeeds
        pending = self.component.pop_pending_request(1)
        self.assertIsNotNone(pending)

        # Second retrieval returns None
        pending_again = self.component.pop_pending_request(1)
        self.assertIsNone(pending_again)

    def test_remove_pending_requests_for_client(self) -> None:
        """Test removing all pending requests for a disconnected client."""
        class MockClient:
            pass

        client1 = MockClient()
        client2 = MockClient()

        # Register requests for both clients
        self.component.register_pending_request(
            1, client1, 10, "trader1", INSERT(order_book_id=1, quantity=5)
        )
        self.component.register_pending_request(
            2, client1, 20, "trader1", INSERT(order_book_id=1, quantity=5)
        )
        self.component.register_pending_request(
            3, client2, 30, "trader2", INSERT(order_book_id=1, quantity=5)
        )

        # Remove client1's requests
        removed = self.component.remove_pending_requests_for_client(client1)
        self.assertEqual(len(removed), 2)
        self.assertIn(1, removed)
        self.assertIn(2, removed)

        # Verify client2's request still exists
        self.assertIsNotNone(self.component.pop_pending_request(3))

    def test_register_order_book_handler(self) -> None:
        """Test that registering a handler sets it as the active handler."""
        class MockHandler:
            pass

        handler = MockHandler()
        self.component.register_order_book_handler(handler)
        self.assertIs(self.component.order_book_handler, handler)

    # ------------------------------------------------------------------
    # Live-order ownership tracking
    # ------------------------------------------------------------------

    def test_record_insert_as_live(self) -> None:
        """Test recording a resting insert as a live order."""
        self.component.record_insert_as_live(
            username="trader", order_book_id=10, order_id=1, remaining_quantity=40
        )
        self.assertEqual(self.component.get_username_for_order(10, 1), "trader")
        self.assertIn((10, 1), self.component.user_to_orders["trader"])

    def test_record_insert_as_live_multiple_users_isolated(self) -> None:
        """Test that live orders for different users don't leak into each other's index."""
        self.component.record_insert_as_live(
            username="trader1", order_book_id=10, order_id=1, remaining_quantity=40
        )
        self.component.record_insert_as_live(
            username="trader2", order_book_id=10, order_id=2, remaining_quantity=20
        )

        self.assertEqual(self.component.get_username_for_order(10, 1), "trader1")
        self.assertEqual(self.component.get_username_for_order(10, 2), "trader2")
        self.assertNotIn((10, 2), self.component.user_to_orders["trader1"])
        self.assertNotIn((10, 1), self.component.user_to_orders["trader2"])

    def test_fully_filled_insert_not_recorded_as_live(self) -> None:
        """Test that an insert with no resting remainder yields no live order.

        This mirrors the order-book-handler logic: a successful insert whose
        remaining quantity is zero never calls record_insert_as_live, so no
        live order should exist for that order ID.
        """
        self.assertIsNone(self.component.get_username_for_order(10, 1))

    def test_get_username_for_unknown_order(self) -> None:
        """Test that an unknown order returns None for ownership lookup."""
        self.assertIsNone(self.component.get_username_for_order(999, 999))

    def test_update_live_order_on_trade_partial_fill(self) -> None:
        """Test that a partial fill reduces remaining quantity and retains ownership."""
        self.component.record_insert_as_live(
            username="trader", order_book_id=10, order_id=1, remaining_quantity=40
        )
        remaining = self.component.update_live_order_on_trade(
            order_book_id=10, order_id=1, trade_quantity=15, trade_id=500
        )
        self.assertEqual(remaining, 25)
        self.assertEqual(self.component.get_username_for_order(10, 1), "trader")

    def test_update_live_order_on_trade_full_fill_removes_order(self) -> None:
        """Test that a full fill removes the live order from both indexes."""
        self.component.record_insert_as_live(
            username="trader", order_book_id=10, order_id=1, remaining_quantity=40
        )
        remaining = self.component.update_live_order_on_trade(
            order_book_id=10, order_id=1, trade_quantity=40, trade_id=500
        )
        self.assertEqual(remaining, 0)
        self.assertIsNone(self.component.get_username_for_order(10, 1))
        self.assertNotIn("trader", self.component.user_to_orders)

    def test_update_live_order_on_trade_deduplicates_trade_id(self) -> None:
        """Test that the same trade_id is not applied twice."""
        self.component.record_insert_as_live(
            username="trader", order_book_id=10, order_id=1, remaining_quantity=40
        )
        first = self.component.update_live_order_on_trade(
            order_book_id=10, order_id=1, trade_quantity=15, trade_id=500
        )
        second = self.component.update_live_order_on_trade(
            order_book_id=10, order_id=1, trade_quantity=15, trade_id=500
        )
        self.assertEqual(first, 25)
        self.assertEqual(second, 25)  # Unchanged: duplicate trade_id ignored

    def test_update_live_order_on_trade_seeded_ids_not_reapplied(self) -> None:
        """Test that trade IDs seeded at insert time are not double-applied."""
        self.component.record_insert_as_live(
            username="trader",
            order_book_id=10,
            order_id=1,
            remaining_quantity=25,
            applied_trade_ids={500},
        )
        # The immediate fill (trade_id=500) already accounted for in the
        # insert response's traded_quantity must not be subtracted again.
        remaining = self.component.update_live_order_on_trade(
            order_book_id=10, order_id=1, trade_quantity=15, trade_id=500
        )
        self.assertEqual(remaining, 25)

    def test_update_live_order_on_trade_for_unknown_order_is_noop(self) -> None:
        """Test that a trade for an order with no live entry does nothing and doesn't raise."""
        result = self.component.update_live_order_on_trade(
            order_book_id=999, order_id=999, trade_quantity=10, trade_id=1
        )
        self.assertIsNone(result)

    def test_cancel_live_order_removes_from_both_indexes(self) -> None:
        """Test that cancelling a live order removes it from both indexes."""
        self.component.record_insert_as_live(
            username="trader", order_book_id=10, order_id=1, remaining_quantity=40
        )
        self.component.cancel_live_order(10, 1)
        self.assertIsNone(self.component.get_username_for_order(10, 1))
        self.assertNotIn("trader", self.component.user_to_orders)

    def test_cancel_live_order_idempotent(self) -> None:
        """Test that cancelling an already-removed order is a no-op, not an error."""
        self.component.record_insert_as_live(
            username="trader", order_book_id=10, order_id=1, remaining_quantity=40
        )
        self.component.cancel_live_order(10, 1)
        # Second cancellation of the same (now-absent) order must not raise.
        self.component.cancel_live_order(10, 1)
        self.assertIsNone(self.component.get_username_for_order(10, 1))

    def test_cancel_live_order_unknown_order_is_noop(self) -> None:
        """Test that cancelling an order that was never live does not raise."""
        self.component.cancel_live_order(999, 999)  # Should not raise

    # ------------------------------------------------------------------
    # Reverse instrument mapping
    # ------------------------------------------------------------------

    def test_reverse_instrument_mapping(self) -> None:
        """Test bidirectional instrument mapping."""
        self.component.add_instrument("AAPL", 10)
        
        # Forward mapping
        self.assertEqual(self.component.resolve_instrument_to_order_book_id("AAPL"), 10)
        
        # Reverse mapping
        self.assertEqual(self.component.resolve_order_book_id_to_instrument(10), "AAPL")

    def test_reverse_mapping_unknown_order_book_id(self) -> None:
        """Test that unknown order_book_id returns None."""
        result = self.component.resolve_order_book_id_to_instrument(999)
        self.assertIsNone(result)

    def test_multiple_instruments_reverse_mapping(self) -> None:
        """Test reverse mapping with multiple instruments."""
        self.component.add_instrument("AAPL", 10)
        self.component.add_instrument("MSFT", 20)
        self.component.add_instrument("GOOGL", 30)
        
        self.assertEqual(self.component.resolve_order_book_id_to_instrument(10), "AAPL")
        self.assertEqual(self.component.resolve_order_book_id_to_instrument(20), "MSFT")
        self.assertEqual(self.component.resolve_order_book_id_to_instrument(30), "GOOGL")

    # ------------------------------------------------------------------
    # Trade route lifecycle
    # ------------------------------------------------------------------

    def test_create_route_for_order(self) -> None:
        """Test creating a new trade route."""
        class MockClient:
            pass
        
        client = MockClient()
        route = self.component.create_route_for_order(
            order_book_id=10,
            order_id=1,
            username="trader",
            client_connection=client,
            awaiting_notification_ids={100, 101},
            terminal=False,
        )
        
        self.assertIsNotNone(route)
        self.assertEqual(route.username, "trader")
        self.assertIs(route.client_connection, client)
        self.assertEqual(route.awaiting_notification_ids, {100, 101})
        self.assertFalse(route.terminal)

    def test_get_route(self) -> None:
        """Test retrieving a trade route by order key."""
        class MockClient:
            pass
        
        client = MockClient()
        self.component.create_route_for_order(
            order_book_id=10,
            order_id=1,
            username="trader",
            client_connection=client,
            awaiting_notification_ids={100},
            terminal=False,
        )
        
        route = self.component.get_route(10, 1)
        self.assertIsNotNone(route)
        self.assertEqual(route.username, "trader")
        
        # Unknown route returns None
        unknown_route = self.component.get_route(999, 999)
        self.assertIsNone(unknown_route)

    def test_mark_route_terminal(self) -> None:
        """Test marking a route as terminal."""
        self.component.create_route_for_order(
            order_book_id=10,
            order_id=1,
            username="trader",
            client_connection=None,
            awaiting_notification_ids={100},
            terminal=False,
        )
        
        route = self.component.mark_route_terminal(10, 1)
        self.assertIsNotNone(route)
        self.assertTrue(route.terminal)
        
        # Marking unknown route returns None
        unknown = self.component.mark_route_terminal(999, 999)
        self.assertIsNone(unknown)

    def test_retire_terminal_route_when_awaiting_empty(self) -> None:
        """Test retiring a terminal route when awaiting set is empty."""
        self.component.create_route_for_order(
            order_book_id=10,
            order_id=1,
            username="trader",
            client_connection=None,
            awaiting_notification_ids=set(),
            terminal=True,
        )
        
        # Route should be removable when terminal and awaiting is empty
        retired = self.component.retire_terminal_route(10, 1)
        self.assertTrue(retired)
        
        # Route should be gone
        route = self.component.get_route(10, 1)
        self.assertIsNone(route)

    def test_retire_terminal_route_keeps_non_empty_awaiting(self) -> None:
        """Test that a terminal route with pending notifications is not retired."""
        self.component.create_route_for_order(
            order_book_id=10,
            order_id=1,
            username="trader",
            client_connection=None,
            awaiting_notification_ids={100, 101},
            terminal=True,
        )
        
        # Route should not be retired if awaiting is not empty
        retired = self.component.retire_terminal_route(10, 1)
        self.assertFalse(retired)
        
        # Route should still exist
        route = self.component.get_route(10, 1)
        self.assertIsNotNone(route)

    def test_retire_terminal_route_keeps_non_terminal(self) -> None:
        """Test that a non-terminal route is not retired even if awaiting is empty."""
        self.component.create_route_for_order(
            order_book_id=10,
            order_id=1,
            username="trader",
            client_connection=None,
            awaiting_notification_ids=set(),
            terminal=False,
        )
        
        # Route should not be retired if not terminal
        retired = self.component.retire_terminal_route(10, 1)
        self.assertFalse(retired)
        
        # Route should still exist
        route = self.component.get_route(10, 1)
        self.assertIsNotNone(route)

    def test_detach_client_from_routes(self) -> None:
        """Test detaching a client from all its routes."""
        class MockClient:
            pass
        
        client1 = MockClient()
        client2 = MockClient()
        
        # Create routes for both clients
        self.component.create_route_for_order(
            order_book_id=10, order_id=1, username="trader1",
            client_connection=client1, awaiting_notification_ids={100}, terminal=False,
        )
        self.component.create_route_for_order(
            order_book_id=10, order_id=2, username="trader1",
            client_connection=client1, awaiting_notification_ids={101}, terminal=False,
        )
        self.component.create_route_for_order(
            order_book_id=10, order_id=3, username="trader2",
            client_connection=client2, awaiting_notification_ids={102}, terminal=False,
        )
        
        # Detach client1
        detached = self.component.detach_client_from_routes(client1)
        self.assertEqual(detached, 2)
        
        # Verify client1's routes are detached
        route1 = self.component.get_route(10, 1)
        route2 = self.component.get_route(10, 2)
        self.assertIsNone(route1.client_connection)
        self.assertIsNone(route2.client_connection)
        
        # Verify client2's route is not affected
        route3 = self.component.get_route(10, 3)
        self.assertIs(route3.client_connection, client2)

    def test_route_with_null_client_connection(self) -> None:
        """Test creating and managing routes with no client connection."""
        route = self.component.create_route_for_order(
            order_book_id=10,
            order_id=1,
            username="trader",
            client_connection=None,
            awaiting_notification_ids={100},
            terminal=False,
        )
        
        self.assertIsNone(route.client_connection)
        self.assertEqual(route.username, "trader")
        self.assertFalse(route.terminal)


if __name__ == "__main__":
    unittest.main()
