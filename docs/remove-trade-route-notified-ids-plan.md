# TradeRoute notification history removal plan

Remove `TradeRoute.notified_ids` and its notification-deduplication logic. The order book guarantees exactly one `OnTrade` event per trade on the long-lived connection. One insertion may still generate several distinct trades, and each event must still notify both participating orders.

## State to retain

Keep these route fields:

```python
@dataclass
class TradeRoute:
    username: str
    client_connection: Optional["ExecutionClientHandler"] = None
    awaiting_notification_ids: Set[int] = field(default_factory=set)
    terminal: bool = False
```

`awaiting_notification_ids` tracks immediate trades listed in the insert response whose events have not yet been handled. It keeps a fully filled incoming order's route available across multiple immediate trade events. It is not a history of notified trades and must not become a filter for deciding which events to deliver: later fills against a resting order will not be in this set.

Keep `LiveOrder.applied_trade_ids` and the existing quantity accounting. An immediate fill is represented by both the insert response and its single `OnTrade`; the no-duplicate-event guarantee does not prevent counting those two reports of the same fill twice.

## Implementation steps

1. In `src/execution/component.py`, remove the `notified_ids` dataclass field and the `notified_ids=set()` argument in `create_route_for_order()`. Preserve route keys, recipient references, immediate-event tracking and terminal cleanup.
2. In `ExecutionOrderBookHandler._handle_on_trade()`, remove the membership check, its early `continue`, the duplicate-notification log, and every `route.notified_ids.add(...)` call. Update the method description and comments.
3. Continue capturing both routes before quantity updates and processing each routed side independently. Build and attempt its notification directly; retain the existing recipient-specific order ID, side, fill details and aggressor flag. Do not introduce a replacement set or deduplication counter.
4. Preserve immediate-event consumption. After a routed side's event is handled, call `route.awaiting_notification_ids.discard(event.trade_id)` on success, when the client is detached, and after delivery failure. A missing instrument symbol remains logged and skips delivery; consume the received event's awaiting ID as well because no replay is expected. A small per-route `finally` block can centralize this bookkeeping.
5. Capture the recipient in a local variable before sending, since disconnect callbacks can clear `route.client_connection`. Keep one recipient's send/close failure from preventing the counterparty's notification. Do not retry failed notifications.
6. Preserve route retirement: mark terminal after full fill or cancellation and remove only when `terminal` is true and `awaiting_notification_ids` is empty. A live route with an empty awaiting set must remain available for future fills. Disconnect still only detaches recipients.
7. Update tests and the earlier trade-notification plan to remove requirements for duplicate notification suppression. Keep accounting tests and their existing applied-trade-ID protections intact.

No protobuf, pending-request, client-session, transport, or automatic-cancellation changes are required for this removal.

## Resulting event flow

1. Parse the event, resolve its symbol and capture buy/sell routes.
2. Apply quantity changes using the existing accounting rules.
3. For each available route, attempt its notification if a recipient and symbol are available; otherwise skip delivery. Both sides are processed even when they share a username or client connection.
4. Consume that event's immediate awaiting ID, if present.
5. Mark completed routes terminal and retire eligible routes.

For an order fully filled by trades `41` and `42`, its initial route is terminal with awaiting IDs `{41, 42}`. Handling trade `41` leaves `{42}`, so the route stays. Handling `42` empties the set, so the route is removed. No notified-trade history is needed.

For a partially filled order, the awaiting set eventually empties but `terminal` remains false. A later trade `43` must still produce a notification even though `43` was never in the awaiting set.

## Validation

- Remove the `route.notified_ids` assertion from `tests/execution/test_component.py`; retain the existing route creation, detachment and retirement checks.
- Reuse the private-delivery tests for both aggressor sides and the fully filled/partial-fill tests in `tests/execution/test_integration.py`.
- Cover a fully filled insertion with multiple immediate trades: retain its route until the last event and deliver each fill to both sides.
- Cover a later fill after the immediate awaiting set has emptied: deliver it and update remaining quantity correctly.
- Verify an immediate fill already counted by the insert response still sends its notification without subtracting quantity again.
- Verify two orders submitted through the same connection receive their separate sides of a trade.
- Verify detached clients receive no write, the connected counterparty is notified, and terminal routes retire after their immediate events are consumed. Verify recipient send failure still consumes its awaiting ID and does not stop the other side.
- Run the existing component and handler integration suites with generated protobuf bindings available. Do not add duplicate-notification tests for events excluded by the agreed order-book contract.
- Search `src` and `tests` for `notified_ids` after implementation; there should be no remaining runtime or test references. Documentation may name the removed field to explain the change.

This document plans the removal; it does not change runtime code.
