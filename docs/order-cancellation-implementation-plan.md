# Order cancellation implementation plan

Implement cancellation in Execution with user ownership checks, per-client FIFO forwarding, response correlation, and cancellation of a user's existing orders when an authenticated client disconnects. Every client cancellation response identifies the requested order. Assume the single Execution-to-order-book connection remains established throughout normal operation and cancellation request/response frames arrive without fragmentation. The only disconnect behavior in scope is cancellation when a client disconnects from Execution.

The protocol change in `proto/execution.proto` is included with this plan. The Execution runtime changes and tests below remain implementation work.

Build on the current single-handler Execution implementation described in the [order book sharding removal plan](orderbook-sharding-removal-plan.md). Each instrument retains its own order-book ID and matching engine inside the one service; there is no modulo routing or shard-index state.

## Scope and agreed behavior

- A client is the authenticated username for ownership and disconnect cancellation. Disconnecting any authenticated connection cancels that user's existing orders across instruments in the one order-book service, including orders submitted through another connection for the same username. Other users are unaffected.
- Existing orders include resting orders and inserts already forwarded for that username when disconnection occurs. An insert still awaiting acknowledgement must be cancelled if its eventual response leaves a resting remainder.
- Orders submitted after that disconnect through another active or new connection are outside that disconnect's cancellation set. Capture the set at disconnect time rather than using a permanent disconnected flag on the username.
- Preserve per-client FIFO forwarding through the existing request queue. Do not wait for an order-book acknowledgement before forwarding the next request.
- Keep existing risk checks in the insertion path. Do not build a risk engine or apply insert exposure checks to automatic cancellation. Any existing cancellation rate policy must allow disconnect cleanup to make progress.
- Use the existing order-book request, response, and event messages. The order book owns matching and resting state; Execution owns client identity and cancellation authorization.
- Do not add order-book connection identity fields, generation counters, handler replacement, deregistration, or backend recovery logic. Those are unnecessary under the stable-connection assumption.
- Defer the startup configuration mismatch and TCP fragmentation problems. This work does not change `execution_config.json` or the message-framing implementation. Exercise cancellation through already-connected handlers with complete frames.
- State is in memory. Exchange or order-book process failure may discard instruments and orders, as agreed. Persistence, snapshots, tick-size validation, and price-level data-structure changes are outside this work.

## Protocol change

The required `execution.proto` response already exists. Preserve its current field numbers:

```proto
message CancelOrderResponse {
    int64 request_id = 1;
    string error_message = 2;
    // Echo the requested order ID on both success and failure.
    int64 order_id = 3;
}
```

Populate `order_id` for every response to a parsed client cancellation: successful cancellation, authentication or authorization failure, unknown instrument, ownership failure, and order-book rejection. Preserve the original client `request_id`. A basic guard for a missing startup handler may remain, but backend failure handling is not an acceptance requirement for this feature.

The order-book `CancelOrderResponse` still has no order ID. Recover the target from pending-request context when building the Execution response. No order-book protocol change is needed. The new field is additive: existing clients can ignore it, and existing field numbers retain their meaning.

Regenerate ignored Python bindings using `build_proto.sh` in a configured environment. Update fixtures that construct cancellation responses.

## Ownership and operation state

Add a live-order record containing authenticated username, order-book ID, order ID, and remaining quantity. Index records by username and by `(order_book_id, order_id)` so authorization and trade updates do not require scanning every user. Use dictionaries or sets rather than lists for membership checks.

Ownership belongs to the username. The client connection is only a reply destination. Never infer the owner from a mutable handler session when a response arrives.

Keep `pending_requests` keyed by internal request ID. Retain the following operation context without backend connection metadata:

| Field | Purpose |
| --- | --- |
| Username | Preserve the authenticated owner at submission time. |
| Optional client connection and original request ID | Deliver a correlated response only while its originating connection remains open; automatic cancels have no client reply destination. |
| Original request or small typed operation context | Retain submitted quantity for an insert or target order ID for a cancel, plus the instrument symbol or resolved book ID. Resolve a retained symbol through the existing instrument mapping when needed. The request type can identify the operation kind. |
| Cancel on acknowledgement flag for inserts | Remember that an insert was already in flight when the user's disconnect occurred. |

Use a common pending record with one typed context so each operation stores only the fields it needs:

```python
@dataclass
class InsertContext:
    order_book_id: int
    quantity: int
    cancel_on_ack: bool = False

@dataclass
class CancelContext:
    order_book_id: int
    order_id: int

@dataclass
class PendingRequest:
    username: str
    client_connection: ExecutionClientHandler | None
    original_request_id: int | None
    context: InsertContext | CancelContext
```

Use a forward annotation or `TYPE_CHECKING` import for the client-handler type. The context type identifies insert versus cancel, so there is no separate request-kind string. A client request retains its original request ID even after its reply connection is detached. An automatic cancel uses `client_connection=None` and `original_request_id=None`, so no separate origin field is needed. Do not store `order_book_connection` or check `pending.order_book_connection is self`.

Keep a live-order dictionary keyed by `(order_book_id, order_id)`, a username-to-order-key index, and a set of order keys requiring disconnect cleanup. To avoid duplicate automatic cancels, look for an existing `CancelContext` for that order among pending requests before registering another automatic cancel. Explicit client requests keep their own response correlation.

Replace the current client-disconnect behavior that deletes all pending operations. Detach the closed reply connection, but retain the operation context needed to handle late responses. Consume a pending record once its response has been processed. Username, client connection, and original request ID alone provide reply correlation, but do not supply the target order ID or original insert quantity omitted from the order-book responses.

Apply these ownership transitions before sending client responses:

| Outcome | State update |
| --- | --- |
| Insert rejected before forwarding or by the order book | Add no live order. |
| Successful insert with resting quantity | Add the assigned ID with `submitted_quantity - traded_quantity`. |
| Successful insert filled completely | Add no live order. |
| Partial fill of a resting order | Reduce remaining quantity and retain ownership. |
| Full fill of a resting order | Remove the live order. |
| Successful cancellation or authoritative cancellation event | Remove the live order. |
| Failed cancellation | Retain ownership unless a documented order-book error or terminal event establishes that the order is no longer resting. |

The current order-book service sends an insert response, then `OnOrderInserted`, then trade events. Initialize immediate fills once from the response and remember its trade IDs for that incoming order. Do not subtract those fills again when processing `OnTrade`. Deduplicate trade application per order, since both sides of a trade can belong to this Execution instance or even the same user.

Use successful insert responses to initialize local ownership; do not create or reset ownership from the redundant `OnOrderInserted` broadcast. Its `quantity` is the original submitted quantity, not proof of a resting remainder. Handle `OnOrderCancelled` and `OnTrade` idempotently, updating both tracked sides of each trade as needed. Keep applied trade IDs per live order so immediate or duplicate fills are not subtracted twice.

## Client cancellation flow

1. The client sends `CancelOrderRequest(request_id=7, instrument_symbol="AAPL", order_id=O1)` to its Execution client handler.
2. The handler drains that client's FIFO queue, validates the session and ownership, and resolves the instrument to its book ID. A validation failure returns a client cancellation response with request ID `7`, order ID `O1`, and an error, without forwarding or registering pending state.
3. On success, allocate internal request ID `101` and store `pending_requests[101]` with the username, originating client handler, original request ID `7`, and `CancelContext(book_id, O1)` before sending.
4. Call `forward_cancel_to_orderbook()` on the single order-book handler. It sends `ORDER_BOOK_CANCEL_ORDER_REQUEST` with request ID `101`, the instrument's book ID, and order ID `O1`.
5. The order book removes the resting remainder or returns an error. Its cancellation response echoes request ID `101`; a successful removal is also broadcast as `OnOrderCancelled`.
6. The Execution order-book handler consumes pending entry `101`. On success it removes the live order and disconnect-cleanup requirement. On rejection it preserves live ownership unless authoritative state already establishes that the order is terminal.
7. If the originating client is still connected, return `EXEC_CANCEL_ORDER_RESPONSE(request_id=7, order_id=O1, error_message=...)`. The response order ID comes from `CancelContext`, not the order-book response. If the client disconnected, apply the state change without writing to its socket.

The pending request tracks one operation until its response. The live-order registry tracks the order until a successful cancellation or full fill. Do not remove live ownership merely because a cancellation was forwarded. The quantity returned by a successful order-book cancellation is the resting quantity removed, not a quantity still resting after cancellation.

## Cancellation event flow

`order_book_pb2.OnOrderCancelled` identifies the removed order with `order_id` and `order_book_id`. These fields already exist in the current contract as tags `1` and `3`. No schema change is needed for the event.

When `ORDER_BOOK_ON_ORDER_CANCELLED` arrives, the order-book handler extracts `(order_book_id, order_id)` and asks the component to remove that live-order entry, its username index entry, and any disconnect-cleanup requirement. Duplicate events are no-ops once the order is gone. Do not interpret the event's quantity as a remaining live quantity; cancellation removed the order.

Keep pending cancel operations until their correlated `CancelOrderResponse` arrives. The event contains no request ID and cannot identify which explicit client request needs a response. It must not consume pending reply correlation. If the event arrives first, ownership cleanup is already complete when the response arrives; still send the correlated response if that client is connected. If the response arrives first, the later event is an idempotent ownership update.

The target order ID therefore remains in `CancelContext`: the order-book response has a request ID but no order ID, while the event has an order ID but no request ID. Execution needs both relationships to maintain ownership and return the requested order ID to the correct client.

## Explicit client cancellation

In `ExecutionClientHandler`:

1. Dispatch `EXEC_CANCEL_ORDER_REQUEST` through the existing shared request queue.
2. Parse `execution_pb2.CancelOrderRequest` and preserve its request ID and order ID.
3. Validate authentication, `Service.EXECUTION`, instrument resolution, and ownership in the resolved instrument's book. Every instrument uses `component.order_book_handler`, established before the client listener starts.
4. Return an immediate `EXEC_CANCEL_ORDER_RESPONSE` on rejection. Include the requested order ID and use the existing authentication, permission, and instrument error conventions. Use a consistent ownership-rejection error for an unknown or unowned order.
5. Generate a unique internal request ID, register the complete operation context, and forward `order_book_pb2.CancelOrderRequest(request_id=internal_id, order_book_id=..., order_id=...)`.

In `ExecutionOrderBookHandler`:

1. Add `forward_cancel_to_orderbook()` and dispatch `ORDER_BOOK_CANCEL_ORDER_RESPONSE`.
2. Look up pending context using the response's internal request ID. No connection-identity comparison is needed because every response arrives through the same long-lived handler.
3. Consume matching context once, apply the ownership transition, and return `execution_pb2.CancelOrderResponse` with the original request ID, requested order ID, and order-book error message if the reply connection remains open.
4. For automatic cancels, update state and log the outcome without sending a client response.
5. Ignore duplicate or unknown response IDs. Use the retained request/context type to process the corresponding operation.

Share the single-connection lookup and cancellation dispatch between explicit requests and disconnect cleanup. Automatic cleanup uses a trusted internal operation for an already authenticated owner; it must not try to authenticate a closed client connection or send through it.

## Cancellation when a client disconnects

Add an idempotent component operation invoked by `ExecutionClientHandler.on_disconnect()`:

1. Mark that connection closed before any further processing. Stop dispatching and clear its unforwarded request queue. The dispatcher must tolerate a send failure invoking disconnect cleanup while a request handler is still running; it must not blindly pop an already-cleared queue afterward. An unauthenticated disconnect has no user orders to cancel.
2. Detach this connection from pending reply destinations without deleting operation metadata. Preserve reply destinations for the user's other active connections.
3. Capture a snapshot of all live orders and already-forwarded inserts for the authenticated username. Mark those inserts `cancel_on_ack`, including inserts submitted through another connection before this disconnect. Future submissions are not marked.
4. Mark each captured live order as requiring cancellation, then dispatch one internal cancel per order through the single order-book handler, preserving each instrument's order-book ID. Register these cancels with unique internal IDs, target-order context, and no client reply destination.
5. If a cancel is already in flight for an order, retain that operation and remember the disconnect cancellation requirement. Repeated disconnect callbacks and additional disconnects must not create duplicate automatic cancels for the same order.
6. If a marked insert response arrives later, initialize ownership first. Cancel its resting remainder immediately; send no automatic cancel if the insert failed or filled completely. If its reply destination is still another active connection, preserve that connection's normal insert response.
7. Keep orders in the live registry until cancellation success or another authoritative terminal outcome. Confirmed completion clears both ownership and disconnect-cleanup tracking.

If a pre-existing client cancellation fails and the order is still live with a disconnect-cleanup requirement, submit one automatic follow-up cancellation once no cancellation for that order remains pending. Its original request ID is `None`, distinguishing it from the original client operation even after that client's reply connection was detached. An automatic rejection must be logged and remain explicitly unresolved unless the order book confirms the order is already gone; do not spin in an unbounded retry loop.

A fill may win the race with cancellation. Process the trade normally. If the order is already terminal when its cancellation response arrives, cleanup is idempotent. Client request IDs are not used to identify automatic cleanup operations, and no unsolicited cancellation response is fabricated for a closed client or another client connection.

## Client connection cleanup

Make client disconnect handling and repeated client socket-close callbacks harmless. A failure while delivering an insert response can invoke client cleanup while the insert handler is still running. Record the resting order before attempting that delivery, so cleanup includes it. Guard `handle_message()` and the queue loop against a closed client; dequeue the next request before dispatch, or explicitly guard the post-dispatch pop, so clearing the queue during a close callback cannot cause an extra pop or resume dispatch.

Keep the required order-book `on_disconnect()` callback, but do not extend it into a recovery feature. Backend outages, reconnection, replacement, per-connection pending filters, and backend failure tests are outside this plan. Cancellation completion is confirmed by the order-book response or an authoritative terminal event, not merely by forwarding the cancellation request.

## Implementation tasks

| File | Work |
| --- | --- |
| `proto/execution.proto` | Preserve the existing `int64 order_id = 3` in `CancelOrderResponse`; no new schema changes are required. |
| `src/execution/component.py` | Add live-order indexes, minimal operation context, client-disconnect snapshots, cancellation scheduling, and fill deduplication. |
| `src/execution/client_handler.py` | Add cancel dispatch and validation; include order IDs in immediate responses; stop processing closed connections and initiate user-wide disconnect cleanup. |
| `src/execution/order_book_handler.py` | Add cancel forwarding and response handling; process lifecycle events; preserve late insert handling; dispatch marked inserts' cleanup through the one long-lived connection. |
| `src/connection/tcp_connection_manager.py` | Make repeated client socket-close callbacks safe where needed by client-disconnect cleanup. |
| `tests/test_execution_component.py` | Update existing registration calls and add ownership, correlation, and client-disconnect scheduling cases. |
| `tests/test_execution_integration.py` | Extend recording fixtures and exercise the real order-book handler for response, event, and disconnect behavior. |

Implement the data model and ownership transitions first, then explicit cancellation and response correlation, then client-disconnect cancellation and client socket cleanup. Update existing test calls and fixtures alongside each API change.

Implement and validate in these increments:

1. Add `InsertContext`, `CancelContext`, optional reply destinations, and live-order indexes in `component.py`. Update insert registration and successful insert-response handling to record the resting remainder before client delivery.
2. Add `_handle_cancel_order()` to the client dispatcher, `forward_cancel_to_orderbook()` to the order-book handler, and `_handle_cancel_order_response()` to its response dispatcher. Reuse the component's internal ID allocator and pending dictionary.
3. Add trade/cancellation event handling to keep ownership current. Keep insertion broadcasts from overwriting locally tracked state, and deduplicate fills per order.
4. Replace `remove_pending_requests_for_client()` with a client-disconnect operation that detaches replies, marks the captured pending inserts, and submits internal cancellations for the user's captured live orders. Make client queue and close handling idempotent.
5. Replace the test that expects pending insert deletion with tests for retained context, detached replies, and eventual automatic cancellation. Add the explicit cancellation and lifecycle cases below.

## Validation cases

### Protocol and explicit cancellation

- Verify a protobuf round trip preserves request ID, error message, and the new order ID. Verify existing field tags and message type numbers are unchanged.
- Verify order ID is populated on success and every parsed-request rejection or order-book rejection path.
- Verify authentication, permission, unknown-instrument, ownership, and wrong-instrument rejection cause no forwarding or pending leak.
- Verify a user's active connection can explicitly cancel that user's order submitted through another connection, while another username is rejected.
- Verify mixed login, insert, and cancel forwarding order and queue drain. This asserts forwarding order, not acknowledgement completion order.
- Verify outgoing message type and fields, requests for distinct instrument IDs using the same handler, and unchanged insert response fields.
- Verify repeated explicit cancel requests retain separate request correlation, while automatic disconnect cleanup does not submit another cancel for an order already being cancelled.

### Correlation and ownership

- Have two clients use the same original request ID and return order-book responses in reverse order. Verify correct recipient, request ID, order ID, and cleanup.
- Verify order-book rejection propagation, duplicate responses, and unknown response IDs.
- Verify `OnOrderCancelled` uses both order-book ID and order ID to remove the right ownership entry, leaves pending reply correlation intact, and works before or after the correlated response. Duplicate events must not alter unrelated orders or suppress the client response.
- Verify resting and fully filled inserts, partial and full fills, successful and failed cancels, and duplicate insertion/cancellation notifications.
- Verify immediate insert fills are not subtracted again through trade events, both trade sides are updated correctly, and terminal orders are not recreated.

### Client disconnect cancellation

- Disconnect an authenticated client with multiple resting orders across instruments. Verify all automatic cancels use the single connection, preserve each order-book ID, and have no effect on another user.
- Disconnect one of two connections for the same username. Verify all that user's existing orders are targeted, including already-forwarded inserts from the other connection, while that connection remains open and keeps its own reply correlation.
- Submit new orders after the disconnect cutoff through another active or new client connection. Verify the earlier cleanup does not target them.
- Disconnect before an insert response; return success with resting quantity and verify automatic cancellation. Repeat with a rejected insert and a fully filled insert and verify no automatic cancel.
- Trigger client disconnect during insert-response delivery and verify the newly recorded remainder is included in cleanup.
- Disconnect with a cancellation already pending, then repeat the disconnect callback. Verify no duplicate automatic cancel. Test success and failure of the pre-existing cancellation.
- Race partial/full trade events against automatic cancellation. Verify correct remaining quantity, idempotent terminal cleanup, and no false success on generic errors.
- Disconnect an unauthenticated client or one with no live/pending orders. Verify no cancellation traffic.
- Verify no response is written to the closed client connection, automatic responses are consumed internally, and the originating client's reply is never redirected to another client connection.
- Verify queued requests not yet forwarded at disconnect are discarded and never reach the order book. Trigger disconnect from inside request processing and verify queue cleanup does not cause an extra pop or resume dispatch.

Use real `ExecutionOrderBookHandler` instances for lifecycle, response, and client-disconnect checks; recording stubs only prove forwarding. Extend `_RecordingOrderBookHandler` from the sharding-removal refactor with cancellation support and update all existing pending-registration calls.

Regenerate bindings if needed and run the relevant execution tests followed by the full suite in a configured environment. Under the stable-backend and complete-cancel-frame assumptions, acceptance requires correctly correlated explicit cancellation responses and every order captured by a client disconnect reaching confirmed cancellation or another authoritative terminal state. Configuration fixes, fragmented-frame tests, backend replacement, recovery, and connection-identity bookkeeping are not acceptance requirements for this cancellation work.
