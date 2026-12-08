# Order book sharding removal plan

Replace Execution's shard routing with one connection to a single order-book service hosting every instrument. All inserts, cancellations, responses, and order lifecycle events use that connection. This is an implementation plan; runtime code and configuration still need the changes below.

Assume this connection stays established for the process lifetime. Backend connection replacement, reconnection, identity tracking, and recovery are outside the scope. The only disconnect feature to implement is cancellation of a client's existing orders when that client disconnects from Execution, as specified in the cancellation plan.

One service still contains a separate `OrderBook` matching engine for each instrument. Keep `order_book_id` to select the instrument inside that service. Orders from different instruments must never match each other.

Apply this refactor before the runtime work in the [order cancellation implementation plan](order-cancellation-implementation-plan.md), which uses the same single-service architecture.

## Target structure

| Object | Instances and responsibility |
| --- | --- |
| `ExecutionClientHandler` | One per client connection; validates and forwards through the shared order-book handler. |
| `ExecutionComponent` | One per Execution process; owns instrument mappings, pending correlation, and one optional order-book handler reference. |
| `ExecutionOrderBookHandler` | One active outbound connection to the order-book service; sends requests and processes all responses and events. |
| `OrderBookApplication` | One dedicated TCP service hosting all instruments in an `order_book_id -> OrderBook` dictionary. |
| `OrderBook` | One matching engine per instrument; retains its existing price levels, FIFO queues, and order indexes. |

For a request, the client handler resolves the symbol to an order-book ID, obtains the single registered handler, allocates an internal request ID, records pending context, and calls the handler directly. The outgoing message retains the instrument's order-book ID. The order-book handler consumes response correlation from the component and delivers the response through the originating client handler.

The component is shared state inside Execution, not a TCP intermediary. Only client-to-Execution and Execution-to-order-book traffic uses TCP.

## Shared component changes

In `src/execution/component.py`:

1. Replace `shard_handlers: dict[int, ExecutionOrderBookHandler]` with `order_book_handler: Optional[ExecutionOrderBookHandler]`, initially `None`.
2. Replace `register_shard_handler(shard_index, handler)` with `register_order_book_handler(handler)`.
3. Register the one handler during startup. Do not add deregistration, handler replacement, or generation bookkeeping under the stable-connection assumption.
4. Remove `get_shard_index()` and the import of `NUM_ORDER_BOOK_SHARDS`.
5. Remove `shard_index` from `PendingRequest` and `register_pending_request()` without replacing it with a handler reference or generation. Keep username, client connection, original request ID, and the cancellation plan's minimal operation context when that work is implemented.
6. Remove `get_pending_requests_for_shard()` without adding a connection-scoped filtering or draining API.
7. Keep symbol-to-order-book-ID mapping and duplicate-announcement behavior. Retain monotonically increasing internal request IDs for the process lifetime.

Internal IDs are still necessary. Multiple clients can submit the same original request ID, and automatic disconnect cancellations also require their own correlation. A single backend does not make client request IDs globally unique.

## Client handler changes

In `src/execution/client_handler.py`:

1. Preserve authentication, permission checks, instrument resolution, existing risk integration, and per-client FIFO forwarding.
2. Remove modulo calculation, shard-index logging, and dictionary lookup by shard index.
3. Read `component.order_book_handler` after resolving the instrument. Startup establishes it before client traffic is accepted; a basic missing-handler guard may remain.
4. Register response correlation and forward through that handler, preserving the actual `order_book_id`, submitted username, price, quantity, and side. Do not store a backend handler reference in each pending record.
5. Apply the same connection lookup to planned explicit cancellations and automatic cancellation when a client disconnects. All instruments use the same connection.

Unknown instruments remain validation errors. Do not replace instrument IDs with a constant or remove symbol resolution merely because the network destination is shared.

## Order book handler changes

In `src/execution/order_book_handler.py`:

- Remove the constructor's `shard_index` argument and associated fields, log messages, and error text.
- Keep insert forwarding, instrument announcements, and response translation. Add cancellation and lifecycle handling according to the cancellation plan.
- Correlate responses by internal request ID and retained operation context. All responses come from this one handler; no `pending.order_book_connection is self` check is required.
- Preserve order-book rejection messages and the originating client's request ID. Automatic disconnect cancellations have no client reply destination.
- Remove old per-shard cleanup references from the required backend `on_disconnect()` callback. Keep that callback minimal; do not introduce backend recovery or replacement behavior.

Remove shard-index error text and logs. A basic missing-startup-handler guard can use `Order book unavailable`. Cancellation completes when its response or a terminal order event is processed, rather than when the request is forwarded.

Preserve the agreed reset model: process failure may discard all instruments and orders, with no persistence or replay. Runtime backend outage handling is outside this refactor.

## Startup and configuration

In `src/execution/main.py`:

1. Remove the shard-count import and connection loop.
2. Remove the shard-index parameter from `ExecutionOrderBookHandlerFactory` and register its handler through `register_order_book_handler()`.
3. Require `connectTo.order_book` and establish exactly one outbound connection before starting the client listener. Preserve fail-fast startup when the dependency cannot be reached.
4. Log one order-book endpoint and remove indexed endpoint names.

Change the `connectTo` entry in `src/execution/execution_config.json` to use one endpoint:

```json
{
  "connectTo": {
    "order_book": {
      "host": "localhost",
      "port": 9200
    }
  }
}
```

Read host and port from configuration; the values above are local examples. Migrate old `order_book_0` configuration alongside the code rather than retaining an indexed compatibility path.

The application configuration schema already accepts arbitrary connection names with host/port values, so this key change needs no schema modification. Validate the resulting configuration through the existing schema.

In `deployment_config.json`, declare one dedicated component named `order_book` with `authRequired: false`, and point Execution and other relevant consumers at that component name. Align its `packageName` with the actual console entry point. Keep unrelated services and test selection truthful to what is implemented; the current placeholder deployment wiring is not evidence that those services are complete.

Remove `NUM_ORDER_BOOK_SHARDS` from `src/constants.py` after removing every import and usage. There is no replacement count constant or hardcoded shard-zero lookup.

## Order book service naming

Rename `application/orderbooks/orderbookshard.py` to `application/orderbooks/main.py` and `OrderBookShard` to `OrderBookApplication`. Update the connection-handler type hints, factory arguments, internal `_shard` references, and documentation to use the application name.

Add a `main()` launcher that supplies the existing application configuration schema and calls `OrderBookApplication.run()`. Register `order-book-app = "application.orderbooks.main:main"` in `pyproject.toml`, and use that package name in the dedicated deployment component.

Retain `_order_books: dict[int, OrderBook]` and select each instrument using the incoming `order_book_id`. Instrument creation and request dispatch still operate per instrument inside the one service. No changes to matching, linked-list queues, or price-level storage are required.

Preserve `(order_book_id << 32) | sequence` for order and trade IDs. Independent per-instrument counters still need the order-book-ID prefix to avoid collisions, even in one process. Update comments that describe the prefix as a shard identifier; it identifies the instrument's book.

The existing instrument-creation handler reads an order-book-ID field from the admin request type that does not define it, and constructs `OnOrderBookCreated` although the current contract defines `OnInstrument`. Resolving that separate contract mismatch is required for a real instrument-creation integration test; do not mistake naming cleanup for a fix. Sharding removal itself requires no protobuf field or message-number changes.

## Tests and acceptance

Update the existing tests instead of keeping a one-shard abstraction in fixtures:

- Replace `_RecordingShardHandler` with `_RecordingOrderBookHandler` and register it without an index. Replace mock-server loops with a single order-book server and one endpoint configuration.
- Replace modulo and per-shard filtering tests with single-handler registration and response correlation using the shared handler.
- Submit requests for at least two distinct instruments with different order-book IDs. Assert they reach the same handler with their respective IDs intact and their matching state remains isolated in the service.
- Verify startup attempts exactly one outbound connection and reads `connectTo.order_book`; missing configuration and connection failure must fail clearly.
- Preserve FIFO forwarding, authentication, permission, unknown-instrument, successful insert, and response-field coverage.
- Use two clients with the same original request ID, return responses in reverse order, and verify recipient isolation and restored IDs. Keep cancellation response order-ID assertions when cancellation is implemented.
- Keep backend outage, reconnection, handler replacement, and connection-identity tests outside this work. Test client disconnect cleanup through the established shared handler instead.
- Run the cancellation plan's ownership, partial/full fill, late-insert, user-wide cancel-on-disconnect, and duplicate-response cases through the single connection when that feature is implemented. Remove tests for routing to a nonzero shard or surviving traffic on a different shard.
- Verify the renamed order-book module imports, its console entry point resolves, and deployment and application configuration pass their schemas. No removed module path or order-book shard-count import should remain in runtime code or tests.

Search runtime code, tests, active configuration, and comments for `NUM_ORDER_BOOK_SHARDS`, `shard_index`, `get_shard_index`, `register_shard_handler`, `shard_handlers`, `get_pending_requests_for_shard`, `OrderBookShard`, and `order_book_0`. Remove those dependencies; migration documentation may name the old identifiers to explain their replacements.

## Implementation order

1. Refactor the shared handler reference, remove shard-index pending state, and update associated unit tests without adding backend identity fields.
2. Update client forwarding, order-book response handling, factory construction, and integration fixtures together. Remove obsolete per-shard references from the required backend disconnect callback without adding recovery behavior.
3. Replace startup/configuration routing and remove the unused order-book count constant.
4. Rename and wire the order-book application, then update affected documentation and deployment references.
5. Run the focused execution and service tests, validate configuration, then run the full suite. Address the existing instrument-creation contract mismatch before claiming the complete startup-to-trading flow passes.
6. Implement the revised cancellation plan on this single-service baseline.
