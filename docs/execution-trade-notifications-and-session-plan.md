# Execution trade notifications and session validation plan

Implement private `EXEC_ON_TRADE` delivery and client session/protocol rejection rules. Use the current single, long-lived order-book connection and existing protobuf contracts. This is a plan; runtime changes remain implementation work.

The deployment configuration now includes Execution, connects it to `order_book`, and enables the Execution test suite. No further Execution deployment or schema changes are needed for these two features under the existing working test-environment setup.

## Scope and decisions

- Deliver each order's trade notifications to the authenticated client connection that submitted that order. Do not broadcast to unrelated clients or redirect an old connection's notifications to a new connection for the same username. Multiple orders from the same connection can each receive their side of the same trade.
- Keep trade delivery routing separate from `live_orders`. A fully filled order still needs its trade notifications even though it has no resting quantity.
- Assume exactly one `OnTrade` event per trade on the long-lived order-book connection; no notified-trade history is required. Keep fill accounting separate from notification delivery: an immediate fill already included in the insert response still requires an `EXEC_ON_TRADE` notification. See `remove-trade-route-notified-ids-plan.md` for the removal steps.
- Reject a second login with a correlated login error and close that client without changing its existing identity. Close clients that send unsupported message types.
- Require `Service.EXECUTION` at successful login and retain the existing insert/cancel permission checks. Leave the shared `Authenticator` generic: it can validate credentials for users without Execution permission; the Execution handler decides access to its service.
- Include closed-client guards, safe queue termination, and reply detachment needed for these features. Do not implement automatic cancellation on client disconnect, backend replacement/recovery, TCP frame buffering, or general write backpressure in this work.

## Shared state changes

In `src/execution/component.py`, add a reverse instrument lookup, `order_book_id -> instrument_symbol`, alongside the existing symbol lookup. Update both only when an announcement is accepted, and leave both consistent when duplicates are ignored.

Add `order_routes`, keyed by `(order_book_id, order_id)`, with a small routing record:

| Field | Purpose |
| --- | --- |
| Username | Preserve the authenticated submitting user. |
| Optional submitting client handler | Deliver privately while that exact client connection remains open. |
| Immediate trade IDs still awaiting notification | Keep routing for immediate fills until their events have been handled. |
| Terminal flag | Retire routing after a full fill or cancellation once immediate notifications are complete. |

The dictionary key supplies the book ID and order ID; do not duplicate those fields unless an existing interface needs them. No backend connection identity, generation counter, or username-wide client broadcast registry is needed.

On every successful insert response, create routing before attempting client delivery, including for a completely filled insert. Capture the submitting username and client handler from the pending request, and seed awaiting-notification IDs from `response.trade_ids`. Set the terminal flag if the insert has no resting remainder.

This relies on the existing order-book sequence: send the insert response, broadcast `OnOrderInserted`, then broadcast each `OnTrade` on the same connection. Preserve that sequence and cover it in a handler integration test; no pre-acknowledgement trade buffer is needed under this contract.

Continue initializing `live_orders` only for a positive resting remainder, and continue seeding its applied trade IDs to prevent double-counting immediate fills. Failure responses create neither live orders nor trade routes. Do not reconstruct or reset local routes from redundant `OnOrderInserted` broadcasts.

## Trade notification flow

In `ExecutionOrderBookHandler._handle_on_trade()`:

1. Parse the order-book event and resolve its instrument symbol using the reverse mapping. A missing symbol is an unexpected backend-state error: log and skip notification delivery without raising into the backend loop or fabricating a symbol. Keep quantity accounting independent of that lookup failure.
2. Capture the buy-order and sell-order routes before updating ownership. A full fill may remove a live order during the update.
3. Apply the existing quantity update to each tracked order. Keep its current per-order accounting deduplication.
4. Process each routed side independently without a notification-history check. Being present in `LiveOrder.applied_trade_ids` does not suppress notification delivery, and absence from the immediate awaiting set does not suppress a later fill.
5. Build the client notification using the mapping below.
6. Attempt delivery only to the route's still-open submitting connection. Handle a client's delivery failure independently so it cannot prevent delivery to the other side or propagate into the order-book event loop. Mark that client closed/detach its routes through the common client-close path. Do not retry an uncertain write or promise delivery to a disconnected client.
7. Mark that trade as handled for that order and remove it from the immediate awaiting-notification set. Closed recipients are skipped rather than redirected to another session.
8. Mark a route terminal when its live order has been fully filled or cancelled. After processing this event's delivery, remove terminal routes whose awaiting-notification set is empty. Keep routes for remaining resting quantity.

| Execution notification field | Value |
| --- | --- |
| `trade_id` | Order-book event's trade ID. |
| `instrument_symbol` | Symbol resolved from the event's book ID. |
| `timestamp` | Event timestamp, unchanged. |
| `order_id` | Buy order ID for the buy recipient; sell order ID for the sell recipient. |
| `side` | `BUY` or `SELL` for that recipient's order. |
| `price` | Event execution price. |
| `quantity` | This event's fill quantity, not the submitted quantity or remaining quantity. |
| `is_aggressive` | Whether the recipient's side equals `event.aggressor_side`. |

Use `common_pb2.MessageType.EXEC_ON_TRADE` and `execution_pb2.OnTrade`. These already exist; no schema change is needed.

For example, Alice has a resting sell for 10 units at 100 and Bob buys 6 units at a limit of 101. A match at 100 produces two private notifications: Alice receives her sell order ID, quantity 6, and `is_aggressive=False`; Bob receives his buy order ID, quantity 6, and `is_aggressive=True`. Alice retains a live remainder of 4. Bob has no live order but still receives his notification through the separate route.

## Routing lifetime and client delivery

After a full-fill event, capture and use routing before retiring it. For a fully filled incoming order, retain its terminal route until all trade IDs listed in its insert response have been handled. This supports one insert matching several resting orders and generating several events.

On successful cancellation or `OnOrderCancelled`, mark the corresponding route terminal and remove it once no immediate notifications remain. Event/response ordering and duplicate cancellation notifications must remain idempotent. Do not consume pending cancel-response correlation merely because a cancellation event arrives.

The single backend connection preserves event order and delivers exactly one `OnTrade` per trade. No notified-trade history is needed. Deliver separately for both participating orders, including when they belong to the same user or connection.

Change pending reply handling so a disconnected client can be detached without deleting the operation. `PendingRequest.client_connection` becomes optional; keep the captured username, original request ID, and operation context. A late successful insert can still initialize its accounting and routing with no client recipient. It must not prevent the connected counterparty from receiving trade notifications.

Both insert and cancellation response handlers must update state and consume correlation even when the reply connection is absent, but skip client delivery. This is necessary reply/routing bookkeeping for trade delivery; it does not submit cancellation requests on disconnect or add `cancel_on_ack` in this work.

## Client session and protocol rules

In `src/execution/client_handler.py`, add a closed flag and one idempotent client-close path. It marks the client closed, clears unforwarded requests, detaches pending reply destinations and order routes, and invokes transport close at most once. `on_disconnect()` performs the same bookkeeping without recursively requesting another transport close.

Guard `handle_message()` against a closed client. Drain the queue only while open, and dequeue each request before dispatch or guard the post-dispatch pop. Closing from inside a login rejection or send failure must not cause a second pop or dispatch later queued requests.

Apply login handling in this order:

1. Parse `LoginRequest` so the response can preserve its request ID.
2. If already logged in, return `LoginResponse` with a nonempty already-logged-in error, then close through the guarded close path. Do not call the authenticator again or overwrite the original username/services.
3. Authenticate using `Role.CLIENT`. On invalid credentials, preserve the existing correlated error behavior and close safely.
4. If authenticated but missing `Service.EXECUTION`, return a correlated login error and close without establishing a session.
5. Otherwise store the identity and services once and return a successful login response.

Retain the insert/cancel authentication and permission checks. A supported insert before login continues to receive its existing not-authenticated error; it is not an unknown-message case.

For client messages outside the allowed request types (`AUTH_LOGIN_REQUEST`, `EXEC_INSERT_ORDER_REQUEST`, `EXEC_CANCEL_ORDER_REQUEST`), close the offending client and stop its queue. There is no generic response type to invent for an unknown message.

Apply this unknown-message rule to incoming client traffic only. Do not close the long-lived order-book connection merely because it broadcasts an event Execution intentionally does not use, such as redundant `OnOrderInserted` messages.

## Files and implementation order

| File | Work |
| --- | --- |
| `src/execution/component.py` | Add reverse instrument lookup, trade routes, route lifecycle, and client detachment. Make pending reply connections optional. |
| `src/execution/order_book_handler.py` | Register routes from all successful inserts, build/deliver both trade sides, maintain route lifetime on terminal outcomes, and guard detached client replies. |
| `src/execution/client_handler.py` | Add closed-client/queue guards, guarded close bookkeeping, duplicate-login rejection, login service authorization, and unknown-client-message disconnection. |
| `tests/execution/test_component.py` | Verify mapping consistency, route lifetime, and retained operation context after client detachment. Replace pending-deletion expectations. |
| `tests/execution/test_integration.py` | Exercise notification bytes and session rules with real client/order-book handlers and connected socket pairs. |

Implement the route data model and client-detachment/closed guards first. Then wire successful inserts and trade/cancel events, add the login/protocol rules, and run focused tests followed by the existing execution tests. General transport exception isolation, fragmented-frame handling, and buffered writes remain separate work.

## Validation cases

### Private trade notifications

- Resting seller and aggressive buyer each receive exactly their own order's notification with correct side, price, quantity, timestamp, symbol, trade ID, and aggressor flag. An unrelated client receives nothing.
- Repeat with an aggressive seller to exercise both aggressor-side values, including valid `BUY=0`.
- A completely filled incoming order still receives a notification despite having no live entry.
- A partial fill delivers the individual fill quantity and leaves the exact remaining live quantity.
- One insertion matching several resting orders produces one notification per fill for each participating order.
- Immediate-fill trade IDs prevent duplicate quantity subtraction but do not suppress the first notification.
- A later fill still produces a notification after the immediate awaiting set has emptied. Quantity accounting continues to prevent reapplying immediate fills reported by the insert response.
- Two sides submitted through the same username/connection produce two order-specific notifications.
- Different connections for the same username receive notifications only for orders they submitted. A later connection does not inherit a closed connection's delivery route.
- A client disconnected before its insert acknowledgement or trade event receives no writes; the connected counterparty still receives its notification.
- Failure while sending to one recipient does not stop the other recipient's notification or the order-book event handler.
- Full fills and cancellations retire terminal routes after their outstanding immediate events are handled. Partial fills retain routes. Rejected inserts create no route.

### Session and protocol rules

- Valid credentials with Execution permission succeed, including Execution-only and multi-service users.
- Invalid username, wrong password, no purchased services, and services excluding Execution return correlated login errors and close safely. Keep the generic authenticator's existing credential tests unchanged.
- A second login, with either the same or a different username, is rejected; original identity/services are not overwritten and authentication is not repeated.
- Unknown message types close only the client that sent them. Its later queued requests are not forwarded, and another client remains usable.
- Failed-login delivery and repeated close callbacks do not invoke transport close twice or cause an empty-queue pop.
- Closed clients cannot enqueue new requests, receive late responses, or receive notifications through a new session accidentally.
- Existing insertion, explicit cancellation, ownership, and request-correlation tests remain valid after reply detachment and route lifecycle changes.

Use handler-level connected-socket tests with complete frames under the current transport assumptions. Map the notification cases to the matching, partial-fill, both-side delivery, and sender-disconnect system tests, and the session cases to repeated-login, unknown-message, and service-subscription tests. Full transport robustness is not implied by these focused checks.

## Startup checklist status

The previous startup checklist is satisfied for Execution in the deployment-derived test configuration:

- `components` contains `execution` with `packageName="execution-app"`, protocol `execution`, and authentication enabled.
- `execution-app = "execution.main:main"` is registered in `pyproject.toml`.
- Execution listens on a separate endpoint and uses `connectTo.order_book`, matching the existing component name and endpoint.
- `systemTests` includes `execution`.
- Both services use `ORDER_BOOK_ON_INSTRUMENT_CREATED` and the `OnInstrument` payload.

Assuming the existing Admin and Order Book launchers work in the testing environment as reported, item 6 does not require further Execution deployment or schema work. The standalone `src/execution/execution_config.json` still uses `order_book_0` and different local ports; align it only if it will be used directly. The test runner's deployment-derived `-c` configuration does not use that stale standalone entry.
