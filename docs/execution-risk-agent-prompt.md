# Implement validated risk limits inside Execution

Implement the following risk mechanism against the supplied starting Execution files, including maker-first trade notifications and cancellation on client disconnect. These instructions describe the base implementation plus incremental fixes, which passed 203 tests and 12 subtests, including real TCP checks. The external risk system-test bodies were not available, so this is not a claim that its 58 named tests were executed.

If the accompanying `execution-risk-changes.patch` is supplied and the starting files match, it contains the exact source, configuration and test changes. Otherwise implement the details below and reproduce the validation. Preserve unrelated destination edits. Read the existing `proto/README.md`, `proto/risk_limits.proto`, authentication/connection interfaces, and Execution files first.

## Scope and invariants

Expose `execution` and `risk_limits` from the existing `execution-app`, using one public port and its one long-lived order-book connection. Exactly one `OnTrade` is received per trade. Retain the existing `TradeRoute` without `notified_ids`, private notifications, pending correlation, and username ownership. Disconnecting any authenticated connection cancels that username's existing orders across instruments and connections, plus remainders of its already-pending inserts. New inserts submitted after cleanup are not marked for cancellation. Do not implement sharding, backend reconnection, snapshots, or new protobuf messages.

All connections for a username share one manager. Enforce:

```text
effective exposure = acknowledged live remainders + pending insert reservations
```

Check and reserve full submitted quantity and limit-price amount before sending an insert. A second insert must see the first reservation before its acknowledgement. Pending cancellations do not create free capacity. Only an authoritative fill, successful cancellation or definitive insert rejection reduces outstanding exposure.

Apply these agreed policies:

- Zero/unconfigured caps are disabled; negative/nonfinite values are invalid.
- Amount is `limit price * quantity`, with no instrument multiplier. BUY and SELL quantities are summed positively, not netted.
- Decoded, authenticated and Execution-authorized insert/cancel attempts admitted by the message-rate check count, including later local/risk rejections. Attempts rejected by the message-rate check do not count. Login, Risk Get/Set, unauthorized requests, malformed protobuf payloads and internal disconnect cancellations do not count.
- Instrument quantity/amount flow counts original submitted inserts admitted and forwarded, including immediate fills and later book rejections. Local/risk rejections do not count. Cancels neither consume nor refund instrument flow.
- A backend insert rejection refunds outstanding reservation, not rolling history. An unsuccessful cancel does not refund its message attempt.
- Active windows are `(now - window, now]`; expire entries exactly at the old boundary. A total equal to the cap passes.
- Preserve rolling history when only a positive cap changes and its window is unchanged. Reset only the affected metric when its window changes or it is enabled/disabled.
- Lowered caps affect future admissions, not already-forwarded orders or reservations. Do not cancel existing orders.
- A Set replaces the entire addressed configuration. Setting one instrument preserves other instruments and user-level settings.
- GetUser returns `User risk limits are not set` when user configuration is absent; internal risk checks still use disabled defaults. Explicitly configured zero settings are valid. GetInstrument returns only that user's explicitly configured symbol map. Reject a setter for an empty/unknown symbol. Keep loaded settings dormant if their symbol has not yet been announced.
- Persist configuration only. Process-local exposure/windows reset with the existing exchange reset model.

## Add risk_manager.py

Keep this module independent of protobuf and sockets. Use standard-library dataclasses, deques, Decimal, math and time.

Constants: `AMOUNT_SCALE=10_000`, `MAX_PRICE_UNITS=10**15`, signed int32/int64 maxima matching the wire schema.

Define:

- Frozen `RollingLimit(limit=0, window_in_seconds=0)`: nonnegative int32 fields; a positive cap requires a positive window.
- Frozen `UserLimits(max_outstanding_quantity=0, message_rate_rolling_limit=RollingLimit())`: nonnegative int64 quantity.
- Frozen `InstrumentLimits(max_outstanding_quantity=0, max_outstanding_amount_units=0, order_quantity_rolling_limit=RollingLimit(), order_amount_rolling_limit=RollingLimit())`: exact nonnegative amount units and valid nested limits. Its amount must remain representable as a finite wire double.
- `WindowMetric`: a deque of timestamp/value entries and an integer total. Expire individual entries and subtract their values. `append()` adds a contribution and returns `None`.
- `Exposure(quantity=0, amount_units=0)` for aggregate usage.
- `RiskRejected(ValueError)` for ordinary cap rejection.

Conversion helpers:

- `amount_to_units(value) -> int`: reject negative/nonfinite values, convert `Decimal(str(value))` to four-decimal integer units using half-even rounding. Use sufficient decimal precision for finite large values. Never accumulate float sums.
- `price_to_units(price) -> int`: require finite positive representable price, use `round(price * AMOUNT_SCALE)` consistently with the existing book, reject zero after normalization and values above `MAX_PRICE_UNITS`.
- `order_amount_rolling_limit.limit` is an **int32 whole-currency cap**, not a double. Multiply it by `AMOUNT_SCALE` for comparison. Only `max_outstanding_amount` is a wire double.

Implement `RiskManager(user_limits=None, instrument_limits=None, clock=time.monotonic_ns)` with maps for configuration, message windows by username, independent quantity/amount windows by `(username,symbol)`, user outstanding quantity, and instrument `Exposure` counters. Track outstanding counters even when every cap is disabled.

Public behavior:

- `get_user_limits(username)` returns configured immutable settings or defaults; `get_instrument_limits(username)` returns a fresh symbol map for that user.
- `set_user_limits(username, limits)` and `set_instrument_limits(username, symbol, limits)` replace configuration and reset only the affected window epochs. These domain methods are called after persistence by network setters.
- `check_message_attempt(username, now_ns=None) -> str | None`: for an active cap, prune, return the rate error without appending if the total is already at the cap, otherwise append the admitted attempt and return success. Disabled metrics need no history.
- `check_and_reserve_insert(username, symbol, quantity, price_units, now_ns=None) -> None`: validate, expire flow windows, evaluate user quantity, instrument quantity/amount and both instrument rolling caps. Raise `RiskRejected` if any cap fails. Only after all pass, charge outstanding counters and append active flow entries synchronously with no yield. Failed admission must leave no new reservation/flow entries. Do not create or return a rollback token.
- `add_outstanding(...)` charges a live remainder or reservation. `release_outstanding(...)` reduces user/instrument quantity and exact amount. Raise an internal accounting error on underflow rather than clamping a broken counter to zero.
- `exposure_for(username,symbol)` returns a copy of usage.

## Add risk_limit_store.py and schema

Implement `RiskLimitStore(data_file_path)` with `load_all()` returning user and `(username,symbol)` limit dictionaries and `save(user_limits,instrument_limits)` persisting a complete candidate.

Store this optional root object in the existing supplied data file:

```json
{
  "users": ["existing user records remain unchanged"],
  "risk_limits": {
    "version": 1,
    "amount_scale": 10000,
    "users": {
      "alice": {
        "user_limits": {
          "max_outstanding_quantity": 100,
          "message_rate_rolling_limit": {"limit": 5, "window_in_seconds": 10}
        },
        "instruments": {
          "AAPL": {
            "max_outstanding_quantity": 50,
            "max_outstanding_amount_units": 3000,
            "order_quantity_rolling_limit": {"limit": 20, "window_in_seconds": 5},
            "order_amount_rolling_limit": {"limit": 2, "window_in_seconds": 60}
          }
        }
      }
    }
  }
}
```

The example's outer `users` value is descriptive; preserve the actual existing credential records. The instrument amount `3000` means `0.3`; its rolling amount cap `2` means two whole currency units. Do not confuse those representations.

On load, a missing root risk property gives disabled defaults. Present null, malformed structure, unsupported version/scale or invalid values must fail validation, not silently disable risk. For instrument-only usernames, omit the stored `user_limits` key and leave that user out of the loaded user-limit dictionary. Keep `instruments` required and validate `user_limits` whenever present. Existing records containing `user_limits`, including zeros, remain configured. Do not require persisted symbols to be announced yet.

On save, reread the existing document and preserve credentials and all unrelated root data. Write a same-directory temporary JSON file with no NaNs, flush/fsync it, then `os.replace`. Always remove any leftover temporary file on failure. Raise the failure to the caller; do not mutate manager configuration/history before the write succeeds.

Extend `src/application/data_file_schema.json` with optional root `risk_limits`, version/scale constants, per-user state, int64 quantity caps, int32 rolling values, positive windows for active limits, and integer stored amount units. Preserve the existing strict user-record schema and permissive root extensions.

## Modify component.py

Use `ExecutionComponent(risk_manager=None, risk_limit_store=None)`. Always construct a default disabled manager when none is injected; the store can be absent in non-persistent tests, but setters must reject unavailable persistence.

Add required `limit_price_units: int` to both `INSERT` and `LiveOrder`. Place it before default-valued fields in `LiveOrder`. Add `cancel_on_ack: bool = False` to `INSERT`. Existing `CANCEL`, pending request IDs/username/reply destination, instrument maps and routes keep their roles. Allow `register_pending_request()` to receive an optional client connection for internal cancellations.

Add `cancel_orders_for_user(username)`: scan pending requests once, marking this username's `INSERT` contexts `cancel_on_ack=True` and collecting its existing pending cancellation keys. Snapshot `user_to_orders[username]`; for each key without a pending cancellation, call the active book handler's `cancel_order_on_disconnect()`. This includes orders and pending inserts from other connections of the same username, while other usernames are unaffected. If no backend handler exists, log unavailable cancellation without deleting order state; backend recovery remains out of scope.

Extend `record_insert_as_live(..., remaining_quantity, limit_price_units, applied_trade_ids=None)`. Require positive quantity/price and a known instrument; reject an already-recorded order key. Charge the actual live remainder through the manager and record ownership/price/applied IDs.

Centralize releases:

- In `update_live_order_on_trade()`, first find the live record and check seeded/applied trade IDs. A seeded immediate fill causes no additional risk or quantity adjustment.
- For a newly applied partial fill, release exactly that quantity using the live owner's stored limit price and update remaining quantity synchronously.
- For a final fill, use unified removal while the original remainder is still present. Do not decrement to zero and lose metadata before release, or release the same fill twice.
- In `_remove_live_order()`, return if absent; capture the record, release its remaining quantity/amount, then remove both ownership indexes. Use the record's username as authoritative.
- Keep `cancel_live_order()` calling unified removal when a live record exists, then mark its route terminal and retire it if no immediate events remain awaited. Successful cancel responses and cancellation events both call it, so either ordering releases and retires once. An event without a request ID must not consume pending correlation.

Do not release risk after calling a method that may have deleted the live record. Do not blindly release `OnTrade.quantity` when the insert response already reconciled that fill.

## Modify order_book_handler.py

For an insert acknowledgement:

1. Pop pending correlation once; ignore unknown/duplicate IDs.
2. Verify its context is `INSERT`, resolve its symbol, and validate successful remainder `R = Q - traded_quantity` is in `[0,Q]`.
3. Release the full reserved `Q` at the stored submitted price.
4. On success with `R>0`, call `record_insert_as_live()` to charge/store `R`, seeding immediate trade IDs from the response. On failure record nothing. This entire replacement runs synchronously before delivery, so the net change is `-Q+R`, never a double charge.
5. On success with a non-None pending reply destination, create the trade route, including terminal routes for fully filled orders. Skip route creation entirely for detached late responses; ownership and risk accounting still run normally.
6. If `context.cancel_on_ack` and `R>0`, call `cancel_order_on_disconnect()` after recording live ownership and any connected recipient's route. Rejected or fully filled inserts need no cancellation. A reconnect must not undo the saved flag.
7. Restore the original request ID and attempt client delivery only if its pending reply destination is present.

Do not refund instrument rolling history on backend rejection. Keep cancel responses/events using the unified component removal; do not add separate risk releases in both handlers. Rely on component quantity transitions to release exposure. Preserve disconnected late-result processing and the exactly-once event assumption.

Add `cancel_order_on_disconnect(order_book_id, order_id)`: ignore an already-absent live order, prepare an existing order-book `CancelOrderRequest`, allocate an internal request ID, register `PendingRequest(None, 0, live_order.username, CANCEL(...))`, and forward. The callers deduplicate pending cancellations or are settling a newly acknowledged order. These internal operations bypass client message-rate accounting and keep outstanding exposure until an authoritative result. Log rejection when a cancellation response has no client recipient; retain live state/risk on failure. `_close_client_for_trade_failure()` must delegate to the client handler's `_close_client()` so it schedules the same cleanup.

After accounting for both orders, send private trade notifications to the maker first, then the taker. The taker is the side identified by `event.aggressor_side`; the maker is the opposite side. Build buy/sell notification tuples and reverse their order when the aggressor is BUY, giving SELL then BUY for a buy taker and BUY then SELL for a sell taker. Use the same order when both orders share one connection. Keep `is_aggressive` accurate, handle each recipient's failure independently, consume awaited IDs regardless of delivery outcome, and retire terminal routes as before. This specifies Execution's send order across sockets.

## Modify client_handler.py

Import risk models, conversion helpers and `risk_limits_pb2`. Add dispatch and malformed-response mapping for the four existing message pairs:

| Request enum | Request/response classes | Response enum |
| --- | --- | --- |
| 60 | `GetUserRiskLimitsRequest/Response` | 61 |
| 62 | `SetUserRiskLimitsRequest/Response` | 63 |
| 64 | `GetInstrumentRiskLimitsRequest/Response` | 65 |
| 66 | `SetInstrumentRiskLimitsRequest/Response` | 67 |

The local implementation uses `_RISK_REQUESTS`, `_handle_risk_request()`, `_rolling_from_proto()`, `_user_limits_to_proto()` and `_instrument_limits_to_proto()` to avoid duplicating handler mechanics.

Login accepts valid credentials if either Execution or Risk Limits is purchased. Preserve failed/repeated-login closure behavior. Every insert/cancel still requires `Service.EXECUTION`; each of the four Risk operations explicitly requires authentication and `Service.RISK_LIMITS`. An Execution-only user can trade but cannot Get/Set limits; a Risk-only user can manage limits but cannot trade.

Insertion sequence:

1. Decode, authenticate and authorize.
2. Take one manager clock reading and charge/check the user message attempt. Return a correlated typed rejection if rate exceeded.
3. Resolve symbol/backend and validate positive quantity, valid side and representable price. Normalize price; use the normalized price on the forwarded request too.
4. Prepare internal ID, context and wire objects. Call `check_and_reserve_insert()`; return a correlated rejection on `RiskRejected`.
5. Register pending context after successful risk admission and before forwarding. Registration is a synchronous in-memory operation. Do not add special registration-failure recovery or an admission rollback object; unexpected internal failures use the existing error handling.
6. Forward. If a write may have happened, do not free exposure based on uncertainty; keep the existing long-lived backend assumption.

Cancellation sequence: decode/authenticate/authorize, charge/check user message rate, then existing symbol/ownership/backend checks and pending forwarding. Rate rejection echoes original request ID and order ID. Never free exposure when sending the cancellation.

Risk Get/Set sequence: decode first to preserve request ID, check permission, validate and prepare candidate domain values. A settings submessage must be present (`HasField` on the nested message), but a present all-zero message is valid. Never test scalar presence or reject a zero settings message because its fields/byte size are empty. Instrument setters require a currently known nonempty symbol.

GetUser checks actual user configuration; when absent, it returns `User risk limits are not set` with the original request ID and no populated settings field. For configured users it copies settings into `user_risk_limits`, omitting its nested rolling field when both rolling values are zero; canonical all-zero defaults equal an empty `UserRiskLimits`, while a disabled rate with a nonzero window retains that window; GetInstrument copies only the authenticated user's configured symbol map. Set copies the manager dictionaries into a candidate, persists them, then applies the manager setter/epoch changes. Return expected ValueError/OSError failures with the original request ID. A malformed protobuf uses the matching Risk response with ID zero and a nonempty error through the existing outer rejection policy. Keep the connection open on malformed supported payloads if sending succeeds.

No unsolicited settings broadcasts exist. Shared state makes changes visible to other sessions on their next operation. Make `_perform_cleanup()` idempotent: return if already closed; otherwise mark closed, detach only this connection's pending destinations and remove its notification routes, clear its queue, and call `component.cancel_orders_for_user(self.username)` when authenticated. Preserve `_close_client()`'s at-most-once transport callback and `on_disconnect()`'s local-only close behavior. All close paths, including trade delivery failure, use this cleanup. Pending reservations and live orders remain charged until authoritative results; automatic cleanup neither consumes user message rate nor refunds rolling history.

Replace `detach_client_from_routes()` with `remove_routes_for_client(client_connection) -> int`. Snapshot keys whose recipient is that exact connection, clear each route's `client_connection` before deleting it from `order_routes`, and return the count. Clearing first invalidates references already captured by an OnTrade handler, especially when maker and taker share a connection and maker delivery fails. Remove routes regardless of remaining quantity or awaited trade IDs; connected recipients' routes remain. Trade quantity/risk accounting runs before checking routes, so missing routes only skip notifications. Cancellation and terminal-retirement helpers tolerate absent routes. Update existing component/integration assertions that expected detached routes to remain.

## Startup and deployment

In `main.py`, construct/load the store from `dataFilePath`, construct the manager with loaded dictionaries, and inject both into the component before backend connection/listening. Keep the generic Authenticator unchanged.

Advertise `["execution", "risk_limits"]` on the existing execution component in `deployment_config.json`, and add `risk_limits` to `systemTests`. Preserve the uploaded deployment's `info` component and `info` test entry, plus all existing ports, backend connections and entry points. No protocol definitions or production dependencies change. The local workspace ignores `.codex/risk-implementation/` so snapshots/downloaded dependencies are not shipped.

## Tests and verification

Update existing component fixtures: required insert contexts now include a normalized price; direct live-order fixtures must register a real instrument and supply a price so exposure release is meaningful. Preserve their existing assertions.

Add focused files equivalent to the validated local tests:

- `test_risk_manager.py`: 30 cases covering normalization, invalid limits, both scopes, disabled caps later enabled, pending reservations, exclusion of rate-rejected attempts, partial/full expiry, independent quantity/amount windows, flow without refund, epoch changes, repeated fractional releases and seeded immediate fills.
- `test_risk_limit_store.py`: 16 cases covering defaults, exact multi-user/symbol round trips, preservation, atomic replacement failure, invalid/null/versioned data, isolation and schema validation.
- `test_risk_integration.py`: 68 handler/socket-pair cases covering all four permissions, Risk-only access, Get/Set/defaults, all-zero settings, shared sessions/no broadcasts, pending bursts, reconciliation/rejections, cancellation still charged while pending, both cancel-event orderings, message counting, disconnects, persistence rollback, risk rejection without pending context or flow charges, same/different-user trades, malformed requests, wire amount units and aggregate live-plus-pending invariants. Six cases verify maker-first sends. Sixteen additional cases verify disconnect cancellation across connections/instruments, repeated/recursive close, rate-limit bypass, late insert outcomes across reconnect, existing-cancel reuse, fill/cancel races, failed cancellation retaining exposure, and trade delivery failure triggering cleanup. Three further cases cover captured shared-connection routes on failure and multiple counterparty notifications after route removal. Existing cases also verify late responses never recreate disconnected routes and accounting survives their absence. Nine additional cases cover canonical user defaults, preserved configured values, persistence reload, and gradual message-rate recovery after denied probes across shared-user connections.
- `test_risk_tcp.py`: five subprocess checks using actual Execution startup, real TCP/selector connections and the existing matching engine: fractional fill/cancel cycles, corrupt payload/rapid disconnect/unknown messages/config survival, pipelined insert budgets, and actual resting-order removal/capacity restoration after socket and unknown-message closes.
- `risk_process_fixture.py`: seed one known instrument into the unchanged OrderBookShard before running it for those TCP checks. This avoids coupling risk validation to Admin bootstrap. It does not replace matching or order handlers with mocks.

The local checkout's order-book Admin bootstrap references `request.order_book_id` although its `admin.proto` request lacks that field. This pre-existing issue was left unchanged; the TCP fixture seeds an instrument, and does not validate Admin creation. Keep unrelated book/transport production code unchanged unless the destination separately requires its own fix.

Generate actual protobuf bindings with the project's `bash build_proto.sh` when protoc/plugins are available. Locally, `python -m grpc_tools.protoc -Iproto --python_out=src/proto proto/*.proto` was used via an explicit Python file list, followed by the same relative-import rewrite as `build_proto.sh`. Generated files are ignored artifacts, not source changes.

Run `pytest tests -q` with `src` on Python's import path and project dependencies installed. The local full result was **203 passed, 12 subtests passed**. There are 119 new risk/execution cases plus the existing 84 tests. Do not substitute mock protobuf modules or claim the external 58 named system tests ran. Use any destination-provided system assertions to validate their exact defaults/permission checks as well.

`execution-risk-changes.patch` is cumulative from the uploaded pre-risk files, with the destination's additional info deployment preserved. It was checked and applied using plain `git apply`, with all seven added files initially absent, then passed 186 tests and 12 subtests in the resulting copy. `execution-disconnect-cancellation.patch` contains the seven runtime/test files changed since the preceding 165-test implementation, including immediate route removal, for destinations already containing risk and maker-first notifications. The original patches remain unchanged. To upgrade the already-applied cumulative implementation to the current fixed version, apply only `execution-risk-system-test-fixes.patch`; it modifies four existing files and adds no files. Then apply `execution-risk-unset-user-limits.patch` to implement the clarified missing-user error and preserve configuration absence across persistence. That patch modifies six existing handler/store/schema/test files. For a fresh deployment, apply the cumulative patch, the system-test-fixes patch, and finally the unset-user-limits patch, in that order. For a repository already containing the first two, apply only the unset-user-limits patch.

Deliver a file-by-file summary, test commands/results and any destination-specific limitation. Preserve the primary invariants: no pre-acknowledgement over-admission, no provisional cancellation credit, exact units, no double release, no reconnect reset and no unauthorized Risk access.
