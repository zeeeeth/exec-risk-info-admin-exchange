# Execution risk implementation plan

Implement the `risk_limits` protocol and pre-trade risk checks inside the existing Execution service. Keep the single order-book connection and the existing ownership, request correlation and private trade notification model. Share risk state by authenticated username across all that user's connections.

## Work sequence and change tracking

The implemented follow-up in `execution-risk-system-test-fixes-plan.md` addresses two reported system-test failures. It provides canonical default protobuf serialization and excludes attempts rejected by the message-rate check from history. Its incremental `execution-risk-system-test-fixes.patch` follows the already-applied cumulative patch; the previous patches remain unchanged. That fixed implementation passed 195 local tests and 12 subtests. The later `execution-risk-unset-user-limits.patch` implements the clarified missing-user error, including persistence/schema support, and passed 203 local tests and 12 subtests. It follows the previous incremental patch; earlier patch files remain unchanged.

The local implementation and available validation are complete. The change record and agent prompt describe the actual implementation; the design and required invariants are retained below. The work sequence is:

1. Refine this plan against the exact current files and agreed policies.
2. Implement the refined plan locally and add the relevant tests. Preserve existing Execution behavior outside the risk integration.
3. Use failures and accounting assertions to identify problems in the plan, fix them, and record the actual decisions and changes.
4. Once implementation and available validation are complete, write a separate implementation prompt for the other environment. Describe the final verified changes, not an assumed implementation. Include any checks that could not be run and their prerequisites.

Track work in `docs/execution-risk-implementation-record.md`. The immutable source baseline is `.codex/risk-implementation/baseline/`, with hashes in its `manifest.json`. Compare actual source and test changes with that snapshot and keep unrelated/pre-existing edits separate. Do not overwrite the baseline or replace current user edits with baseline files.

The final handoff must cover supporting files outside `src/execution`, including protocol references, tests, the data-file schema and deployment advertisement. An Execution directory alone does not contain those interfaces or configuration changes.

## Contract requirements

`proto/README.md` requires risk checks before forwarding orders to the book, user and instrument limits, Get/Set operations, and persistence of configured limits. `proto/risk_limits.proto` defines six limits:

| Scope | Limit | Measurement |
| --- | --- | --- |
| User | `max_outstanding_quantity` | Gross remaining quantity across all instruments. |
| User | `message_rate_rolling_limit` | Number of insert/cancel messages in a rolling window. |
| User and instrument | `max_outstanding_quantity` | Gross remaining quantity for that instrument. |
| User and instrument | `max_outstanding_amount` | Remaining order amount for that instrument. |
| User and instrument | `order_quantity_rolling_limit` | Submitted order quantity in a rolling window. |
| User and instrument | `order_amount_rolling_limit` | Submitted order amount in a rolling window. |

Instrument limits are per user, not global limits on the instrument: the README describes how much a user may have resting, and the Get/Set messages operate on the authenticated user without a username parameter.

Implement all four requests and their matching responses, preserving client request IDs:

- `RISK_GET_USER_LIMITS_REQUEST` / `RISK_GET_USER_LIMITS_RESPONSE`.
- `RISK_SET_USER_LIMITS_REQUEST` / `RISK_SET_USER_LIMITS_RESPONSE`.
- `RISK_GET_INSTRUMENT_LIMITS_REQUEST` / `RISK_GET_INSTRUMENT_LIMITS_RESPONSE`.
- `RISK_SET_INSTRUMENT_LIMITS_REQUEST` / `RISK_SET_INSTRUMENT_LIMITS_RESPONSE`.

The root README permits one component to expose multiple protocols and permits persistence in the supplied `dataFilePath`. It separately requires service permissions. No new TCP service or protobuf message is needed.

## Agreed risk policies

The following policies are confirmed and define the implementation behavior where the supplied contract leaves details unspecified:

| Topic | Agreed behavior |
| --- | --- |
| Missing limits and zero values | Unconfigured or zero-valued limits are disabled. This preserves trading for existing users before configuration. Negative or nonfinite values are invalid. |
| Amount calculation | `limit_price * quantity`, in the instrument's quoted price units. Do not apply `Instrument.multiplier`. |
| Message counting | Count decoded, authenticated and Execution-authorized insert/cancel attempts admitted by the message-rate check, including those later rejected by validation or risk. Exclude rate-rejected attempts, login, Get/Set, malformed payloads, unauthorized operations and internal disconnect cancellations. |
| Instrument rolling flow | Count original submitted quantity/amount for inserts admitted and forwarded to the book, including immediately filled orders and subsequent book rejections. Risk/local rejections do not consume these instrument budgets. |
| Changing a rolling limit | Preserve history when only its positive limit changes and its window is unchanged. Changing its window or enabling/disabling it starts a new history epoch for that metric. Other metrics are unaffected. This is explicit reset behavior, not reconstruction of already-pruned history. |
| Lowering limits | Apply to future admissions immediately. Do not cancel existing orders or reset outstanding exposure. Cancellations remain subject only to the message-rate check. |
| Setter behavior | Replace the complete addressed user-level or instrument-level configuration. Do not interpret omitted proto3 scalar fields as a partial update. Setting one instrument preserves other instruments' settings. |
| In-flight insert admission | Add the full submitted quantity and amount to outstanding exposure before forwarding. Every subsequent request, including one from another connection for the same username, checks live orders plus these pending reservations. Reconcile on acceptance and release on a definitive insert rejection. |

## Other planned behavior

The following implementation choices and lifecycle consequences apply alongside the agreed policies above.

| Topic | Planned behavior |
| --- | --- |
| Outstanding exposure | Sum BUY and SELL quantities positively; do not net opposite orders or track filled positions as resting exposure. Include full pending insert reservations as required by the agreed admission policy. |
| Cancellation history | A cancellation counts toward message rate only. It does not add to or refund instrument rolling flow. Successful cancellation releases outstanding exposure. |
| Window boundary | Count events in `(now - window, now]`; an event exactly at the old boundary expires. Allow a prospective total equal to the limit. |
| Get defaults | GetUser returns `User risk limits are not set` before user-level configuration; explicitly configured zero limits return success. GetInstrument returns success with this user's configured symbol-to-limit map, empty when unset. Instrument-only persistence must not create user defaults. |
| Instrument setter | Require a nonempty, currently known symbol. Retain persisted settings for symbols not yet announced after startup; they apply when that symbol becomes available. |
| Restart | Persist limit configuration. Rolling history and order exposure remain process-local, consistent with the agreed exchange reset model; isolated Execution recovery against a still-running book is outside this work. |

Full-quantity reservations are deliberately conservative: Execution does not predict which part will immediately match. An otherwise marketable order can be rejected if its full possible resting exposure would exceed a limit.

## Data structures

Add one shared `RiskManager` to `ExecutionComponent`. Keep state keyed by username and, where needed, instrument symbol. Never key limits or windows by client connection; reconnecting or using another connection must not reset or bypass them.

Use deques for rolling history and counters for outstanding exposure:

| State | Structure |
| --- | --- |
| User-wide message window | `username -> deque[timestamp_ns]`. |
| Instrument quantity-flow window | `(username, symbol) -> deque[(timestamp_ns, quantity)]` plus a running quantity sum. |
| Instrument amount-flow window | `(username, symbol) -> deque[(timestamp_ns, amount_units)]` plus a running amount sum. |
| User outstanding budget | `username -> quantity`, including pending insert reservations and acknowledged live remainders. |
| Instrument outstanding budget | `(username, symbol) -> quantity and amount_units`, also including reservations. |
| Limit configuration | Per-user limits and `(username, symbol)` instrument limits, loaded from the persistent store. |

The proposed user deque is appropriate. For each user/instrument pair, recommend two flow deques because quantity and amount can have different window durations. A single shared event deque is possible with separate cursors/totals, or by retaining the longest window and scanning. It cannot simply pop entries according to the shorter window without losing history required by the longer one.

For example, with a five-second quantity window and a sixty-second amount window, an event ten seconds old contributes only to amount. Independent deques make expiration and running totals straightforward, with amortized constant work per appended/expired event. Memory is proportional to retained traffic, not the number of resting orders. Do not silently truncate history in a way that undercounts a window.

Use an injectable monotonic clock, preferably integer nanoseconds. Prune entries with timestamps at or before `now - window_ns`, subtracting each removed value from its running sum. Disabled metrics need no history; enabling them starts the explicitly defined new epoch.

Use exact integer amount units for running totals. Normalize prices and amount caps to the project's four-decimal representation; calculate `amount_units = price_units * quantity`. Convert an integer `order_amount_rolling_limit.limit` to those same units before comparing. Avoid accumulating binary floating-point sums.

## Shared exposure and order lifecycle

Extend `INSERT` context with the normalized submitted limit price, and extend `LiveOrder` with that same limit price. The pending context must identify the reservation after disconnect and let a response settle it. The live order must support amount release after fills and cancellations. An actual fill's execution price is not a substitute for the order's reserved limit price.

Construct an always-present `RiskManager`, with disabled defaults when no configuration exists. `ExecutionComponent` may accept an injected manager for startup/tests and construct a default one when none is supplied. Disabled limits disable admission comparisons, not exposure tracking: orders admitted while a cap is zero must still count if it is enabled later.

Treat aggregate exposure counters as a cache of live remainders plus pending insert reservations. Use the existing pending request as the reservation's lifecycle record; do not add backend generations or a second client-routing registry.

Admission must use the invariant `effective_exposure = acknowledged_live_exposure + pending_insert_reservations`. Calculate this for user quantity and for instrument quantity/amount. An order awaiting cancellation remains part of live exposure until its cancellation or fill is confirmed; pending cancellations are not credits against the budget.

Check and commit an insert reservation in one synchronous operation, such as `RiskManager.check_and_reserve_insert(...)`, before writing to the backend socket. A later request must not observe the checks having passed without also observing the reserved quantity/amount. Register the reservation's pending-request context before forwarding so its result can always reconcile the charge.

| Transition | Exposure change |
| --- | --- |
| Insert passes risk and is admitted for forwarding | Reserve full quantity `Q` and amount `Q * limit_price`. |
| Insert rejected by the book | Release the entire reservation. |
| Insert accepted with resting remainder `R` | Replace reservation `Q` with live remainder `R`, releasing `Q - R` at the submitted limit price. Do not add `R` on top of the reservation. |
| Later partial fill | Release only newly applied fill quantity, at that live order's stored limit price. |
| Full fill | Release the last remaining exposure and remove live ownership. |
| Cancel request forwarded, result pending | Keep the existing live exposure charged; do not create provisional free capacity. |
| Successful cancel response or cancellation event | Release the live remainder once and remove ownership. |
| Rejected cancel | No release just because cancellation was attempted. |
| Client disconnect or reply delivery failure | No immediate release. Schedule internal cancellation of the username's resting orders and cancel pending insert remainders on acknowledgement; release only on authoritative results. |

Integrate risk counter adjustments with the existing component lifecycle methods rather than independently subtracting in every handler. Removal must be idempotent: a cancellation response followed by `OnOrderCancelled` releases exposure only once. Duplicate/unknown responses with no pending entry must not release a reservation again.

Keep `LiveOrder.applied_trade_ids`. Immediate fills already reflected in the insert response must not release exposure a second time when their single `OnTrade` arrives. Apply risk reductions only when quantity accounting actually applies a new fill. Keep notification delivery independent; do not reintroduce `TradeRoute.notified_ids`.

For a same-user trade, account for both order records: the incoming reservation is reconciled by its insert response, while the resting order's exposure is reduced by the trade event. Never net them or globally suppress one side.

## Exact integration with the current methods

Keep risk-domain models and arithmetic independent of generated protobuf modules where practical. This permits deterministic domain tests without sockets or wire bindings. Keep authenticated request dispatch and protobuf conversion in the client handler.

Use the following division of responsibilities:

| Method or area | Required change |
| --- | --- |
| `ExecutionComponent.__init__()` | Accept/construct one manager and preserve existing mappings and order state. |
| `INSERT` | Add `limit_price_units`; capture it before admission/forwarding. |
| `LiveOrder` | Add `limit_price_units` before fields with defaults; record the submitted order price. |
| `RiskManager.check_message_attempt()` | Prune the user window, reject without appending if its total is already at the active cap, otherwise append the admitted attempt. |
| `RiskManager.check_and_reserve_insert()` | Prune flow windows, check all applicable prospective caps and commit exposure plus flow together on success. Raise `RiskRejected` on a cap failure without creating a reservation or flow entries; return `None` on success. No rollback token is needed. |
| `ExecutionClientHandler._handle_insert_order()` | Call the message gate, add price/quantity/side validation, normalize price, perform admission, register context and forward in that order. These basic validations are not all present in the current client handler. |
| `ExecutionClientHandler._handle_cancel_order()` | Call the message gate after authentication/Execution authorization and before symbol/ownership rejection. Preserve correlation and forwarding; do not reserve negative exposure or release exposure here. |
| `ExecutionOrderBookHandler._handle_insert_order_response()` | Consume pending context once, settle its reservation and actual live remainder before sending a client response. Keep connected fully filled orders' trade routes and seeded immediate trade IDs; skip routes for detached recipients. |
| `ExecutionComponent.record_insert_as_live()` | Store the normalized price and account for the actual live remainder consistently with the settlement sequence below. Update existing fixture callers to supply a valid price. |
| `ExecutionComponent.update_live_order_on_trade()` | Check `applied_trade_ids` before any risk release. Release only the quantity newly applied, using owner and price captured before mutation/removal. |
| `ExecutionComponent._remove_live_order()` | Own terminal remainder release while the live record is still available. Remove ownership and release its remaining exposure once. A missing record is a no-op. |
| `ExecutionComponent.cancel_live_order()` | Reuse that unified removal. Both the successful cancel-response path and `OnOrderCancelled` already call this method. |
| Client cleanup and trade routing | Preserve pending-reply detachment, late-result processing and private notifications; immediately remove routes belonging to the closing connection. Send maker notifications before taker notifications, using the event's aggressor side. Add username-wide cancellation on disconnect without reintroducing notification history. |

The implementation releases the full pending insert reservation and then calls `record_insert_as_live()` to add the actual positive live remainder. The complete transition is synchronous with no yield or admission callback between these steps. For requested quantity `Q` and remainder `R`, the net change is `-Q + R`, never `+R` on top of `Q`. On rejection release `Q` and record nothing. A fully filled accepted order has `R=0`, so its exposure becomes zero while a connected recipient's route remains for notifications.

This convention makes direct live-order creation and existing test fixtures track exposure as well. The final signatures, call sites and exact delta are recorded in the implementation record and handoff artifacts.

For partial trade fills, release the applied quantity at the live order's stored limit price and reduce its remaining quantity in the same transition. For a full fill, let unified removal release the pre-removal remainder; do not first release that fill and then release the same remainder again. If the trade ID was seeded from the insert response, return without another quantity or risk adjustment, while the order-book handler still sends the trade notification.

Do not implement the pattern "update live order, then unconditionally release `event.quantity` in the order-book handler." The live record may already have been removed, or the event's quantity may already have been reconciled by the insert response.

Do not attach cancellation exposure release only to `OnOrderCancelled`. The current cancel-response handler removes live ownership before the broadcast arrives. Unified component removal must therefore serve both paths, capturing metadata before deletion and releasing once regardless of response/event order.

## Insertion admission flow

1. Parse the request and verify authentication and `Service.EXECUTION`.
2. Take one clock reading and check/admit the user message attempt. If the message count exceeds its active limit, return a correlated `InsertOrderResponse` risk error. A rate-rejected attempt is not appended to the message window.
3. Perform basic validation before calculating exposure: known symbol, valid BUY/SELL side, positive integer quantity, finite positive representable price, and a registered backend handler. Retain order-book tick validation unless a shared validator is deliberately introduced; backend rejections remain possible.
4. Expire the relevant instrument flow windows and evaluate all active prospective limits:
   - User outstanding quantity plus `Q`.
   - Instrument outstanding quantity plus `Q`.
   - Instrument outstanding amount plus `Q * limit_price`.
   - Instrument rolling quantity plus `Q`.
   - Instrument rolling amount plus `Q * limit_price`.
5. If any check fails, send the existing typed insert error with the original request ID. Create no pending operation, reservation or instrument-flow entries. Earlier message-attempt accounting remains.
6. If all pass, atomically reserve exposure and record instrument flow as part of the same `check_and_reserve_insert(...)` operation that evaluates the prospective limits. Register pending context before forwarding. Run the decision and state commitment synchronously in the shared manager with no yield between checking and reserving. Allocate the internal ID as part of this admission; a locally rejected operation must leave no reservation.
7. Forward through the existing order-book handler. Pending registration is a synchronous in-memory operation after risk admission; no special recovery for registration failure or rollback token is added. An uncertain send must not be treated as a definitive book rejection; backend-outage resolution remains outside the long-lived-connection scope.
8. On the acknowledgement, consume pending context and reconcile or release its reservation before client delivery. Successful resting remainders get ownership records and connected recipients get trade routes, including routes for fully filled orders with no live exposure. Detached recipients get no route. A later book rejection does not refund rolling flow already forwarded.
9. Process subsequent trades through the existing accounting and private notification path, releasing only newly applied live exposure. After updating both orders' accounting, send to the maker first and the taker second. The taker is identified by `aggressor_side`; recipient failures remain independent, and disconnected routes are removed immediately.

Example: with user cap 100 and no live orders, an insert for 60 reserves 60 immediately. A second insert for 60 is rejected even if the first response has not arrived. If the first acknowledgement reports only 20 resting, reconcile the reservation to 20 and release 40.

## Cancellation and disconnect flow

After parsing and authentication/Execution authorization, record/check the user message attempt. Then preserve current symbol resolution, ownership checks, pending correlation and forwarding. A cancellation is not subject to outstanding quantity/amount admission or instrument order-flow caps; it can reduce exposure even when a newly lowered outstanding limit is already exceeded.

Do not release exposure when the cancel request is forwarded. Wait for success or an authoritative cancellation event. Rejection, including a fill/cancel race, does not itself release anything. A received trade may already have removed the order; subsequent cancellation cleanup is then a no-op.

For example, with cap 100 and live exposure 80, forwarding a cancellation must leave exposure at 80. A new insert for 30 is still rejected while cancellation is pending. If cancellation fails, exposure remains 80; if cancellation succeeds, release the confirmed remaining quantity once. Optimistically freeing the 80 and restoring it only after rejection would allow the same over-admission race this reservation model prevents.

Rollback applies to outstanding insert reservations, not to historical usage already counted under the agreed rolling policies. A forwarded insert rejected by the book still consumes its instrument rolling flow, and an unsuccessful cancellation still consumes its user message attempt. Only those rolling entries' normal expiry or an agreed configuration epoch change removes them.

`_perform_cleanup()` is idempotent: mark the client closed once, detach its pending reply destinations and remove its notification routes, clear its queue, then call `cancel_orders_for_user(username)`. Disconnecting any authenticated connection cancels that username's current orders across instruments and connections. Scan pending requests once: mark existing inserts with `INSERT.cancel_on_ack=True`, and collect cancellation keys already in flight. Snapshot the user's live keys and send internal cancellations only for keys without a pending cancel.

Internal cancellations register pending context with no reply destination and bypass client message-rate checks/counting. Retain live orders and exposure until confirmed cancellation or fills; keep rolling history. Late successful inserts record their actual remainder and any connected recipient's route, then immediately cancel that remainder when flagged. A detached response never creates a route. Full fills and rejections need no cancellation. Flags survive reconnect, while requests submitted after cleanup start unflagged. Reuse existing pending cancellations, consume responses normally, and keep no-ID cancellation events independent of pending correlation.

Route removal snapshots matching keys and clears recipient references before deleting entries, so captured references cannot write to a closed connection. Missing routes do not skip quantity/risk accounting or connected-counterparty notifications.

Both successful cancellation responses and events use `cancel_live_order()` to release once, mark routes terminal, and retire them once awaited immediate trade events are consumed. Failed cancellations retain live state and risk and are logged if no recipient exists. Trade delivery failures delegate to the same `_close_client()` path. A new connection shares the same risk state; it cannot reclaim outstanding capacity before cancellation confirmation. Backend outage recovery and automatic retries remain outside the long-lived-connection scope.

## Risk protocol and permissions

Register the four risk request types in the existing client dispatcher. Keep expected validation, persistence and risk errors as normal typed responses with their original request IDs; they must not fall into the generic malformed-request response with ID zero.

Change the combined endpoint's login gate to allow valid users subscribed to Execution or Risk Limits. Keep per-operation authorization strict:

- Insert/cancel requires `Service.EXECUTION`.
- All risk Get/Set operations require `Service.RISK_LIMITS`.
- An Execution-only user can trade and is still subject to applicable risk limits, but cannot configure or inspect limits through the risk protocol.
- A Risk-only user can log in and manage their own limits but cannot trade.
- Users with neither service remain denied. Repeated login behavior remains unchanged.

Do not require an Execution subscription merely to use Risk Limits on the shared endpoint. Do not grant trading permission merely because Risk Limits is purchased. The generic `Authenticator` already exposes both service values and needs no policy change.

Use the authenticated username for every Get/Set; there is no client-supplied target username. GetInstrument returns copies of only that user's settings. Successful setters become visible to every existing connection for the username before the success response is sent.

Every one of the four handlers must explicitly check both authentication and `Service.RISK_LIMITS`. The combined login gate alone is insufficient. Expected authorization, validation and persistence errors return that request type's response with its original request ID. Extend malformed-request rejection mapping for the four new request types if parsing fails, using ID zero consistently with existing malformed-payload behavior.

Validate complete setter payloads before changing anything: require the appropriate nested limit message to be present, nonnegative quantities/rates/windows, finite nonnegative amount caps, and a positive window when its rolling limit is positive. A present all-zero message is valid and disables the addressed settings; do not reject it because its `ListFields()` or byte size is empty. Use `HasField()` for nested message presence only, not ordinary proto3 scalar fields. Preserve configured disabled/default values when returning settings.

There is no configuration-change notification in the risk protocol. Do not broadcast unsolicited responses or invent a notification: publish the shared manager state and reply only to the requesting client. Other sessions observe it through their next check or Get request. Lowering a limit does not revoke already-forwarded inserts or their reservations; it affects future admissions.

## Persistence

Add `RiskLimitStore`, using the supplied `dataFilePath`. Store an optional versioned root-level `risk_limits` object with per-username user settings and symbol-keyed instrument settings. Do not add fields inside existing user records: their schema has `additionalProperties: false`, while the root permits extensions.

Add a schema definition for this optional root object. Preserve the existing `users` array, credentials, services and unrelated root fields on every update. Store exact configured amounts using decimal strings or an explicitly versioned scaled-integer representation; convert to/from the existing wire doubles at the boundary.

For each Set operation: validate and construct a candidate configuration, write the complete updated document to a temporary file in the same directory, flush it, and atomically replace the configured file. Publish the in-memory candidate and any defined window-epoch change only after persistence succeeds. On write failure, return a correlated error and keep the old active limits and histories.

Load and validate saved settings at startup before accepting client requests. Missing risk state means disabled defaults; malformed saved risk configuration is a startup error rather than silently disabling enforcement. Persist configuration only, not monotonic timestamps or outstanding order state. The supplied file is recreated per test, so do not use a global database or a path outside `dataFilePath`.

## Files and implementation order

| File | Planned change |
| --- | --- |
| `src/execution/risk_manager.py` | Domain limit/window models, deques and running totals, shared exposure counters, admission and lifecycle adjustments, injectable clock. |
| `src/execution/risk_limit_store.py` | Load, validate and atomically persist per-user configurations in the supplied data file. |
| `src/execution/component.py` | Own the shared manager; extend insert/live order price context; connect quantity transitions and idempotent removal to exposure accounting. |
| `src/execution/client_handler.py` | Combined-service login, four Get/Set handlers, message-attempt accounting, insert admission and typed risk rejections. |
| `src/execution/order_book_handler.py` | Reconcile reservations on responses, preserve disconnected operations, and use the existing authoritative fill/cancel lifecycle for releases. |
| `src/execution/main.py` | Load the store and construct/inject one shared manager before starting the listener. |
| `src/connection/tcp_connection_manager.py` / `message_codec.py` | Inspect only if real socket regression tests expose lifecycle or malformed-frame failures. Apply the targeted containment, closure or framing fixes needed; keep such changes distinct from domain risk arithmetic. |
| `src/application/data_file_schema.json` | Define the optional root risk configuration while keeping user records unchanged. |
| `deployment_config.json` | Advertise `protocols: ["execution", "risk_limits"]` on `execution-app`; add `risk_limits` to `systemTests`. Keep one public port and the existing backend connection. |
| `tests/execution/test_risk_manager.py` | Deterministic rolling-window, exposure and configuration-transition checks without real sleeps. |
| `tests/execution/test_risk_limit_store.py` | Persistence, isolation and write-failure checks. |
| `tests/execution/test_risk_integration.py` | Risk wire requests, permissions, correlated errors and full order lifecycle checks using handlers and socket pairs. |
| `tests/execution/test_risk_tcp.py` / `risk_process_fixture.py` | Three actual TCP/selector checks against Execution and the existing real matching engine with a preseeded instrument. |
| `tests/test_tcp_connection_manager.py` | Add focused real-socket/selector regressions for immediate/rapid disconnect, unknown messages and corrupted clients when those paths are not exercised by existing tests. |

The deployment/config schemas already accept `risk_limits` and multiple protocols, so no new console entry point or runtime config key is required. Keep the existing protobuf contracts; regenerate bindings with `bash build_proto.sh` as usual.

Implement the agreed domain policies and manager tests, then persistence and Get/Set handlers, then insert/cancel admission and lifecycle accounting, and finally deployment advertisement and integration/system validation. Treat full-quantity pre-forward reservation as an admission requirement, not an optional optimization.

## Supplied system test coverage

The supplied list contains 58 test identifiers. `docs/execution-risk-system-test-coverage.md` maps every identifier exactly once to a planned behavior and records assertion-dependent cases. It is a design-coverage map, not an executed pass/fail report.

The named tests require explicit fractional arithmetic regressions, staggered partial expiry for all three rolling metrics, both-user trade accounting, and login/connection lifecycle checks. Test bodies are not available, so exact default responses, permission-denial stage, disconnect expectations and corrupted input bytes cannot be inferred solely from names.

Add real TCP/selector checks for immediate disconnect, rapid cycles, unknown message closure and a corrupted client while other clients continue working. A supported request with a malformed protobuf should receive the existing typed rejection. If corruption is in the frame header or read path, contain it at the transport boundary; a protobuf exception handler alone is insufficient. Inspect that input and apply targeted transport changes during the implementation attempt if required. Preserve partial legitimate TCP input rather than treating it as corruption, and do not add custom wire messages to satisfy tests using the existing protocol.

## Validation

- Exercise all four Get/Set messages, matching request IDs, user isolation, per-instrument isolation, defaults, replacement behavior and invalid/missing payloads. Preserve previous values after rejection or persistence failure.
- Verify Execution-only, Risk-only, both-service and neither-service users at login and operation level. Risk changes through one connection must immediately affect another connection for the same username.
- Test exact rolling boundaries, different quantity/amount windows, independent users/instruments, equality at caps, expiry, disabled metrics, and window/limit changes using an injected clock. No timing sleeps are necessary.
- For each of message count, quantity flow and amount flow, use staggered events so only the oldest entry expires first. Verify only its contribution is freed, then verify the later entries expire independently.
- Test message counting across instruments and insert/cancel types: later invalid-order/risk rejections count, but rate-rejected attempts leave history unchanged. Include rejected probes before partial expiry, exact boundaries and shared connections. Get/Set and malformed payloads remain excluded.
- Test instrument flow with original submitted quantities/amounts, immediate fills, cancellations without refunds, book rejections, local rejections without flow consumption, and one instrument window expiring while the other remains active.
- Test user quantity across instruments and gross BUY/SELL exposure, instrument quantity and exact amount boundaries. Include a case where quantity passes but amount fails, and vice versa.
- Explicitly test float accumulation/multiplication boundaries, values equivalent to `0.1 + 0.2`, fractional-price full/partial fills, fractional-price cancellation, and many insert/cancel cycles. Assert exact zero residual counters and that an order exactly at the cap is accepted afterward.
- Admit orders while outstanding caps are disabled, enable a cap, and verify their existing exposure is still counted. Track counters independently of whether a limit currently compares them.
- Send bursts before acknowledgements, including from two connections for one username. Reservations must prevent over-admission. Verify full release on book rejection and conversion to the exact live remainder on acceptance.
- Test immediate partial/full fills followed by their trade events: exposure must not be released twice. Test both sides of a same-user match and subsequent partial fills at each order's stored limit price.
- Test cancel success, cancel rejection, fill/cancel races, response/event ordering, and repeated cancellation cleanup. Release the actual remainder once; pending cancellation must not free capacity early.
- Explicitly exercise cancel response before event, event before response, and a final fill that deletes its live record. Verify metadata is captured before deletion and no risk budget leaks or double releases occur.
- With live exposure 80 and cap 100, forward a cancellation and attempt a new insert for 30 before its result. The insert must be rejected. Verify a rejected cancellation leaves the 80 charged and a successful cancellation frees its actual remainder once. Historical message/flow usage is not refunded by backend rejections.
- Disconnect before insert acknowledgement, before cancellation acknowledgement and after an order rests. Verify automatic cancellations, cancel-on-ack remainders, existing cancellation reuse, fill/cancel races, recursive close guards and shared-username scope. Exposure remains until authoritative results; rolling history survives and reconnect does not reset state. Verify actual book removal and restored capacity through TCP.
- Persist and reload multiple users/instruments with credentials and unrelated data preserved. Confirm fresh test files do not inherit another test's limits.
- Accept present all-zero Set payloads, deny all four risk operations to unauthenticated/Execution-only clients, and verify a Set sends no unsolicited notification to other sessions.
- Preserve credential checks, second-login rejection, Risk-only access and denial for users with neither service. Verify SetUser/SetInstrument settings remain after the setting connection disconnects.
- Exercise immediate/rapid disconnect and corrupt/unknown-message clients through actual sockets while another client continues operating. Record whether any failure is in domain risk, request handling, cleanup, or shared transport before changing code.
- Re-run existing Execution component, insertion, cancellation, trade-delivery and session tests with generated bindings available. In the testing environment, run both `execution` and `risk_limits` system suites.

The preceding cumulative implementation passed 186 tests and 12 subtests. The incremental system-test fixes then passed 195 tests and 12 subtests. See `execution-risk-implementation-record.md`, `execution-risk-agent-prompt.md`, the cumulative `execution-risk-changes.patch`, and the incremental `execution-disconnect-cancellation.patch`. The external system-test bodies were not available, and were not executed.

The cumulative patch is now based on the uploaded destination files and preserves their additional `info` deployment and system test. Plain `git apply --check` and application succeeded with all seven new files absent; the resulting validation copy passed the same 186 tests and 12 subtests. The uploaded baseline and preserved implementation target are recorded separately under `.codex/risk-implementation/`.
