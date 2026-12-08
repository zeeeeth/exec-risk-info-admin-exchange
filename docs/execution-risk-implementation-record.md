# Execution risk implementation record

Preserve the source baseline, actual risk changes, problems found during implementation, and validation evidence needed to reproduce the final implementation in another environment.

## Current stage

Local implementation and available validation are complete. The final agent prompt and exact source patch have been written from the implemented changes. The external 58 named system tests were not executed because their bodies/runner are unavailable.

The latest `execution-risk-unset-user-limits.patch` implements the clarified GetUser contract: absent configuration returns `User risk limits are not set`, while explicit zeros remain valid. It also preserves absence across instrument-only persistence by making stored `user_limits` optional. This six-file patch follows the cumulative patch and `execution-risk-system-test-fixes.patch`; all earlier patch files remain unchanged. See `execution-risk-unset-user-limits.md` and `.codex/risk-implementation/unset-user-limits/changes.json` for the exact current target, baseline and validation copy. Seven expected regressions failed against the preceding implementation; the patched full suite passed **203 tests and 12 subtests**.

The follow-up in `execution-risk-system-test-fixes-plan.md` is implemented in `execution-risk-system-test-fixes.patch`: canonical empty default UserRiskLimits responses and message-rate rejection before history append. Rate-rejected attempts no longer count; messages admitted by the rate check but rejected later still count. At the user's request, this is an incremental patch against the already-applied version; both previous patches remain unchanged.

The four-file incremental baseline and fixed target are preserved under `.codex/risk-implementation/system-test-fixes/`. New/updated regressions first produced 11 failures and 84 passes against unchanged runtime. Plain patch checking/application then reconstructed the fixed target, whose full suite passed **195 tests and 12 subtests**. The preceding first-fix implementation was the preserved 186-test base plus that incremental patch; `system-test-fixes/changes.json` identifies the fully patched validation copy. The external system tests remain unavailable locally.

The cumulative patch has been refreshed against the uploaded destination files. Their deployment includes an `info` component and `info` system test absent from the first baseline; this caused the original deployment hunk to fail. The revised patch preserves both and adds only the risk protocol/test entries. The other uploaded existing files match the original baseline after line-ending normalization. Seven added files are explicitly treated as absent in the destination.

Uploaded inputs remain in the working source tree. The immutable uploaded baseline is `.codex/risk-implementation/uploaded-baseline/`; the completed implementation target is `.codex/risk-implementation/uploaded-target-186/`. The original implementation and all earlier baselines remain preserved. `rebuild_uploaded_patch.py` creates a separate complete validation copy, removes the seven added paths before application, and runs plain `git apply --check` and `git apply`. All 16 patched files reconstructed successfully. The patched copy passed **186 tests and 12 subtests**, with output in `uploaded-validation.log`; the external suite remains unavailable.

## Baseline

An immutable snapshot of 28 existing source, test, protocol and configuration files is stored in `.codex/risk-implementation/baseline/`. Its `manifest.json` records relative paths, byte counts and SHA-256 hashes. The snapshot includes all six current files in `src/execution`, existing Execution tests, protocol definitions, transport/authentication interfaces, deployment and schemas.

Preserve the first baseline. Compare later changes against it without overwriting current source files. Record unrelated user edits separately so the final prompt does not attribute them to risk implementation.

Important existing behavior:

- One shared `ExecutionComponent`, one long-lived backend handler, and one handler per client.
- `PendingRequest` retains operation context after disconnect while detaching its reply destination.
- `LiveOrder` tracks username, instrument/order IDs, remaining quantity and applied immediate trade IDs; it does not yet store price.
- `TradeRoute.notified_ids` was removed before this baseline. Retain that existing simplification; do not claim it as a risk change.
- Client cleanup already separates local cleanup from transport closure. No automatic order cancellation on disconnect exists.
- The cancel response removes ownership before its cancellation event. Risk release must be integrated into the shared removal transition rather than waiting only for the event.
- Full fills remove their live record. Capture risk metadata before removal and preserve the immediate-fill accounting guard.
- Login currently requires Execution permission; four risk handlers and Risk-only login do not yet exist.
- There is no risk manager/store or risk deployment advertisement yet.

## Baseline validation

Using the available Python 3.12 interpreter with `PYTHONPATH=src`:

| Check | Observed result |
| --- | --- |
| Existing Execution component tests | 32 passed. |
| Existing authentication tests | 7 passed. |
| Execution integration test loading | Blocked: `common_pb2` cannot be imported from `proto`; generated bindings are absent. The test module did not execute. |

The missing generated bindings are a pre-existing environment limitation, not a risk regression. Resolve the project dependency/protobuf generation prerequisites before reporting handler integration checks as passed. System-test assertions and the external test runner are not available in this workspace.

## Planning changes recorded

- Recorded the seven agreed business rules: zero disables, amount is price times quantity, agreed message/flow counting, window changes, lowering limits and complete replacement setters.
- Promoted full pre-forward quantity/amount reservation to a requirement after the pending-request burst scenario was clarified.
- Kept pending cancellations charged until confirmed; rejected cancellation does not free capacity or refund rolling history.
- Added method-level guidance to avoid missing cancel-response releases and double release of immediate fills.
- Required monotonic window time, explicit per-operation permissions, valid present all-zero settings, correct amount units, and shared-state visibility without network broadcasts.
- Mapped all 58 supplied risk system-test identifiers in `docs/execution-risk-system-test-coverage.md`. Made fractional residual/boundary tests, staggered partial window expiry, and real socket lifecycle/corruption checks explicit. Test bodies and their exact assertions remain unavailable.

The baseline remains immutable. Runtime changes since that baseline are tracked below.

## Implementation change log

Changes applied so far:

- Added `risk_manager.py`: immutable limit models, monotonic weighted windows, integer amount conversion, user/instrument exposure counters, and atomic admission. Rolling amount limits remain whole wire units and are scaled for comparison.
- Added `risk_limit_store.py`: versioned root settings, exact integer amount persistence, validation, same-directory temporary writes/fsync/atomic replacement, and preservation of unrelated user-file data.
- `component.py` now constructs/injects an always-present manager/store reference; insert/live contexts carry price units. Live creation charges exposure, partial fills release actual deltas, and unified removal releases the pre-removal remainder once.
- `order_book_handler.py` releases a pending insert reservation before recording its actual live remainder in the same synchronous transition. Existing response/event cancellation calls share the component's release path. Private routing and disconnect detachment remain intact.
- At the user's request, trade notifications now go to the maker before the taker, using `aggressor_side` to distinguish them. BUY takers produce SELL then BUY sends; SELL takers produce BUY then SELL sends. Added six cases covering both aggressor sides on shared/separate connections and maker delivery failure without blocking the taker. These are additional notification-order changes beyond risk accounting.
- Added cancellation on client disconnect: idempotent cleanup marks the username's pending inserts `cancel_on_ack`, deduplicates existing cancellation requests and schedules internal cancels for all its resting orders across connections/instruments. Internal cancels bypass message-rate accounting and retain risk until authoritative results. New requests after cleanup are not flagged. Late accepted remainders are cancelled after recording state; fully filled/rejected inserts need no cancellation. Rejected cancels retain exposure and are logged. Successful responses and events both retire terminal routes safely. Trade delivery failure uses the same close path.
- Saved an immutable five-file snapshot of the preceding 165-test implementation in `.codex/risk-implementation/disconnect-baseline/`. Added 16 handler cases and two real-TCP cases for disconnect cancellation. `execution-disconnect-cancellation.patch` is the incremental delta from that snapshot; the original 28-file pre-risk baseline remains unchanged.
- `client_handler.py` now dispatches all four Risk operations, permits either advertised service at login, enforces per-operation permissions, charges insert/cancel message attempts, validates basic order fields, reserves before forwarding, and persists settings before publishing them. No configuration broadcasts were added.
- `main.py` loads persistent settings before listening. Deployment advertises both protocols; the data-file schema defines optional root risk settings while keeping user records unchanged.
- Existing component fixtures now seed a real instrument and normalized price and supply the new insert context field. A PowerShell quoting error in that fixture migration caused the first collection attempt to fail and was corrected before validation continued.
- Added focused domain/store/handler/TCP tests. Risk rejection preserves the original request ID and user message attempt, creates no pending context or instrument-flow charge, and does not forward a request.
- Removed the temporary admission rollback token, its flow-entry undo support, and special pending-registration failure recovery at the user's request. The final insertion order is risk check/reservation, synchronous pending registration, then forwarding. Unexpected internal registration failures use existing error handling; no dedicated rollback mechanism is retained.
- Added a scoped `.gitignore` rule for `.codex/risk-implementation/` to exclude the local snapshots, installed dependencies and test artifacts. Its original contents are preserved in `auxiliary-baselines/.gitignore`; the original 28-file baseline was not overwritten.

- Removed disconnected connections' trade routes immediately through `remove_routes_for_client()`, clearing recipient references before deletion. Late insertion responses with detached recipients no longer create routes. Live/pending accounting and cancellation remain independent of route presence; other connected recipients retain their routes. Updated existing unit/integration assertions and added three cases for captured shared-connection references and multiple late trade events.
- Preserved the six-file pre-route-removal snapshot in `.codex/risk-implementation/route-removal-baseline/`. The disconnect patch now includes two additional existing test files that were unchanged between the 165- and 183-test implementations; both original baselines remain immutable.

Environment work:

- Downloaded test dependencies into `.codex/risk-implementation/python-deps`, outside application source. Local versions include protobuf 7.36.2, grpcio-tools 1.85.4, pytest 9.2.0 and jsonschema 4.26.0.
- Generated actual bindings with `grpc_tools.protoc`, then applied the project's relative-import adjustment. Bindings remain generated/ignored artifacts; no protocol definitions were modified.
- Workspace-local downloaded packages require the approved unsandboxed execution environment on this Windows host because their moved package directories are not readable by the default sandbox. Tests use that environment, not fake protobuf modules.

## Final file delta

The source patch contains 15 application/config/test files and one local workflow ignore change:

| Kind | Files |
| --- | --- |
| Added runtime modules | `src/execution/risk_manager.py`, `src/execution/risk_limit_store.py` |
| Modified runtime modules | `src/execution/component.py`, `client_handler.py`, `order_book_handler.py`, `main.py` |
| Modified configuration | `deployment_config.json`, `src/application/data_file_schema.json` |
| Modified existing tests | `tests/execution/test_component.py`, `tests/execution/test_integration.py` |
| Added tests and fixture | `tests/execution/test_risk_manager.py`, `test_risk_limit_store.py`, `test_risk_integration.py`, `test_risk_tcp.py`, `risk_process_fixture.py` |
| Local workflow only | `.gitignore` excludes `.codex/risk-implementation/` |

Existing integration coverage was updated for immediate route removal. The generic Authenticator, production transport, matching engine and protocol definitions are unchanged. Generated bindings and downloaded packages are local artifacts, not implementation source.

## Final validation

Run with Python 3.12 and `PYTHONPATH` containing `src` and the workspace-local test dependencies. The full command was `python -m pytest tests -q`; output is saved in `.codex/risk-implementation/validation.log`.

| Coverage | Result |
| --- | --- |
| Existing local tests | 84 passed, plus the existing 12 subtests. |
| Risk manager | 30 passed. |
| Limit persistence | 16 passed. |
| Risk protocol/lifecycle and notification handlers | 68 passed. |
| Actual TCP/selector and matching engine | 5 passed. |
| Full local suite with both incremental fixes | **203 passed, 12 subtests passed**. |

Key verified invariants include pending reservations across two connections, exact live-plus-pending aggregate equality, pre-confirmation cancellation remaining charged, both cancel response/event orders, seeded immediate fills, full/partial release, 300 fractional fill/cancel cycles, rolling partial expiry and independent durations, all four Risk permissions, all-zero payloads, no unsolicited settings broadcasts, and persistence failure preserving settings/history.

The TCP tests launch real Execution startup and the unchanged OrderBookShard/matching engine in hidden subprocesses, using a preseeded AAPL instrument. They verify matching and fractional release, pipelined admission, malformed supported payload rejection, rapid connection closure, unknown-message closure, reconnect and retained settings. They do not claim to validate arbitrary damaged TCP framing or the external test assertions.

The local book's Admin bootstrap reads `CreateInstrumentRequest.order_book_id`, which is absent from this checkout's `admin.proto` request. This is pre-existing and outside risk scope; no book/protocol fix was made. The TCP fixture seeds an instrument before book startup rather than claiming Admin bootstrap was tested.

## Exact handoff artifacts

- `docs/execution-risk-agent-prompt.md` is the self-contained prompt based on the actual implementation and validation.
- `docs/execution-risk-changes.patch` contains the exact code/config/test delta plus the local ignore rule.
- `docs/execution-risk-system-test-fixes.patch` modifies only the existing client handler, risk manager and their two risk test files after that cumulative patch has been applied. It adds canonical default protobuf serialization and excludes rate-denied requests from history. Its four-file reconstruction and 195-test validation are recorded separately; the prior cumulative patch remains unchanged.
- `docs/execution-disconnect-cancellation.patch` contains the seven runtime/test files changed since the preceding risk/maker-first implementation, and is reconstructed and verified against the saved disconnect baseline.
- `.codex/risk-implementation/changes.json` records before/after hashes and final Python signatures.
- `.codex/risk-implementation/create_handoff_artifacts.py` delegates to `rebuild_uploaded_patch.py` when the uploaded baseline exists. The current patch is applied to an isolated copy of that baseline and compared with the preserved completed target, normalizing line endings. Reconstruction passed for all 16 files. The original baseline remains unchanged.

Patch validation exposed missing final-newline markers and new-file metadata in an initial generated diff. These artifact-format issues were fixed before the successful reconstruction check; they did not change runtime source or the passing test result.

## Final handoff requirements

The completed `docs/execution-risk-agent-prompt.md` provides the other environment with:

1. The destination's expected starting interfaces and all supporting files required beyond the Execution directory.
2. Final agreed policies and exact amount/time units.
3. Actual new types, fields, public methods, signatures and call sites.
4. Exact admission, reservation settlement, fill, cancel and disconnect transitions.
5. Request/response IDs, authentication/permissions, persistence schema and deployment edits.
6. Tests and fixtures changed, meaningful edge cases and commands/results.
7. Problems discovered during the local attempt and the final fixes.
8. Unchanged scope and any validation still unavailable.

The final patch and hashes reconcile the implementation with the baseline. Keep this record and the artifacts aligned if any further changes are made. Do not describe the unavailable external system suite as verified.
