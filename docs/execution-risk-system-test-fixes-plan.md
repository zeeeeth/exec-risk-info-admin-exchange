# Risk limits system test fixes plan

Address the reported failures of `test_get_user_risk_limits_when_not_set` and `test_message_rate_limit_partially_freed_as_window_rolls` by normalizing default protobuf responses and excluding attempts rejected by the message-rate check from its history.

Status: implemented and locally validated. `execution-risk-system-test-fixes.patch` modifies four existing runtime/test files in the already-applied version. The previous patches remain unchanged. The reported test names indicated compatibility problems; the behaviours were reproduced locally, while their relationship to the external assertions remains inferred.

The user subsequently clarified that an unset GetUser request must return an error. That requirement supersedes the successful-unset-response assumption below. The separate `execution-risk-unset-user-limits.patch` follows this patch and implements the error plus persistence of configuration absence; see `execution-risk-unset-user-limits.md`. Canonical all-zero serialization remains valid for explicitly configured zero limits. The message-rate fix is unchanged.

## Starting implementation

Use the completed implementation identified by `target_root` in `.codex/risk-implementation/changes.json`. At planning time this is `.codex/risk-implementation/uploaded-target-186/`, which passed 186 local tests and 12 subtests after patch application.

The working source tree contains the user's uploaded pre-risk files, so it is not the implementation to edit directly for this follow-up. Preserve the uploaded baseline and the completed target as immutable references. Create a separate editable copy of the completed implementation and record its changes against that target.

Retain username-wide cancellation on disconnect, immediate removal of disconnected routes, maker-first notifications, pending insert reservations, exact amount accounting, shared state across connections, configuration persistence and the uploaded deployment's `info` component/test.

## Default user risk response

### Current behaviour

`ExecutionClientHandler._user_limits_to_proto()` constructs `message_rate_rolling_limit` unconditionally. For default domain settings, the result is equivalent to:

```python
UserRiskLimits(message_rate_rolling_limit=RollingWindowLimit())
```

Its scalar values are zero, but the nested message is present. The result is not protobuf-equal to `UserRiskLimits()`: its wire bytes are `1200`, while the empty message serializes to no bytes. The existing default-response regression checks only outstanding quantity and misses this difference.

### Intended behaviour

Return a successful GetUser response with the original request ID and a canonical empty `UserRiskLimits` when all user settings are at their defaults. Leave `message_rate_rolling_limit` absent when both its limit and window are zero. Keep the outer response's existing `user_risk_limits.CopyFrom(...)` behaviour.

Normalize the response by its values, without adding a stored flag to distinguish never-configured settings from explicitly disabled settings. This also handles default settings materialized by persistence for an instrument-only configuration.

| Domain settings | UserRiskLimits representation |
| --- | --- |
| Quantity 0, rate 0, window 0 | Empty message; nested rolling field absent |
| Quantity 100, rate 0, window 0 | Quantity populated; nested rolling field absent |
| Rate 0, window 10 | Nested field retained with window 10; limit remains disabled |
| Rate 3, window 10 | Nested field retained with both configured values |

### Implementation

Change only `_user_limits_to_proto()` for this response fix:

```python
result = risk_limits_pb2.UserRiskLimits(
    max_outstanding_quantity=value.max_outstanding_quantity,
)
rolling = value.message_rate_rolling_limit
if rolling.limit != 0 or rolling.window_in_seconds != 0:
    result.message_rate_rolling_limit.CopyFrom(
        risk_limits_pb2.RollingWindowLimit(
            limit=rolling.limit,
            window_in_seconds=rolling.window_in_seconds,
        )
    )
return result
```

Keep zero as a disabled limit. Preserve GetUser success semantics, authentication, permissions, request correlation and configured numeric values. No protocol or persistence-schema change is needed.

### Regression coverage

Verify through real generated protobufs and the handler/socket-pair harness:

- An unset response has an empty error, the original request ID, and `user_risk_limits == UserRiskLimits()`.
- Its nested rolling field has no presence and its UserRiskLimits payload serializes to empty bytes.
- Nonzero quantity with a default rolling limit omits only the empty nested field.
- Positive rolling settings and disabled settings with a nonzero window retain their values.
- An explicit all-zero setter is accepted and its getter returns the canonical empty value.
- The same canonical defaults are returned after loading persistence, including a user with only instrument settings.

## Message rate admission

### Current behaviour

`RiskManager.check_message_attempt()` prunes expired entries, appends the attempt and then rejects if the total exceeds the cap. Rate-rejected attempts therefore occupy later window capacity.

For a cap of three over ten seconds, messages at times 0, 3 and 6 are admitted. An attempt at 7 is rejected but recorded. At time 10 the entry at 0 expires, leaving entries at 3, 6 and 7; the next attempt is rejected again. The expiry code correctly removes the oldest entry, but the rejected attempt consumes the freed slot.

The current partial-expiry regression contains no intervening rate rejection, so it does not cover this sequence.

### Intended counting policy

This changes the earlier policy that rate-rejected attempts count. Admit a message into the rate history only if capacity exists after expiry.

| Request outcome | Counts toward user message rate |
| --- | --- |
| Decoded, authenticated, Execution-authorized insert/cancel passes the rate check | Yes |
| That request later fails symbol, ownership, validation or insertion-risk checks | Yes |
| The message-rate check itself rejects the request | No |
| Malformed or unauthorized request | No |
| Login or Risk Get/Set | No |
| Internal cancellation on disconnect | No |

Instrument rolling-flow policy remains separate: only admitted and forwarded insertions contribute their submitted quantity and amount.

### Implementation

In `check_message_attempt()`:

1. Return success immediately when the configured rate cap is disabled.
2. Read the supplied timestamp or the injected monotonic clock.
3. Find the username's message window and expire old entries.
4. If `metric.total >= limit.limit`, return the existing rate error without appending.
5. Otherwise append value 1 at the current timestamp and return success.

Keep `WindowMetric.expire()`, the `(now - window, now]` boundary, shared username keys and synchronous admission. Do not clear the whole window, reset timestamps on rejection, or roll back a message when a later business check fails.

### Required sequence

Use an injected clock with nanosecond timestamps:

| Time in seconds | Operation | Expected result and retained timestamps |
| --- | --- | --- |
| 0 | Attempt | Admitted; `[0]` |
| 3 | Attempt | Admitted; `[0, 3]` |
| 6 | Attempt | Admitted; `[0, 3, 6]` |
| 7 and 8 | Attempts | Rejected; history remains `[0, 3, 6]` |
| Immediately before 10 | Attempt | Rejected; history remains `[0, 3, 6]` |
| Exactly 10 | Attempt | Admitted; history becomes `[3, 6, 10]` |
| Immediately after 10 | Attempt | Rejected; history remains `[3, 6, 10]` |
| Exactly 13 | Attempt | Admitted; history becomes `[6, 10, 13]` |

This verifies partial recovery, the exact boundary, unchanged timestamps after repeated rejection, and one slot becoming available at a time.

### Regression coverage

- Rename/replace `test_rate_rejected_attempt_counts_until_expiry` to require rejected attempts to leave history unchanged.
- Update `test_message_attempts_include_local_and_rate_rejected_cancellations_but_not_gets`: its first unknown-symbol insert still counts, but the subsequent rate-rejected cancellation does not. The expected total changes from two to one.
- Add the staggered sequence above, including boundary-minus-one-nanosecond and repeated rejection cases.
- Exercise mixed inserts and cancellations through handlers with a mutable injected clock. At time 10, admit exactly one operation while later entries remain.
- Share that sequence across two connections for one username; verify another username is unaffected.
- For a rate rejection, verify the correlated response, unchanged pending requests/exposure/instrument flow, and no backend forwarding.
- Preserve disabled-limit behaviour, configuration epoch rules, automatic-cancel bypass and all outstanding-reservation regressions.

Use deterministic clocks for boundary tests. Existing TCP checks continue to validate startup and transport; avoid making core rolling-window correctness depend on sleep timing.

## Files to change

Paths below are relative to the completed implementation copy:

| File | Change |
| --- | --- |
| `src/execution/client_handler.py` | Omit default empty user rolling-limit submessages during conversion |
| `src/execution/risk_manager.py` | Reject before appending when the message window is full |
| `tests/execution/test_risk_manager.py` | Update rejection-count policy and cover staggered recovery with rejected probes |
| `tests/execution/test_risk_integration.py` | Assert default protobuf representation, wire behaviour and mixed request counting across connections |
| Risk plan, implementation record, coverage map and agent prompt | Record the revised policy and actual validation results after implementation |

No deployment, schema, `.proto`, order-book, authentication, or transport change is required for these fixes.

## Implementation and delivery sequence

1. Preserve the completed 186-test target and create an editable implementation copy. Record before hashes for the four runtime/test files above.
2. Add focused regression cases and confirm they expose the current default-message representation and rejected-attempt counting behaviour.
3. Implement canonical serialization and message-rate admission. Update tests that explicitly encoded the superseded counting policy.
4. Run the focused risk tests, then the full local suite. Record the actual resulting test count; the previous 186-test result does not validate these changes.
5. Update the handoff documents consistently. Distinguish rate-rejected requests from requests admitted by the rate check but rejected later.
6. Produce `execution-risk-system-test-fixes.patch` against the completed version already applied in the other environment. It must modify existing risk files, not recreate them as new files.
7. Per the user's final scope, leave `execution-risk-changes.patch` and `execution-disconnect-cancellation.patch` unchanged. Deliver only the incremental fix patch against the already-applied 186-test version.
8. Check and apply each patch to a separate copy of its intended starting state. Compare the resulting files with the completed fixed target and validate the reconstructed implementation.
9. Keep the older patches documented as preceding versions. The new incremental patch contains both runtime fixes together and must be applied after the previous cumulative risk patch.
10. Run the two reported system tests in the external environment, then the full risk system suite. A canonical unset response and gradual recovery after rejected probes are the acceptance behaviours; external pass status requires that execution.

## Validation results

The updated risk regressions produced 11 failures and 84 passes against unchanged runtime, exposing default-message presence and rate-rejected entries. After implementing the two fixes, the full patched copy passed **195 tests and 12 subtests**.

Nine added handler cases cover default/unset/configured protobuf representation, persisted defaults, and mixed insert/cancel traffic across two connections sharing a user. Existing domain tests now exercise rejected probes, exact boundary expiry, repeated rejection without timestamp changes, and one-slot recovery.

Plain `git apply --check` and `git apply` succeeded against a reconstruction of the already-applied version. All four modified files matched the fixed target, and the other twelve base project files remained unchanged. Baseline hashes, final hashes, patch reconstruction and test evidence are recorded in `.codex/risk-implementation/system-test-fixes/`.
