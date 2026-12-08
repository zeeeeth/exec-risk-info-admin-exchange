# Unset user risk limits

GetUserRiskLimits returns `error_message="User risk limits are not set"` and leaves `user_risk_limits` absent when the authenticated user has no user-level configuration. Explicitly configured all-zero limits remain valid and return success. GetInstrumentRiskLimits continues returning success with an empty map when no instrument limits are configured.

The getter checks the configured-user dictionary instead of the internal default-returning lookup. Risk enforcement still treats unconfigured limits as disabled, so trading without configured limits remains possible.

Persistence now omits `user_limits` for users with only instrument settings. Loading such a record keeps the user absent from the user-limit dictionary. The schema permits this omission while still requiring `instruments` and validating `user_limits` whenever present. No new protobuf fields or stored presence flags are added.

Existing persisted records containing a `user_limits` object remain configured, including all-zero objects. Older automatically materialized zero objects cannot be distinguished from deliberately configured zeros, so they are preserved. Fresh instrument-only writes no longer create these objects.

## Applying the incremental patch

Apply `execution-risk-unset-user-limits.patch` after the cumulative risk patch and the earlier `execution-risk-system-test-fixes.patch` have already been applied:

```bash
git apply --check docs/execution-risk-unset-user-limits.patch
git apply docs/execution-risk-unset-user-limits.patch
```

The patch modifies six existing files:

- `src/execution/client_handler.py`
- `src/execution/risk_limit_store.py`
- `src/application/data_file_schema.json`
- `tests/execution/test_risk_integration.py`
- `tests/execution/test_risk_limit_store.py`
- `tests/execution/test_risk_tcp.py`

Earlier patches remain unchanged.

## Validation

New and updated regressions produced seven failures and 77 passes against the preceding implementation. Plain patch checking/application reconstructed the fixed implementation, whose full suite passed **203 tests and 12 subtests**.

Coverage includes exact request correlation and error text, absent settings on errors, explicitly configured zero settings, instrument-only persistence/reload, user isolation, failed setters, trading with disabled defaults, schema validation and a real TCP response. External system-test assertions remain unavailable locally.

The six-file baseline, target, hashes, patch reconstruction and test logs are preserved under `.codex/risk-implementation/unset-user-limits/`. Its `changes.json` identifies the fully patched validation copy.
