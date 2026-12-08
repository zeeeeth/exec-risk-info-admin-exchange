# Risk system test coverage

Map the 58 supplied `test_risk_limits_system.TestRiskLimitsSystem` test identifiers to the Execution risk implementation plan. This is design coverage based on names, not an executed pass/fail report. Test bodies, fixtures, exact assertions and corrupted input bytes have not been supplied.

The implementation now passes 203 local tests and 12 subtests: 84 existing tests plus 119 new risk/execution tests. Local evidence is in `test_risk_manager.py` (30), `test_risk_limit_store.py` (16), `test_risk_integration.py` (68), and `test_risk_tcp.py` (5). This includes real Execution/selector connections, the actual matching engine with a preseeded instrument, six maker-first notification cases, 18 added disconnect-cancellation cases, three added route-removal cases, and nine added default/rate-admission cases in the incremental fix patch. It does not replace execution of the unavailable external system suite.

| Group | Count | Plan coverage |
| --- | ---: | --- |
| Amount precision | 8 | Exact four-decimal integer units, equality at caps, and exact release. Add the named fractional and repeated-cycle regressions explicitly. |
| Outstanding budgets and releases | 15 | User/instrument counters, pending reservations, acknowledgement reconciliation, applied-fill accounting and unified cancellation/full-fill removal. |
| Rolling windows | 9 | Deques and running totals, rejection above caps, full expiry and staggered partial expiry for each of the three metrics. |
| Configuration and defaults | 6 | Four Get/Set handlers, default settings, per-symbol replacement/map behavior and missing-symbol rejection. Exact expected defaults remain assertion-dependent. |
| Isolation and combined checks | 6 | State keyed by username and symbol; evaluate all applicable caps; account for each participant's own order on a trade. |
| Login and permissions | 7 | Preserve credential and duplicate-login behavior; allow Risk-only login; require Risk permission on each Risk operation. Exact denial assertions must support the combined endpoint's operation-level authorization. |
| Connections and lifecycle | 7 | Preserve settings and in-flight exposure across disconnect; explicitly regression-test the real socket/selector paths. Raw framing corruption needs transport handling beyond a protobuf decode catch if tested. |
| Total | 58 | All identifiers mapped exactly once. |

## Amount precision

- `test_amount_boundary_not_falsely_rejected_by_float_accumulation`
- `test_amount_boundary_not_falsely_rejected_by_float_multiplication`
- `test_amount_boundary_with_classic_point_one_plus_point_two`
- `test_amount_freed_correctly_after_cancelling_fractional_price_orders`
- `test_amount_freed_correctly_after_partial_trade_at_fractional_price`
- `test_amount_freed_correctly_after_trades_at_fractional_prices`
- `test_many_fractional_insert_cancel_cycles_leave_no_residual`
- `test_order_amount_rolling_limit_boundary_with_fractional_multiplication`

Normalize price and amount caps before multiplication/comparison. Compute sums and releases in integer units, including cases equivalent to `0.1 + 0.2`. Do not truncate a binary floating-point product into units or subtract execution-price amounts from a limit-price reservation. After repeated fractional insert/cancel and fill cycles, assert zero outstanding quantity and amount exactly and verify a new order at the full cap is accepted.

## Outstanding budgets and releases

- `test_instrument_max_outstanding_amount_considers_price_and_quantity`
- `test_instrument_max_outstanding_amount_freed_by_trade`
- `test_instrument_max_outstanding_amount_rejects_over_limit`
- `test_instrument_max_outstanding_quantity_freed_by_cancellation`
- `test_instrument_max_outstanding_quantity_freed_by_trade`
- `test_instrument_max_outstanding_quantity_independent_per_instrument`
- `test_instrument_max_outstanding_quantity_rejects_over_limit`
- `test_multiple_partial_fills_track_remaining_correctly`
- `test_partial_trade_correctly_updates_outstanding_quantity`
- `test_user_max_outstanding_quantity_accepts_within_limit`
- `test_user_max_outstanding_quantity_freed_by_cancellation`
- `test_user_max_outstanding_quantity_freed_by_full_trade`
- `test_user_max_outstanding_quantity_freed_by_partial_trade`
- `test_user_max_outstanding_quantity_rejects_over_limit`
- `test_user_max_outstanding_quantity_spans_all_instruments`

Check prospective exposure before sending and include pending reservations. Release exact actual deltas using stored order prices. A full fill/cancel must capture metadata before deleting live ownership; an immediate fill already included in the insert response must not release twice. Include multiple partial fills followed by cancellation of the final remainder.

## Rolling windows

- `test_message_rate_limit_freed_after_window_expires`
- `test_message_rate_limit_partially_freed_as_window_rolls`
- `test_message_rate_limit_rejects_excess`
- `test_order_amount_rolling_limit_freed_after_window_expires`
- `test_order_amount_rolling_limit_partially_freed_as_window_rolls`
- `test_order_amount_rolling_limit_rejects_excess`
- `test_order_quantity_rolling_limit_freed_after_window_expires`
- `test_order_quantity_rolling_limit_partially_freed_as_window_rolls`
- `test_order_quantity_rolling_limit_rejects_excess`

For each metric test staggered events, not just one burst followed by full expiry. When only the oldest entry expires, restore only its count/quantity/amount contribution. Prune individual expired entries rather than clearing the entire history. Rate-rejected attempts leave message history unchanged; messages admitted by the rate check but later rejected still count. Locally rejected inserts do not consume instrument flow. Verify repeated denied probes before a partial expiry, exact boundary recovery and shared-user connections.

## Configuration and defaults

- `test_get_instrument_risk_limits_when_not_set`
- `test_get_user_risk_limits_when_not_set`
- `test_set_and_get_instrument_risk_limits`
- `test_set_and_get_user_risk_limits`
- `test_set_instrument_limits_with_missing_field_rejected[missing_instrument_symbol]`
- `test_set_instrument_risk_limits_for_multiple_instruments`

Verify exact round trips, original request IDs, no state changes after a rejected setter, and independent settings for multiple symbols. An unset GetUser returns the original request ID, error `User risk limits are not set`, and no populated user settings field. Explicitly configured zero settings return success with canonical protobuf values. Preserve this distinction through instrument-only persistence, user isolation and failed setters. Internal enforcement retains disabled defaults; GetInstrument still returns success with an empty map when unset. External assertions remain unavailable; these behaviours are covered by local wire and persistence regressions.

## Isolation and combined checks

- `test_both_user_and_instrument_limits_checked`
- `test_instrument_limit_hit_while_user_limit_ok`
- `test_limits_are_isolated_between_users`
- `test_order_from_user_a_does_not_count_against_user_b`
- `test_trade_between_two_limited_users_updates_both`
- `test_user_limit_hit_while_instrument_limit_ok`

Every applicable cap must pass. Do not stop after checking only one scope. Orders and rolling usage belong to their authenticated user. A trade between two limited users updates each user's own exposure using their own order record and reserved price.

## Login and permissions

- `test_login_twice_on_same_connection_is_rejected`
- `test_login_with_invalid_username`
- `test_login_with_valid_credentials`
- `test_login_with_wrong_password`
- `test_user_with_no_services_denied`
- `test_user_with_only_this_service_allowed`
- `test_user_without_service_subscription_denied`

Risk-only users must be able to log in and use Risk Get/Set without Execution permission. Execution-only users may log in to the combined endpoint but must receive permission errors on Risk operations. Users with neither advertised service are denied login. If the external test insists on login rejection for an Execution-only user merely because it is exercising Risk, its assertions need inspection against the combined-service model; the test name does not prove such a requirement.

## Connections and lifecycle

- `test_connect_and_immediately_disconnect_race`
- `test_insert_order_with_risk_check_then_disconnect`
- `test_rapid_connect_disconnect_cycles`
- `test_server_survives_corrupted_connection`
- `test_set_instrument_limits_then_disconnect`
- `test_set_user_limits_then_disconnect`
- `test_unknown_message_type_disconnects_client`

Exercise actual TCP connections and the selector loop, not only direct `handle_message()` calls. After an offending/disconnected client, a healthy client and a newly connected client must still be usable. Repeated closure or stale selector events must not terminate the server. Preserve the existing unknown-message closure policy and malformed supported-request rejection policy.

Verify configuration survives its setter's connection closing and is visible on a new authorized connection. Disconnect now schedules username-wide cancellation of resting orders and marks pending inserts to cancel acknowledged remainders. Retain exposure until confirmation, reuse existing cancellations, preserve rolling history, and process detached late results without creating notification routes. Remove closing connections' routes immediately while preserving accounting and connected-counterparty delivery. Handler regressions cover races and all late insertion outcomes; real TCP regressions verify book removal and restored capacity after socket and unknown-message closes.

A framed malformed protobuf is handled in the client dispatcher. Invalid/truncated framing and socket read errors occur before that dispatcher and may require targeted transport fixes. Inspect the actual external test input when available; do not equate these cases or claim arbitrary raw-stream corruption is already covered.

## Checks beyond the supplied list

Keep the plan's additional reservation tests: delayed acknowledgements across two connections, cancellation remaining charged while pending, backend rejection releasing reservations without refunding rolling history, same-user matches, enabled limits accounting for existing orders, persistence failure, all-zero settings, and independent window durations. They address correctness requirements not explicitly named in the supplied list.
