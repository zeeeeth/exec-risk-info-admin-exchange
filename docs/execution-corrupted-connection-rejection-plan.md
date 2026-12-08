# Execution corrupted connection rejection plan

Catch malformed client input, send a rejection while the connection is writable, then close that client without terminating Execution. Keep other clients and the long-lived order-book connection active. Stop processing the offending client's remaining requests as soon as corruption is detected.

This extends client protocol rejection and transport error containment. Automatic order cancellation on disconnect and order-book reconnection remain separate work.

## Rejection contract

Use the existing response type when a complete frame identifies a supported request. A protobuf decoding failure does not provide a trustworthy request ID: use `request_id=0` for this uncorrelated rejection and close the connection immediately after flushing it. Never recover identifiers from a protobuf object after `ParseFromString()` fails. A successfully decoded request rejected by existing validation keeps its real request ID and existing behavior.

| Input | Response | Connection handling |
| --- | --- | --- |
| Complete login frame with malformed protobuf | `AUTH_LOGIN_RESPONSE`, `LoginResponse(request_id=0, error_message="Malformed login request")` | Flush rejection, then close. |
| Complete insert frame with malformed protobuf | `EXEC_INSERT_ORDER_RESPONSE`, `InsertOrderResponse(request_id=0, error_message="Malformed insert request")` | Flush rejection, then close. |
| Complete cancel frame with malformed protobuf | `EXEC_CANCEL_ORDER_RESPONSE`, `CancelOrderResponse(request_id=0, order_id=0, error_message="Malformed cancel request")` | Flush rejection, then close. |
| Invalid frame length or EOF with an incomplete frame | Generic protocol rejection with no request ID | Flush rejection if the peer can still receive, then close. |
| Valid request with invalid credentials, permissions, or order fields | Existing request-specific response with the decoded request ID | Preserve the relevant existing validation policy. |
| Valid frame with an unsupported client message type | Existing unknown-message behavior | Close the client. |
| Clean EOF or reset with no usable write connection | No rejection can be delivered | Clean up only that connection. |

Zero is a fallback value in the current response schemas, not a reserved request ID. Clients must treat these malformed-request errors as terminal connection errors rather than assuming correlation with an outstanding request numbered zero.

The current protocol has no generic error response for bytes that cannot be identified as a request. To cover invalid framing, propose this additive contract in `proto/common.proto`:

- Add `PROTOCOL_REJECTION = 2` to `MessageType`; preserve all existing numeric values.
- Add `ProtocolRejection` with `string error_message = 1`, `optional int32 rejected_message_type = 2`, and `optional int64 request_id = 3`.
- Leave unavailable optional fields unset. A frame-length error normally has neither a reliable message type nor a request ID.
- Use stable public errors such as `"Invalid frame length"` or `"Incomplete frame"`; log diagnostic details on the server.

Clients using this new generic response need regenerated bindings. Existing typed rejection responses require no schema changes. Match the actual system test's expected response type when its assertions are available; server survival and receipt of a rejection are separate acceptance checks.

## Detect malformed input before side effects

Introduce a small shared input-error type, for example `ProtocolInputError`, carrying a reason and an optional known request message type. Place it in the connection package without importing Execution protobufs there.

In `src/execution/client_handler.py`, catch `google.protobuf.message.DecodeError` directly around parsing each login, insert, or cancel request. Convert it to the shared input error before authentication, session changes, internal-ID allocation, pending registration, or forwarding. Propagate that classified error to the transport boundary for rejection handling. Do not catch every application exception and label it malformed input.

A valid protobuf containing missing/default fields is not a decoding failure. Its normal validation path must continue producing the existing correlated response. Likewise, receiving only part of a TCP frame is not proof of corruption.

## Buffer and validate incoming frames

Keep the existing wire format: a four-byte unsigned big-endian length followed by a four-byte message type and protobuf payload. The declared length includes the message type and excludes the length prefix.

Add an incremental frame decoder in `src/connection/message_codec.py` and keep one instance per connection in `_ConnectionData`:

1. Buffer bytes across nonblocking reads instead of assuming `recv(4)` and `recv(length)` return complete data.
2. Once a full length prefix is present, require `MESSAGE_TYPE_BYTES <= length <= MAX_FRAME_LENGTH`. Use an explicit initial limit of 1 MiB for the declared length, subject to adjustment if a supported message requires more.
3. Reject an invalid length before waiting for or allocating its declared body. Do not try to resynchronize the corrupted byte stream.
4. Dispatch only complete frames. Support multiple complete frames in one read and retain an incomplete trailing frame. Process valid frames preceding a corrupt frame in order; stop at the corrupt frame and discard later frames from that connection.
5. Treat `BlockingIOError` as temporary lack of data. Clean EOF with an empty buffer is an ordinary disconnect; EOF with buffered frame bytes is an incomplete-frame error. A reset closes the connection directly.
6. Stop decoding/dispatching further frames from that client once rejection or closure starts. Bound buffered bytes and read chunk sizes; never use a blocking read-exact loop in the selector thread.

Keep `encode_message()` and the existing blocking `read_message()` helper compatible with existing callers. The production selector path should use the new incremental decoder. Cover the shared transport change with existing Order Book and codec checks.

## Catch errors at the connection boundary

In `TcpConnectionManager._read_from_socket()`, handle classified protocol errors from both frame decoding and request parsing in one place:

1. Log the connection and public error category.
2. Ask that connection's handler to construct a rejection through a new nonabstract hook such as `build_protocol_rejection(error)`, returning a message type and serialized payload, or no response.
3. `ExecutionClientHandler` implements the typed/generic mapping above and performs local rejection cleanup. Other handlers can retain a default close-only policy without importing Execution schemas or implementing a new abstract method.
4. Queue the encoded final response and close after it has flushed. If rejection construction fails, log and close that client without propagating the failure into the application loop.
5. Return to the selector loop. Do not re-raise the handled client-input error into `BaseApplication.run()`.

Retain a final defensive exception boundary around one connection's processing: log unexpected handler failures with their traceback, close that connection, and keep the loop running. These failures are internal errors, not automatically classified as malformed client requests. The error hook, response encoding, close callbacks, and cleanup callbacks must also be contained so a secondary exception cannot stop the server.

## Send the rejection before transport closure

The current sockets are nonblocking, and `sendall()` can fail after writing only a prefix. Add a bounded final-response buffer to the transport rather than calling the ordinary send helper and immediately closing:

- Store the encoded rejection bytes, current write offset, and a `close_after_flush` flag in `_ConnectionData`. Permit only one final response per connection.
- Mark the client closing, run its existing local cleanup, disable further reads/dispatch, and register write readiness.
- On `EVENT_WRITE`, call `send()` and advance by the returned byte count. Retain unwritten bytes across partial writes and `BlockingIOError`; do not serialize or resend the entire frame again.
- When the full frame is written, close the socket and invoke disconnect/factory callbacks once.
- On reset, broken pipe, zero-byte send, or another write failure, close without retrying the rejection. Use a short monotonic flush deadline, initially one second, so an unresponsive peer does not retain a closing connection indefinitely. Integrate the deadline with selector timeouts rather than sleeping.

This buffer is for the terminal rejection. A general queue for normal order responses and trade notifications is outside this plan. Delivery is attempted while the peer remains writable; receipt cannot be guaranteed after the peer disconnects.

## Preserve existing Execution cleanup

Reuse `_perform_cleanup()` to mark the client closed, clear unforwarded queued requests, detach its pending reply destinations, and detach trade routes. Keep pending operation context so already-forwarded inserts and cancellations can still complete internally.

Do not call `_close_client()` before queuing the final response: it requests immediate transport closure. For protocol rejection, perform local cleanup first and let the transport close after flushing. `on_disconnect()` remains cleanup-only and never asks the transport to close again.

Make `_close_socket()` idempotent, including calls made after a send failure or from a callback. Skip stale selector events for connections that have already closed or started rejecting. Preserve once-only disconnect/factory notification even if callbacks raise.

## Files and implementation order

| File | Change |
| --- | --- |
| `proto/common.proto` | Add the proposed generic rejection contract for unidentifiable frames. |
| `src/connection/protocol_error.py` | Define the classified input error without application protobuf dependencies. |
| `src/connection/message_codec.py` | Add the incremental frame decoder and explicit length limits. |
| `src/connection/connection_handler.py` | Add the default rejection-construction hook. |
| `src/connection/tcp_connection_manager.py` | Buffer reads, contain per-connection errors, drain the final response on write readiness, and close idempotently. |
| `src/execution/client_handler.py` | Classify protobuf decoding failures, construct rejection messages, and reuse cleanup without closing before flush. |
| `tests/test_message_codec.py` | Verify fragmented/coalesced frames and malformed lengths. |
| `tests/test_tcp_connection_manager.py` | Verify rejection flushing, repeated closure, callback failures, and survival of another connection. |
| `tests/execution/test_integration.py` | Verify typed/generic rejection bytes, cleanup, no forwarding, and continued service. |

Implement the rejection contract and error classification first. Add the decoder and transport rejection path, connect Execution's parsing/cleanup, then run focused and existing checks. Regenerate protobuf bindings with `bash build_proto.sh` before handler integration tests. Runtime code and protobuf definitions are not changed by this planning work.

## Acceptance tests

- Send a complete login, insert, and cancel frame with deliberately invalid protobuf bytes, such as an unterminated varint. Receive exactly one correctly typed nonempty error response, then EOF. Verify no authentication/session mutation, new pending operation, or order-book forwarding occurs for that request.
- Reject declared lengths below the four-byte message-type minimum and above the maximum using the generic response. Verify an incomplete frame followed by a peer write-half-close receives the generic rejection if its read side remains open.
- Split a valid frame at every header boundary and within its payload. It must be buffered and processed once, without a rejection. Multiple frames in one read must retain order.
- Send a corrupt frame followed by a valid order in the same write. Reject the corrupt request and do not execute the later order.
- Corrupt one client while another is logged in. Verify the healthy client can still insert and receive a response/trade notification; verify a new client can connect and log in afterward. Exercise the real selector loop rather than only direct handler calls.
- Force partial writes and temporary write backpressure while rejecting. Verify the full rejection frame is emitted once before closure. Force write failure and deadline expiry; verify they affect only that connection.
- Repeat close/disconnect notifications and inject a cleanup callback failure. Verify no uncaught exception, duplicate callback, or stale-event processing.
- Disconnect while a previously valid operation is pending. Verify its reply target is detached, its operation context survives, and a late acknowledgement still updates state without writing to the rejected client.
- Re-run component, session, trade-notification, explicit cancellation, codec, and shared transport tests. In the testing environment, run `test_server_survives_corrupted_connection` and assert both its expected rejection contract and continued service.
