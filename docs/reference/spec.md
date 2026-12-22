# OpenWatch Shared Specification (`spec/`)

OpenWatch maintains **six pure-native SDKs** (Python, TypeScript, Go, Java 17+, C++17, Rust) with
zero FFI/JNI packaging overhead. Behavioral parity across all six runtimes is enforced by this
single shared specification directory in CI.

## Contents

- [`spec/signals/`](../../spec/signals/) — **50 golden test cases** covering the 8 canonical client-side filter
  parameters (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`,
  `min_conf`) across `state`, `event`, `count`, and `location` signals.
- [`spec/protocol/`](../../spec/protocol/) — Shared Span-03 protocol v2 wire & lifecycle contract:
  - [`vp9.json`](../../spec/protocol/vp9.json) — VP9 uncompressed header inspection, `seq:u64 | t_ms:u64 | VP9` binary framing, and invalid wire rejection.
  - [`replay_buffer.json`](../../spec/protocol/replay_buffer.json) — Keyframe-first invariant, mid-GOP ack snapping, replay snapping, monotonic `client_ack`, and GOP-aligned capacity eviction.
  - [`image_resend.json`](../../spec/protocol/image_resend.json) — Buffered image replay and resume offsets after a disconnect.
  - [`close_codes.json`](../../spec/protocol/close_codes.json) — Canonical WebSocket close-code policy (`1000`, `1001`, `1006`, `1011`, `4001`, `4004`, `4009`, `4400`, `4402`, `4408`, `4413`). A code not listed reconnects within the hold window.
  - [`http_errors.json`](../../spec/protocol/http_errors.json) — HTTP status and error-code mapping to typed SDK errors and retryability.
  - [`state_machine.json`](../../spec/protocol/state_machine.json) — Explicit connection state machine (`connecting`, `open`, `reconnecting`, `closing`, `closed`, `failed`) and reconnect invariants.
  - [`questions.json`](../../spec/protocol/questions.json) — Serialization and validation vectors for all 6 Span-03 protocol v2 question kinds.
- [`spec/mock-server/server.mjs`](../../spec/mock-server/server.mjs) — Zero-dependency standalone Span-03 protocol v2
  HTTP + RFC 6455 WebSocket scenario server runnable with `node spec/mock-server/server.mjs --port 0`.
  Cross-SDK scenarios include `normal`, `send_image`, `image_lost_in_transit`, `drop_1011_once`,
  `replay_duplicate_result`, `ack_then_drop_loop`, `fatal_on_connect_4001`,
  `permanent_4001_on_reconnect`, `clean_close_1000`, `bad_answer`, `malformed_message`,
  `cold_start_429`, `one_time_token`, `ack_window_warning`, `close_4408` and `unknown_close_once`.

## Acks

The SDK acks results with `{"type":"ack","seq":N}`, where `N` is the last result's
`seq` plus one: it has every result below `N`. It acks every second or every 32
results, whichever comes first, keeps acking while draining, acks once more before
`{"type":"end"}`, and reattaches with `?ack=N`. A `warning` message such as
`ack_window_full` never ends the stream. Close `4408` (no ack for 60 s) is final.

## VP9 streaming protocol v2

Create the stream with `POST /v1/streams`. Supply a model name or a pinned build, the longer edge in pixels (`res`), and your questions. Set the sampling rate locally on your source.

Each binary message contains two unsigned 64-bit big-endian integers followed by one raw VP9 frame of at most 1 MiB. Start `seq` at zero with a keyframe. Increase it by one for each new frame. Set `t_ms` to the elapsed milliseconds since the stream began. New frames must have strictly increasing timestamps. Gaps are allowed. An equal or earlier timestamp on a new frame closes the socket with code `4400`. Replay must preserve the original sequence, timestamp and payload.

The default send methods use the local monotonic clock. For prerecorded video, subtract the first presentation timestamp and convert the difference to milliseconds. For example, send a frame at 731 ms using one of these calls.

| SDK | Call |
| --- | --- |
| Python | `await stream.send_vp9(frame, t_ms=731)` |
| TypeScript | `stream.sendVp9(frame, 731)` |
| Go | `stream.SendVP9At(frame, 731)` |
| Java | `stream.sendVp9(frame, 731L)` |
| Rust | `stream.send_vp9_at(frame, 731)?` |
| C++ | `stream.send_vp9(frame, 731)` for a byte vector |

## Matching results to input images

Use the optional `client_seq` field on image results to look up the image by the
zero-based index returned from the send call. The origin assigns `seq` after
encoding, so skipped images can make these numbers differ. A `dropped` notification
adds its positive `count` to the cumulative counter for its `reason`. These totals
describe notifications received by this SDK. A disconnect may prevent delivery.

SDK reconnect attempts start after 200 ms. The delay doubles up to 3 seconds and stays within the server hold window.

The first accepted input fixes the stream mode. Sending encoded images and raw VP9 on the same stream is invalid. A rejected input consumes no sequence number.

Each SDK keeps the images it sent that have no result yet, up to 256 images and
32 MiB (the oldest go first). A result naming `client_seq` k answers every image up to
k: results come in input order, so an earlier image without one was dropped. On a
transparent reconnect, `image_base` names the oldest image kept (or the number sent,
if every one was answered), even when it is 0, and `image_elapsed_ms` carries the
elapsed time. The SDK then resends the kept images in order before any new one. The
gateway skips the ones it already received and encodes the ones lost with the old
socket. A result for an image already answered, which an older gateway can send, is
acknowledged but not delivered. The [image resend cases](../../spec/protocol/image_resend.json)
pin this down for every SDK. Replayed results from a previous attachment and direct
VP9 results may lack `client_seq`.

After sending `end`, read through all queued results. An abnormal WebSocket
closure before `ended` surfaces as a terminal transport error after those results.

## Failures and retries

All six SDKs use the [HTTP error categories](../../spec/protocol/http_errors.json)
and [WebSocket close actions](../../spec/protocol/close_codes.json). Native exception
and enum names vary across SDKs. HTTP 429, 500, 502, 503 and 504 are retryable.
Other 5xx statuses, including 520, report a server error without automatic retry.
Stream creation retries only 429 and 503 with the same idempotency key.
Stream deletion makes one best-effort attempt.

A server error before the initial acknowledgement or during reattachment
preserves its cause, including exhausted credits. Closing during reconnect
with unsent frames or a failed image write reports a transport failure.
Closing a socket does not confirm that the gateway processed an image.
A drain timeout leaves the stream in the failed state.

## Reading results and events

A receive deadline only limits the current read. Zero checks for an immediately
available item. An empty open queue reports a timeout. After the queue drains,
a clean shutdown returns the language's end marker and a failed shutdown reports
its error on every read. Final state endings follow the live event backlog even
at capacity. See [receive deadlines](architecture.md#receive-deadlines-and-end-of-stream)
for the return types and errors in each SDK.
