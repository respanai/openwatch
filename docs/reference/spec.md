# OpenWatch Shared Specification (`spec/`)

OpenWatch maintains **six pure-native SDKs** (Python, TypeScript, Go, Java 17+, C++17, Rust) with
zero FFI/JNI packaging overhead. Behavioral parity across all six runtimes is enforced by this
single shared specification directory in CI.

## Contents

- [`spec/signals/`](../../spec/signals/) — **50 golden test cases** covering the 8 canonical client-side filter
  parameters (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`,
  `min_conf`) across `state`, `event`, `count`, and `location` signals.
- [`spec/protocol/`](../../spec/protocol/) — Shared Span-03 v3 wire & lifecycle contract:
  - [`vp9.json`](../../spec/protocol/vp9.json) — VP9 uncompressed header inspection, `seq:u64 | VP9` binary framing, and invalid wire rejection.
  - [`replay_buffer.json`](../../spec/protocol/replay_buffer.json) — Keyframe-first invariant, mid-GOP ack snapping, replay snapping, monotonic `client_ack`, and GOP-aligned capacity eviction.
  - [`close_codes.json`](../../spec/protocol/close_codes.json) — Canonical WebSocket close-code policy (`1000`, `1001`, `1006`, `1011`, `4001`, `4004`, `4009`, `4400`, `4402`).
  - [`http_errors.json`](../../spec/protocol/http_errors.json) — HTTP status and error-code mapping to typed SDK errors and retryability.
  - [`state_machine.json`](../../spec/protocol/state_machine.json) — Explicit connection state machine (`connecting`, `open`, `reconnecting`, `closing`, `closed`, `failed`) and reconnect invariants.
  - [`questions.json`](../../spec/protocol/questions.json) — Serialization and validation vectors for all 6 Span-03 v3 question kinds.
- [`spec/mock-server/server.mjs`](../../spec/mock-server/server.mjs) — Zero-dependency standalone Span-03 v3
  HTTP + RFC 6455 WebSocket scenario server runnable with `node spec/mock-server/server.mjs --port 0`.
  Supports all 12 cross-SDK scenarios: `normal`, `send_image`, `drop_1011_once`,
  `replay_duplicate_result`, `ack_then_drop_loop`, `fatal_on_connect_4001`,
  `permanent_4001_on_reconnect`, `clean_close_1000`, `bad_answer`, `malformed_message`,
  `cold_start_429`, and `one_time_token`.
