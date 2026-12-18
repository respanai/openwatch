# Changelog

## [0.1.0-alpha.8] (unreleased)

- `receive_event` now returns `Result<Option<StreamEvent>>`. Both readers distinguish `Timeout` from clean end and preserve failures across calls.
- Import supported types from the crate root. Implementation modules, replay buffers and conformance helpers are private. Successful VP9 sends return Result<u64>.
- Stream shutdown coordinates concurrent callers. Frame and pong writes have independent timeouts.
- Unknown WebSocket close codes now produce protocol errors. Event locations use the wire keys where and box.
