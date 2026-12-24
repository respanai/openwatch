# Changelog

## [Unreleased]

- Video files upload to `/v1/streams/videos` (and `/uploads`, `/{id}`, `/results`), the uploads' own path under the streams API, instead of `/v1/videos`, which the gateway shares with the OpenAI Videos API. Request and response shapes are unchanged; `/v1/videos` stays served for earlier releases.

## [0.1.0-alpha.11]

- No changes. Version aligned with the Python and TypeScript fix release.

## [0.1.0-alpha.10]

- Ask a yes/no question by passing a string to `watch`. Helpers for all six question types assign IDs in order and skip any explicit IDs.
- Pass a string, a `Question`, a vector of questions or a full `StreamConfig` to the watch methods.

## [0.1.0-alpha.9]

- Add `watch()` for files, images and live sources (HTTP(S), RTSP) with the OpenWatch Media runtime, and pipeline compressed live input under a negotiated count and size window.

## [0.1.0-alpha.8]

- `receive_event` now returns `Result<Option<StreamEvent>>`. Both readers distinguish `Timeout` from clean end and preserve failures across calls.
- Import supported types from the crate root. Implementation modules, replay buffers and conformance helpers are private. Successful VP9 sends return Result<u64>.
- Stream shutdown coordinates concurrent callers. Frame and pong writes have independent timeouts.
- Unknown WebSocket close codes now produce protocol errors. Event locations use the wire keys where and box.
