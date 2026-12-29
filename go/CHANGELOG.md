# Changelog

## [Unreleased]

- OpenWatch now uses the Respan Span-03 client. Existing imports, options, and methods work unchanged. Use `errors.Is` and `errors.As` for error checks. Messages now use the `span03` prefix.
- Video files upload to `/v1/streams/videos` (and `/uploads`, `/{id}`, `/results`), the uploads' own path under the streams API, instead of `/v1/videos`, which the gateway shares with the OpenAI Videos API. Request and response shapes are unchanged; `/v1/videos` stays served for earlier releases.

## [0.1.0-alpha.11]

- No changes. Version aligned with the Python and TypeScript fix release.

## [0.1.0-alpha.10]

- Ask a yes/no question by passing a string to `Watch`. Helpers for all six question types assign IDs in order and skip any explicit IDs.
- Existing `StreamConfig` calls still work. If your own interface declares `Watch`, `WatchImages` or `WatchWithOptions`, change its question parameter from `StreamConfig` to `any`.

## [0.1.0-alpha.9]

- Add `watch()` for files, images and live sources (HTTP(S), RTSP) with the OpenWatch Media runtime, and pipeline compressed live input under a negotiated count and size window.
- After a reconnect the stream resends the images that have no result yet (up to 256 images and 32 MiB), from the oldest, and names it as `image_base`. A duplicate result for an image already answered is acknowledged but not delivered.

## [0.1.0-alpha.8]

- Closing appends final state endings after the bounded live backlog. Both readers drain before returning the terminal error or `io.EOF`.
- Use the stream and filter APIs instead of replay buffers, raw messages, transition tables and test-only observation helpers. Use IsHTTPRetryStatus to check retry policy.
- One worker now owns reconnect, replay and shutdown. Frame submission uses a bounded channel and preserves sequence order across senders.
- Standalone server errors fail the stream. Unknown WebSocket close codes stop retries.
