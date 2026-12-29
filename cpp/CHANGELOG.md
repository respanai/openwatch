# Changelog

## [Unreleased]

- Video files upload to `/v1/streams/videos` (and `/uploads`, `/{id}`, `/results`), the uploads' own path under the streams API, instead of `/v1/videos`, which the gateway shares with the OpenAI Videos API. Request and response shapes are unchanged; `/v1/videos` stays served for earlier releases.

## [0.1.0-alpha.11]

- No changes. Version aligned with the Python and TypeScript fix release.

## [0.1.0-alpha.10]

- Ask a yes/no question by passing a string to `watch`. Helpers for all six question types assign IDs in order and skip any explicit IDs.
- Keep passing JSON configurations or use `Question` factories. File uploads apply the default model and resolution to questions-only configurations. Use `Question::yes_no` for prompts that look like JSON.

## [0.1.0-alpha.9]

- Add `watch()` for files, images and live sources (HTTP(S), RTSP) with the OpenWatch Media runtime, and pipeline compressed live input under a negotiated count and size window.

## [0.1.0-alpha.8]

- Result and event reads throw `ErrorCode::Timeout` on deadline and preserve terminal failures after draining. Only clean end returns `std::nullopt`.
- Use OpenWatchClient, LiveStream and OpenWatchError. Successful send_vp9 calls return a sequence number directly. Binary decoders and replay buffers are internal.
- StreamEvent is a C++17 variant. Read it with std::visit or std::get_if and serialize it with event_to_json.
- Connection sessions own retry and replay state. The SDK reports server errors and checks moved-from handles.
