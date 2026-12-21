# Changelog

## [0.1.0-alpha.9]

- Add `watch()` for files, images and live sources (HTTP(S), RTSP) with the OpenWatch Media runtime, and pipeline compressed live input under a negotiated count and size window.

## [0.1.0-alpha.8]

- Result and event reads throw `ErrorCode::Timeout` on deadline and preserve terminal failures after draining. Only clean end returns `std::nullopt`.
- Use OpenWatchClient, LiveStream and OpenWatchError. Successful send_vp9 calls return a sequence number directly. Binary decoders and replay buffers are internal.
- StreamEvent is a C++17 variant. Read it with std::visit or std::get_if and serialize it with event_to_json.
- Connection sessions own retry and replay state. The SDK reports server errors and checks moved-from handles.
