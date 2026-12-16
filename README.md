# OpenWatch

**The real-time video streaming runtime for AI.**

Raw frame-by-frame vision outputs flicker, drop, and carry no application state. **OpenWatch** is
the non-invasive perception runtime you plug straight into your existing video pipeline — turning
continuous video frames into typed events, debounced state transitions, queryable timelines, and
deterministic offline replays **without hijacking your main loop**.

Keep full control of your capture loop (OpenCV `cv2`, Pillow, LiveKit/WebRTC, ROS, FFmpeg, or
browser `<video>`/`<canvas>`), push frames into `client.live.connect()`, and let OpenWatch handle
full-duplex WebSocket streaming, reconnects, backpressure, temporal filtering, follow-up `ask()`
queries, and agent memory. Powered out of the box by **Span-03** (Respan's real-time video
understanding model), with identical Python and TypeScript runtimes pinned by a shared conformance
spec in [`spec/`](spec).

> **Alpha release** · [Download v0.1.0-alpha.6 for all six SDKs](https://github.com/respanai/openwatch/releases/tag/v0.1.0-alpha.6).
> Each SDK defaults to `https://gateway.respan.ai`. Python uses version `0.1.0a6`.

| Runtime | Architecture | Guide |
|---|---|---|
| **Python** | Pure Python 3.11+ (`asyncio` + `httpx` + `websockets`, zero FFI/native build) | [Python SDK](docs/sdks/python.md) |
| **TypeScript** | Pure zero-dependency ESM (Node 22.4+, browsers, edge, WebCodecs VP9) | [TypeScript SDK](docs/sdks/typescript.md) |
| **Go** | Pure Go 1.22+ (`CGO_ENABLED=0`, goroutines + WebSocket) | [Go SDK](docs/sdks/go.md) |
| **Java 17+** | Pure JDK 17+ (`java.net.http.HttpClient` + `WebSocket`, zero dependencies, zero JNI) | [Java SDK](docs/sdks/java.md) |
| **C++17** | Pure native C++17 (CMake + `IXWebSocket` + `nlohmann/json` + OpenSSL) | [C++ SDK](docs/sdks/cpp.md) |
| **Rust** | Pure native Rust (`tokio` + `tokio-tungstenite` + `reqwest`) | [Rust SDK](docs/sdks/rust.md) |
| **Shared Spec** | 50 signal cases + Span-03 v3 protocol vectors + shared scenario mock server | [Spec](docs/reference/spec.md) |

To capture an RTSP camera or video file, see [Capture with Vp9Source](docs/guides/vp9-source.md). All six server SDKs support the optional native GStreamer worker
with FFmpeg fallback. For browser frames, OpenCV and CLI examples, see
[Encode VP9 locally](docs/guides/local-vp9.md).

## Documentation

Read the docs at **[openwatch.dev/docs](https://openwatch.dev/docs/)**. Their source is [`docs/`](docs/), which
reads the same here on GitHub.

- [Quickstart](docs/quickstart.md): set an API key, open a stream, push frames and read answers
- [Watches](docs/concepts/watches.md): plain-English questions and the six watch types (`yes_no`, `moment`, `choice`, `number`, `box`, `point`)
- [Events and values](docs/concepts/events.md) and [Filters](docs/concepts/filters.md): `stream.events()`, `stream.values` and the eight filter parameters
- [Sources and formats](docs/guides/sources-and-formats.md), [Encode VP9 locally](docs/guides/local-vp9.md) and [Capture with Vp9Source](docs/guides/vp9-source.md)
- [Browser and Next.js proxy](docs/guides/browser-proxy.md): keep API keys on the server
- [Architecture](docs/reference/architecture.md) and the [shared spec](docs/reference/spec.md)

API keys, billing, quotas and the raw HTTP and WebSocket API reference for Span-03 are at
[respan.ai/docs](https://respan.ai/docs).

## License

Apache-2.0
