# OpenWatch docs

OpenWatch turns a stream of video frames into typed answers, debounced events and a timeline you can query. You keep
your own capture loop and push frames. An SDK streams them to Span-03, Respan's real-time video understanding model,
and filters the answers on the client.

Read these docs at [openwatch.dev/docs](https://openwatch.dev/docs/) or here on GitHub. This folder is their only
source: a change to an SDK updates its pages in the same pull request.

## Start here

- [Quickstart](quickstart.md): set an API key, open a stream, push frames and read answers.
- [Questions](concepts/watches.md): the plain-English questions a stream answers, and their six types.
- [Events and values](concepts/events.md) and [Filters](concepts/filters.md): turn flickering per-frame answers into
  stable state.

## Working with video

- [Capture and encode frames](guides/sources-and-formats.md) or [stream a video file](guides/vp9-source.md).
- [Verify detections and inspect timelines](concepts/features.md).
- [Connect a browser through your application server](guides/browser-proxy.md).

## SDKs

| SDK | Built on | Guide |
|---|---|---|
| Python | Python 3.11+ with `asyncio`, `httpx` and `websockets` | [Python](sdks/python.md) |
| TypeScript | Zero-dependency ESM for Node 22.4+, browsers and edge runtimes | [TypeScript](sdks/typescript.md) |
| Go | Go 1.22+, `CGO_ENABLED=0` | [Go](sdks/go.md) |
| Java | JDK 17+ `HttpClient` and `WebSocket`, no dependencies | [Java](sdks/java.md) |
| C++ | C++17 with CMake, IXWebSocket, nlohmann/json and OpenSSL | [C++](sdks/cpp.md) |
| Rust | `tokio`, `tokio-tungstenite` and `reqwest` | [Rust](sdks/rust.md) |

All six pass the same [shared spec](reference/spec.md): 50 filter cases, protocol vectors and a scenario mock server.

## The hosted service

API keys, billing, quotas, Span-03 model limits and the raw HTTP and WebSocket API reference are documented at
[respan.ai/docs](https://respan.ai/docs).
