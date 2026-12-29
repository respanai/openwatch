# OpenWatch docs

OpenWatch alpha.12 lets you ask Span-03 questions about live or recorded video. Pass a file, image or supported live source to `watch()` and read the answers for each processed frame. Use a plain string for a yes/no question or give each question an ID to track multiple answers. In Python, choose `OpenWatch` for a regular loop or `AsyncOpenWatch` for async code. Use `connect()` to send frames yourself or enable filters for stable values, events and timelines.

Read these docs at [openwatch.dev/docs](https://openwatch.dev/docs/) or here on GitHub. This folder is their only
source: a change to an SDK updates its pages in the same pull request.

OpenWatch uses the [Respan SDKs](reference/architecture.md#respan-adapters) for Span-03 requests. File uploads use `/v1/streams/videos` in alpha.12. Keep using the same OpenWatch imports, `watch()` calls and gateway base URL.

## Start here

- [Quickstart](quickstart.md): install an SDK and ask questions about a video.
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
| Python | Python 3.11–3.14 with `asyncio`, `httpx` and `websockets` | [Python](sdks/python.md) |
| TypeScript | ESM for Node 22.12+, browsers and edge runtimes | [TypeScript](sdks/typescript.md) |
| Go | Go 1.22+, `CGO_ENABLED=0` | [Go](sdks/go.md) |
| Java | JDK 17+ `HttpClient` and `WebSocket` | [Java](sdks/java.md) |
| C++ | C++17 with CMake, IXWebSocket, nlohmann/json and OpenSSL | [C++](sdks/cpp.md) |
| Rust | `tokio`, `tokio-tungstenite` and `reqwest` | [Rust](sdks/rust.md) |

All six pass the same [shared spec](reference/spec.md): 50 filter cases, protocol vectors and a scenario mock server.

## The hosted service

API keys, billing, quotas, Span-03 model limits and the raw HTTP and WebSocket API reference are documented at
[respan.ai/docs](https://www.respan.ai/docs/span-03/overview).
