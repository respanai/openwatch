# OpenWatch

OpenWatch lets you ask Span-03 questions about a video and read answers as they arrive. `watch()` uploads a file in its original format by default. To sample a video or RTSP camera locally and send VP9, set `encode_locally=True`. The SDK manages capture, timestamps and stream cleanup.

```python
async with OpenWatch() as client:
    async for result in client.watch("wildlife.mp4", questions=questions):
        print(result["t"], result["answers"])
```

Start with the [quickstart](docs/quickstart.md) for setup and examples in all six SDKs. Use `connect()` for your own frame loop, JPEG input or filtered events.

> **Source preview** · `watch()` requires this checkout. [Alpha.8](https://github.com/respanai/openwatch/releases/tag/v0.1.0-alpha.8) uses `connect()` with [Vp9Source](docs/guides/vp9-source.md#send-frames-to-an-existing-stream). Each SDK defaults to `https://gateway.respan.ai`.

| Runtime | Architecture | Guide |
|---|---|---|
| **Python** | Pure Python 3.11+ (`asyncio` + `httpx` + `websockets`, zero FFI/native build) | [Python SDK](docs/sdks/python.md) |
| **TypeScript** | ESM (Node 22.4+, browsers, edge, WebCodecs VP9) | [TypeScript SDK](docs/sdks/typescript.md) |
| **Go** | Pure Go 1.22+ (`CGO_ENABLED=0`, goroutines + WebSocket) | [Go SDK](docs/sdks/go.md) |
| **Java 17+** | Pure JDK 17+ (`java.net.http.HttpClient` + `WebSocket`, zero dependencies, zero JNI) | [Java SDK](docs/sdks/java.md) |
| **C++17** | Pure native C++17 (CMake + `IXWebSocket` + `nlohmann/json` + OpenSSL + libcurl) | [C++ SDK](docs/sdks/cpp.md) |
| **Rust** | Pure native Rust (`tokio` + `tokio-tungstenite` + `reqwest`) | [Rust SDK](docs/sdks/rust.md) |
| **Shared Spec** | 50 signal cases + Span-03 v2 protocol vectors + shared scenario mock server | [Spec](docs/reference/spec.md) |

Media is included in the SDK setup. See [runtime delivery and offline use](docs/guides/vp9-source.md). Default compressed camera and HLS forwarding requires the [new gateway protocol](spec/ingress-forwarding.md). Until the gateway supports it, use local VP9 for RTSP.

## Documentation

Read the docs at **[openwatch.dev/docs](https://openwatch.dev/docs/)**. Their source is [`docs/`](docs/), which
reads the same here on GitHub.

- [Quickstart](docs/quickstart.md): set an API key, open a stream, push frames and read answers
- [Watches](docs/concepts/watches.md): plain-English questions and the six watch types (`yes_no`, `moment`, `choice`, `count`, `boxes`, `points`)
- [Events and values](docs/concepts/events.md) and [Filters](docs/concepts/filters.md): `stream.events()`, `stream.values` and the eight filter parameters
- [Sources and formats](docs/guides/sources-and-formats.md), [Encode VP9 locally](docs/guides/local-vp9.md) and [Capture with Vp9Source](docs/guides/vp9-source.md)
- [Browser and Next.js proxy](docs/guides/browser-proxy.md): keep API keys on the server
- [Architecture](docs/reference/architecture.md) and the [shared spec](docs/reference/spec.md)

API keys, billing, quotas and the raw HTTP and WebSocket API reference for Span-03 are at
[respan.ai/docs](https://respan.ai/docs).

## Tracking image results

When sending images through ingress, use the optional source index on each result to match it to an input. The ordinary `seq` indexes encoded frames and remains the acknowledgement cursor. When the encoder is busy it can replace a queued image with a newer one. Check the cumulative drop counts during streaming and after closing the stream.

| SDK | Input index | Drop counts by reason |
|---|---|---|
| Python | `result.get("client_seq")` | `stream.dropped_frames` |
| TypeScript | `result.client_seq` | `stream.droppedFrames` |
| Go | `result.ClientSeq` | `stream.DroppedFrames()` |
| Java | `result.clientSeq()` | `stream.droppedFrames()` |
| C++ | JSON field `client_seq` | `stream.dropped_frames()` |
| Rust | `result.client_seq` | `stream.dropped_frames()` |

On reconnect, the SDK sends the number of previously attempted images as `image_base`. Updated transparent gateways use this to keep input numbering continuous across sockets, including skipped images. Older gateways may restart numbering at zero. Explicit image mode preserves the count across reconnects while the same bridge session is retained. Older servers and VP9 streams can omit the input index. The counters reflect received notifications only. Reasons include `encoder_busy`, `not_ready`, `decode_failed`, `unsupported_format` and `replay_full`. If the socket closes abnormally while draining, read through the queued results to observe the terminal transport error.

## License

Apache-2.0
