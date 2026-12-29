# OpenWatch

OpenWatch lets you ask Span-03 questions about a video and read answers as they arrive. `watch()` uploads a file in its original format by default. To sample a video or RTSP camera locally and send VP9, set `encode_locally=True`. The SDK manages capture, timestamps and stream cleanup.

OpenWatch uses the [Respan SDKs](docs/reference/architecture.md#respan-adapters) for Span-03 requests. File uploads use `/v1/streams/videos` in alpha.12. Keep using the same OpenWatch imports, `watch()` calls and gateway base URL.

## Ask a question

Install [OpenWatch alpha.12](https://github.com/respanai/openwatch/releases/tag/v0.1.0-alpha.12), set `RESPAN_API_KEY` on your server and save a clip as `wildlife.mp4`.

```sh
python -m pip install "openwatch==0.1.0a12"
```

```python
from openwatch import OpenWatch

with OpenWatch() as client:
    for result in client.watch("wildlife.mp4", "Is an animal visible?"):
        print(result.t, result.answers)
```

A string asks a yes/no question. To [ask several questions](docs/quickstart.md#ask-several-questions-at-once), give each one an ID and match it to the `question` field in the answers. The [quickstart](docs/quickstart.md) shows all six languages. Python also offers [`AsyncOpenWatch`](docs/sdks/python.md#async-applications). Use `connect()` for your own frame loop, timestamps or filtered events.

The default gateway is `https://gateway.respan.ai`.

| Runtime | Install alpha.12 | Guide |
|---|---|---|
| Python 3.11–3.14 | `python -m pip install "openwatch==0.1.0a12"` | [Python SDK](docs/sdks/python.md) |
| TypeScript (Node.js 22.12+ or browser) | `npm install openwatch@0.1.0-alpha.12` | [TypeScript SDK](docs/sdks/typescript.md) |
| Go 1.22+ | `go get github.com/respanai/openwatch/go@v0.1.0-alpha.12` | [Go SDK](docs/sdks/go.md) |
| Java 17+ | Maven Central · `dev.openwatch:openwatch:0.1.0-alpha.12` | [Java SDK](docs/sdks/java.md) |
| C++17 | [CMake FetchContent](docs/sdks/cpp.md#install-with-cmake) · `v0.1.0-alpha.12` | [C++ SDK](docs/sdks/cpp.md) |
| Rust | `cargo add openwatch@=0.1.0-alpha.12` | [Rust SDK](docs/sdks/rust.md) |

OpenWatch sets up [Media](docs/guides/vp9-source.md#install-openwatch-media) automatically. Forwarding compressed RTSP or HLS requires a gateway that [confirms the input format](spec/ingress-forwarding.md). For RTSP on gateways without this support, enable [local VP9](docs/quickstart.md#encode-a-local-file-or-rtsp-camera-as-vp9).

## Documentation

Read the docs at **[openwatch.dev/docs](https://openwatch.dev/docs/)**. Their source is [`docs/`](docs/), which
reads the same here on GitHub.

- [Quickstart](docs/quickstart.md): install an SDK, watch a video and read answers
- [Watches](docs/concepts/watches.md): plain-English questions and the six watch types (`yes_no`, `moment`, `choice`, `count`, `boxes`, `points`)
- [Events and values](docs/concepts/events.md) and [Filters](docs/concepts/filters.md): `stream.events()`, `stream.values` and the eight filter parameters
- [Sources and formats](docs/guides/sources-and-formats.md), [Encode VP9 locally](docs/guides/local-vp9.md) and [Capture with Vp9Source](docs/guides/vp9-source.md)
- [Browser and Next.js proxy](docs/guides/browser-proxy.md): keep API keys on the server
- [Architecture](docs/reference/architecture.md) and the [shared spec](docs/reference/spec.md)

API keys, billing, quotas and the raw HTTP and WebSocket API reference for Span-03 are at
[respan.ai/docs](https://www.respan.ai/docs/span-03/overview).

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

On reconnect, the SDK resends [buffered images awaiting results](docs/reference/spec.md#matching-results-to-input-images), oldest first. It retains up to 256 images or 32 MiB, whichever limit comes first. Older servers and VP9 streams can omit the input index. The counters reflect received notifications only. Reasons include `encoder_busy`, `not_ready`, `decode_failed`, `unsupported_format` and `replay_full`. If the socket closes abnormally while draining, read through the queued results to observe the terminal transport error.

## License

Apache-2.0
