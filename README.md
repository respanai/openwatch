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
| **Python** | Pure Python 3.11+ (`asyncio` + `httpx` + `websockets`, zero FFI/native build) | [Python SDK](python/README.md) |
| **TypeScript** | Pure zero-dependency ESM (Node 22.4+, browsers, edge, WebCodecs VP9) | [TypeScript SDK](js/README.md) |
| **Go** | Pure Go 1.22+ (`CGO_ENABLED=0`, goroutines + WebSocket) | [Go SDK](go/README.md) |
| **Java 17+** | Pure JDK 17+ (`java.net.http.HttpClient` + `WebSocket`, zero dependencies, zero JNI) | [Java SDK](java/README.md) |
| **C++17** | Pure native C++17 (CMake + `IXWebSocket` + `nlohmann/json` + OpenSSL) | [C++ SDK](cpp/README.md) |
| **Rust** | Pure native Rust (`tokio` + `tokio-tungstenite` + `reqwest`) | [Rust SDK](rust/README.md) |
| **Shared Spec** | 50 signal cases + Span-03 v3 protocol vectors + shared scenario mock server | [Spec](spec/README.md) |

To capture an RTSP camera or video file, see [Local VP9 capture](media/README.md). All six server SDKs support the optional native GStreamer worker
with FFmpeg fallback. For browser frames, OpenCV and CLI examples, see
[Encode VP9 locally](docs/local-vp9.md).

## Install OpenWatch Media

For local file and RTSP capture, install the optional GStreamer runtime alongside the SDK.

```sh
python -m pip install "openwatch[media]==0.1.0a6"
# Or, for Node.js
npm install openwatch openwatch-media
```

npm downloads one optional runtime for the host OS and Node.js architecture.
Keep optional dependencies enabled. When upgrading from the combined package,
update both `openwatch` and `openwatch-media` together.

Go, Java, Rust and C++ use the same executable. Download the appropriate
[release ZIP](https://github.com/respanai/openwatch/releases/tag/v0.1.0-alpha.6),
verify it against `SHA256SUMS`, extract it and add the entire `bin` directory
to PATH. Keep the plugins and libraries beside the executable. All six SDKs
also accept an absolute executable path in `OPENWATCH_MEDIA_BIN`.

## API base URL

All six SDKs, including the Python and TypeScript `V3Client` and the Next.js proxy,
use the first nonblank value in this order.

1. The base URL passed to the client or proxy.
2. The `OPENWATCH_BASE_URL` environment variable, when available.
3. `https://gateway.respan.ai`.

Use the API root without `/v1`. The SDK trims whitespace and trailing slashes and
keeps any proxy path prefix. In a browser, pass `baseUrl` directly. For v3 streams,
the selected gateway returns the WebSocket URL.

If you used `SPAN03_BASE_URL`, move its value to `OPENWATCH_BASE_URL` before upgrading.

## Quickstart

Set your Respan API key once:

```bash
export RESPAN_API_KEY="your_respan_api_key"
```

### 1. Live streaming (`client.live.connect`)

Open a stream with your **watches**, push frames from your own loop, and read per-frame decisions:

**Python**

```python
import asyncio
from openwatch import OpenWatch

watches = {
    "door_open": {"type": "yes_no", "text": "the door is open"},
    "queue_len": {"type": "number", "text": "people waiting in line"},
}


async def main() -> None:
    async with OpenWatch() as client, client.live.connect(watches=watches) as stream:
        # Push OpenCV (np.ndarray), Pillow (PIL.Image), JPEG/PNG/WebP bytes,
        # LiveKit/PyAV VideoFrame, or a source iterator (LiveStream, OpenCVSource):
        await stream.send(frame)

        result = await stream.receive()
        print(result.t, result.values())


asyncio.run(main())
```

**TypeScript**

```ts
import { OpenWatch } from "openwatch";

const watches = {
  door_open: { type: "yes_no", text: "the door is open" },
  queue_len: { type: "number", text: "people waiting in line" },
} as const;

const client = new OpenWatch(); // reads RESPAN_API_KEY
const stream = await client.live.connect({ watches });

// Push Uint8Array/Blob bytes, <video>, <canvas>, OffscreenCanvas, ImageBitmap, or VideoFrame:
await stream.send(frame);

const result = await stream.receive();
console.log(result?.t, result?.answers);

await stream.close();
```

Want debounced alerts instead of raw per-frame results? Pass `filters` and consume
`stream.events()` + `stream.values` — see [Events](docs/events.md) and [Filters](docs/filters.md).

### 2. Analyze a recorded video (`client.analyze_video`)

For pre-recorded MP4/MOV/WebM files (up to 100 MiB), upload to a Span-03 video job
(`POST /v1/streams` → `PUT /v1/streams/{id}/video` → cursor-paginated `GET /v1/streams/{id}`):

**Python**

```python
from pathlib import Path
from openwatch import OpenWatch

async with OpenWatch() as client:
    analysis = await client.analyze_video(Path("clip.mp4"), watches, fps=5.0)
    for frame in analysis.frames:
        print(frame.t, frame.answers)

    frame0_jpg = await client.get_stream_frame(analysis.video_id, 0)
    print(len(frame0_jpg))
```

**TypeScript**

```ts
import { readFile } from "node:fs/promises";
import { OpenWatch } from "openwatch";

const client = new OpenWatch();
const analysis = await client.analyzeVideo(await readFile("clip.mp4"), watches, { fps: 5 });
for (const frame of analysis.frames) {
  console.log(frame.t, frame.answers);
}

const frame0Jpg = await client.getStreamFrame(analysis.video_id, 0);
console.log(frame0Jpg.byteLength);
```

## Architecture

```mermaid
flowchart TD
    subgraph L1["1. Host Media & Capture (Language-Native Ecosystem)"]
        direction LR
        PY["Python<br/>cv2 · PIL · PyAV · GStreamer"]
        TS["TypeScript<br/>video · canvas · WebCodecs"]
        GO["Go<br/>GoCV · Pion · GStreamer"]
        JAVA["Java 17+<br/>JavaCV · BufferedImage · gst1-java"]
        CPP["C++17<br/>OpenCV · GStreamer · ROS2"]
        RS["Rust<br/>gstreamer-rs · ffmpeg-next"]
    end

    subgraph L2["2. Six Pure-Native SDKs (Zero FFI · Shared spec/ Contract)"]
        direction LR
        SDKS["Each SDK natively implements:<br/>• Native async/thread HTTP + WebSocket v3<br/>• VP9 header parser + 5m keyframe ReplayBuffer<br/>• Explicit reconnect & close-code state machine<br/>• 8-Filter Engine (50/50 spec/signals + spec/protocol)<br/>• send_vp9() (direct) and send_image() (edge ingress)"]
    end

    subgraph L3["3. Optional Edge Media Ingress (Only When Client Has No Local VP9)"]
        ING["span-ingress (Cloudflare Worker + Container)<br/>Edge Auth · Durable Object Shard<br/>GStreamer vp9enc · 5m Replay Buffer"]
    end

    SPAN["4. Span-03 v3 Model Server<br/>POST /v1/streams · WSS /v1/streams/{id}/ws<br/>Binary: seq:u64 | VP9 · JSON: results & acks"]

    PY --> SDKS
    TS --> SDKS
    GO --> SDKS
    JAVA --> SDKS
    CPP --> SDKS
    RS --> SDKS

    SDKS <-->|"raw VP9 via send_vp9()"| SPAN
    SDKS <-->|"JPEG / PNG via send_image()"| ING
    ING <-->|"raw VP9"| SPAN
```

| Layer | What it solves |
|---|---|
| **Frame Inputs & Pipeline Hooks** | Push OpenCV `cv2`/NumPy arrays, Pillow `PIL.Image`, PyAV/LiveKit `VideoFrame`, FFmpeg `LiveStream`/`Webcam`, browser `<video>`/`<canvas>`/`ImageBitmap`/`VideoFrame`, or raw JPEG/PNG/WebP bytes straight into `stream.send(frame)`, with optional `max_fps` pacing, `transform` hooks, and built-in `stream.ring` FrameSync. |
| **Watches** | Ask plain-English questions (`yes_no`, `moment`, `choice`, `number`, `box`, `point`) with typed outputs. |
| **Events & Filters** | Turn flickering per-frame answers into stable events (`stream.events()`) and current values (`stream.values`) using 8 filter parameters (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`, `min_conf`). |
| **Live Memory & `ask()`** | Query the stream's running visual memory on demand (`stream.ask(...)`) and export structured history with `stream.timeline.to_text()`. |
| **Offline Replay (Python)** | Record raw model answers once (`record="run.jsonl"`) and re-tune filter thresholds offline via `replay()` with zero extra inference cost. |

## Next Steps

- [Pipeline Architecture](docs/architecture.md) — end-to-end data flow (`Source → max_fps → transform → FrameSync → WSS → Events`)
- [Watches](docs/watches.md) — plain-English questions and the six canonical watch types (`yes_no`, `moment`, `choice`, `number`, `box`, `point`)
- [Events](docs/events.md) — filtered transitions (`stream.events()`, `stream.on("event", ...)`) and current values (`stream.values`)
- [Filters](docs/filters.md) — timing and threshold controls (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`, `min_conf`)
- [Sources & Formats](docs/sources-and-formats.md) — OpenCV (`cv2`), Pillow, PyAV/LiveKit, FFmpeg (`LiveStream`/RTSP/HLS/Webcam), browser `<video>`/`<canvas>`/`ImageBitmap`, and recorded videos
- [Features](docs/features.md) — follow-up `ask()`, `Timeline` agent memory, offline `replay()`, backpressure policies, and built-in WebSocket resilience
- [Browser & Next.js Proxy](docs/browser-proxy.md) — keep API keys on the server with short-lived WebSocket tokens
- [Python SDK](python/README.md) · [TypeScript SDK](js/README.md) · [Go SDK](go/README.md) · [Java SDK](java/README.md) · [C++ SDK](cpp/README.md) · [Rust SDK](rust/README.md) · [Shared Spec](spec/README.md)

## License

Apache-2.0
