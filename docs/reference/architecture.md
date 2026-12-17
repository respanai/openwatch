# Pipeline Architecture

OpenWatch is designed as a **non-invasive perception runtime**: your application keeps full control
of its capture loop and image-processing stack (`cv2`, Pillow, NumPy, PyAV/LiveKit, ROS, or
browser `<video>`/`<canvas>`), while `client.live.connect(...)` orchestrates pacing, transform
hooks, encoding, FrameSync buffering, full-duplex WebSocket streaming, temporal filtering, and
agent memory.

## End-to-End Block Diagram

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

    SPAN["4. Span-03 protocol v2 Model Server<br/>POST /v1/streams · WSS /v1/streams/{id}/ws<br/>Binary: seq:u64 | t_ms:u64 | VP9 · JSON: results & acks"]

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

## End-to-End Pipeline Details

```text
[1. Source]                Your capture loop (cv2 / RTSP / Webcam / LiveKit / ROS / <video> / <canvas>)
       |  raw frames at any rate (ndarray / PIL.Image / VideoFrame / bytes / canvas)
       v
========================= stream.send(frame) pipeline =======================
  [2. max_fps Gate]        Optional rate cap (any FPS: 1, 5, 10, ...; adjustable via stream.max_fps)
       |  excess frames return False immediately — skipping transform and encoding (0 wasted CPU)
       v
  [3. transform Hook]      Optional function or [fn1, fn2] (sync or async) using cv2 / PIL / NumPy / canvas
       |  returning None / null skips the frame cleanly (e.g. motion detection gate)
       v
  [4. Auto-Encode]         Auto-detects ndarray / PIL.Image / VideoFrame / canvas -> JPEG/PNG/WebP + monotonic t
       |
       +---> [5a. FrameSync (stream.ring)] Optional ring_seconds=10.0: time-indexed RingBuffer keyed by t
       |
       v
  [5b. Live Transport]     1. POST /v1/streams (6 canonical API watch types)
                           2. WSS ["respan-v1", "respan-auth.<ws_token>"] binary frame stream
                           3. Backpressure (drop_oldest / block) + auto POST /ws-token reconnect & resume
       |  raw FrameResult stream (stream.receive() / stream.on("result"))
       v
  [6. Filters -> Events]   8 client-side filter parameters: debounce / hysteresis / throttle / timeout /
       |                   window / deadband / integer / min_conf (zero extra inference cost)
       v
  [7. Events & Memory]     Clean semantic events: stream.events() / stream.on("event")
                           (StateStarted / StateEnded / EventFired / CountChanged)
                           +--- stream.values                          latest filtered value per watch
                           +--- stream.ring.at(event.t) / clip(t-2,t+2) recover exact frames for alerts/VLMs
                           +--- stream.ask("yes_no:...")               on-demand follow-up against live memory
                           +--- stream.timeline.to_text()              structured history for agents & LLMs
                           +--- record="run.jsonl" + replay()          offline filter tuning at zero API cost
=============================================================================
```

## Layer Ownership

| Layer | Where it lives | Responsibility |
|---|---|---|
| **Source** | User code (or optional `OpenCVSource` / `LiveStream` / `VideoElementSource`) | Capture raw frames from cameras, RTSP/HLS, WebRTC, or files |
| **`max_fps` Gate** | SDK (`stream`) | Drop excess frames **before** preprocessing; dynamically adjustable at runtime |
| **`transform` Hook** | SDK hook + user function(s) | Run your own `cv2`, `PIL`, NumPy, or `<canvas>` transforms with zero heavy SDK dependencies |
| **Auto-Encode & FrameSync** | SDK (`encode_frame_bytes` + `stream.ring`) | Encode image inputs, assign strictly increasing timestamps `t`, retain a rolling `RingBuffer` |
| **Transport & Lease** | SDK (`client.live.connect`) | `POST /v1/streams`, subprotocol `respan-auth` auth, backpressure, reconnect/resume, `DELETE` |
| **Watches** | Server API (6 canonical types) | `yes_no`, `moment`, `choice` (2–32 options), `number`, `box`, `point` |
| **Filters → Events → Timeline** | SDK (client-side) | Debounce, hysteresis, throttle, smoothing, typed events, `stream.values`, `Timeline`, and offline `replay()` |

## Six Pure-Native SDKs & Shared `spec/` Contract

Because Span-03 protocol v2 runs over standard HTTP + WebSocket with compact binary framing (`seq:u64 | t_ms:u64 | VP9`),
OpenWatch ships **six pure-native SDKs** with zero FFI/JNI packaging overhead and native async/IO
runtimes in every ecosystem:

- **Python** (`python/`): pure `asyncio` + `httpx` + `websockets`
- **TypeScript** (`js/`): zero-dependency ESM (`fetch` + `WebSocket`) for Node, browsers, and edge
- **Go** (`go/`): pure Go (`CGO_ENABLED=0`, goroutines + WebSocket)
- **Java 17+** (`java/`): zero-dependency JDK 17+ (`java.net.http.HttpClient` + `WebSocket`)
- **C++17** (`cpp/`): native CMake library (`IXWebSocket` + `nlohmann/json` + OpenSSL)
- **Rust** (`rust/`): pure native crate (`tokio` + `tokio-tungstenite` + `reqwest`)

Cross-language parity is enforced by [`spec/`](spec.md) in CI: every SDK runs the exact
same 50 signal filter conformance cases (`spec/signals/*.json`) and Span-03 protocol v2 vectors
(`spec/protocol/*.json`), plus the shared out-of-process scenario mock server
(`spec/mock-server/server.mjs`). Clients without a local VP9 encoder still run through their SDK's
full lifecycle and 8-filter engine by calling `send_image()` / `sendImage()` against `span-ingress`.

## Minimal Complete Example

**Python**

```python
import asyncio
import cv2
from openwatch import OpenWatch, StateStarted

watches = {
    "door_open": {"type": "yes_no", "text": "the warehouse door is open"},
    "person_in": {"type": "moment", "text": "a person enters through the door"},
    "people_cnt": {"type": "number", "text": "how many people are visible"},
    "forklift": {"type": "box", "text": "the forklift"},
}
filters = {
    "door_open": {"debounce": (0.6, 1.0), "hysteresis": (0.7, 0.4)},
    "person_in": {"throttle": 5.0, "min_conf": 0.75},
    "people_cnt": {"window": 1.5, "deadband": 0.5, "integer": True},
}

def preprocess(bgr):
    return cv2.resize(bgr[100:, :], (1280, 720))

async def main() -> None:
    cap = cv2.VideoCapture(0)
    async with (
        OpenWatch() as client,
        client.live.connect(
            watches=watches,
            filters=filters,
            fps=5.0,
            max_fps=5.0,               # 1. pace BEFORE transform (adjustable via stream.max_fps)
            transform=preprocess,      # 2. bring your own cv2 / PIL / NumPy function(s)
            ring_seconds=10.0,         # 3. built-in FrameSync buffer at stream.ring
            record="runs/cam.jsonl",   # 4. record raw answers for offline replay()
        ) as stream,
    ):
        async def consume() -> None:
            async for event in stream.events():
                if isinstance(event, StateStarted) and event.name == "door_open":
                    snap = stream.ring.at(event.t) if stream.ring else None
                    print(
                        f"[{event.t:.1f}s] door opened "
                        f"(people={stream.values['people_cnt']}, frame={snap.t if snap else None})"
                    )

        task = asyncio.create_task(consume())
        while True:
            ok, bgr = await asyncio.to_thread(cap.read)
            if not ok:
                break
            await stream.send(bgr)     # pace -> transform -> encode -> stream.ring -> WSS
        cap.release()
        await stream.close()
        await task
        print(stream.timeline.to_text())

asyncio.run(main())
```

**TypeScript**

```ts
import { OpenWatch, StateStarted } from "openwatch";

const watches = {
  door_open: { type: "yes_no", text: "the warehouse door is open" },
  person_in: { type: "moment", text: "a person enters through the door" },
  people_cnt: { type: "number", text: "how many people are visible" },
  forklift: { type: "box", text: "the forklift" },
} as const;

const filters = {
  door_open: { debounce: [0.6, 1.0] as const, hysteresis: [0.7, 0.4] as const },
  person_in: { throttle: 5.0, minConf: 0.75 },
  people_cnt: { window: 1.5, deadband: 0.5, integer: true },
};

const client = new OpenWatch();
const stream = await client.live.connect({
  watches,
  filters,
  fps: 5,
  maxFps: 5,             // 1. pace BEFORE transform (adjustable via stream.maxFps)
  transform: myCanvasFn, // 2. optional sync/async transform hook
  ringSeconds: 10,       // 3. built-in FrameSync buffer at stream.ring
});

stream.on("event", (event) => {
  if (event instanceof StateStarted && event.name === "door_open") {
    const snap = stream.ring?.at(event.t);
    console.log(
      `[${event.t.toFixed(1)}s] door opened (people=${stream.values.people_cnt}, frame=${snap?.t})`,
    );
  }
});

// Push frames from <video>, <canvas>, ImageBitmap, VideoFrame, or raw bytes:
await stream.send(videoElement);
await stream.close();
console.log(stream.timeline.toText());
```

See [python/examples/cv2_pipeline.py](../../python/examples/cv2_pipeline.py) for the complete runnable script with adaptive FPS, `stream.ring.clip()`, `stream.ask()`, and offline `replay()`.
