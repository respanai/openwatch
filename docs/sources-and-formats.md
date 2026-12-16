# Sources & Formats

OpenWatch never hijacks your capture loop. Push frames directly into `stream.send(frame)` from
whatever library or framework you already use — OpenCV, Pillow, LiveKit/WebRTC, ROS, FFmpeg, or
browser `<video>`/`<canvas>` — or upload recorded video files to `client.analyze_video()`.

For the v3 streaming API, see [Encode VP9 locally](local-vp9.md) for OpenCV, Pillow, FFmpeg, WebCodecs and GStreamer.

## Supported Frame Inputs (`stream.send(frame)`)

### Python (`pip install openwatch`)

`stream.send(frame)` auto-detects and encodes all common Python vision frame types with **zero hard
dependencies** (install `opencv-python-headless` or `pillow` only if you pass those types):

| Input type | Package / Ecosystem | Notes |
|---|---|---|
| `np.ndarray` (BGR / RGB / grayscale) | **OpenCV (`cv2`)**, NumPy | Encodes via `cv2.imencode` (or Pillow fallback). BGR by default; pass `bgr=False` for RGB. |
| `PIL.Image.Image` | **Pillow** | Auto-converts `RGBA`/`P` to `RGB` and JPEG-encodes at `jpeg_quality=85`. |
| `VideoFrame` (`.to_image()`) | **PyAV**, **aiortc**, **LiveKit** | Converts directly to JPEG without boilerplate. |
| `bytes` / `bytearray` / `memoryview` | Raw buffers, HTTP, Redis, Kafka | JPEG, PNG, or WebP (up to 16 MiB), sent zero-copy with header sniffing. |
| `pathlib.Path` | Local image files | Reads JPEG, PNG, or WebP bytes automatically. |
| `Frame` | `OpenCVSource`, `LiveStream`, `Webcam`, `VideoFile`, `Images` | Carries frame bytes + exact timestamp `t`. |

### TypeScript (`npm install openwatch`)

`stream.send(frame)` works in **Node 22.4+, Cloudflare Workers, Deno, Bun, and browsers** with zero
runtime dependencies:

| Input type | Environment | Notes |
|---|---|---|
| `Uint8Array` / `ArrayBuffer` / `Buffer` | Node, edge, browsers | Raw JPEG, PNG, or WebP bytes (up to 16 MiB). |
| `Blob` / `File` | Browsers, Node 22+ | Encoded JPEG, PNG, or WebP blobs. |
| `HTMLCanvasElement` / `OffscreenCanvas` | Browsers, Web Workers | Captures JPEG automatically (`jpegQuality`, default `0.85`). |
| `HTMLVideoElement` | Browsers | Draws current video frame via `OffscreenCanvas`/`<canvas>`. |
| `ImageBitmap` / WebCodecs `VideoFrame` | Browsers, WebRTC, LiveKit | Draws and encodes to JPEG automatically. |
| `Frame` | `VideoElementSource`, `Images` | Carries frame bytes + exact timestamp `t`. |

## Examples by Integration

### OpenCV (`cv2.VideoCapture` / `np.ndarray`), Pillow & Built-in Pacing / Transform / FrameSync (Python)

Push frames directly from your own capture loop. `client.live.connect(...)` supports three
optional pipeline hooks so your preprocessing stays library-agnostic (`cv2`, `PIL`, NumPy, PyAV)
while running **only on frames that pass the FPS gate**:

1. **`max_fps`** — client-side rate cap (supports any FPS and can be changed dynamically at runtime,
   e.g. `1.0` idle → `10.0` active). Excess frames return `False` **before** `transform` or encoding.
2. **`transform`** — single sync/async function or `[fn1, fn2]` list. Bring your own `cv2` / `PIL`
   code; return `None` to skip a frame (e.g. motion gate).
3. **`ring_seconds`** — built-in FrameSync `RingBuffer` (`stream.ring`) so event handlers can call
   `stream.ring.at(event.t)` or `await stream.ring.clip(event.t - 2, event.t + 2)` to recover exact
   frames at event onset.

```python
import cv2
from openwatch import OpenWatch

def preprocess(bgr):
    return cv2.resize(bgr[100:, :], (1280, 720))

async with (
    OpenWatch() as client,
    client.live.connect(
        watches=watches,
        filters=filters,
        fps=5.0,
        max_fps=5.0,            # skips excess 30fps frames before preprocess()
        transform=preprocess,   # bring cv2, PIL, NumPy, or [step1, step2]
        ring_seconds=10.0,      # built-in FrameSync buffer at stream.ring
    ) as stream,
):
    cap = cv2.VideoCapture(0)
    while True:
        ok, bgr = await asyncio.to_thread(cap.read)
        if not ok:
            break
        await stream.send(bgr)  # max_fps gate -> transform -> JPEG encode -> stream.ring -> WSS
```

Or iterate with `OpenCVSource(cap).frames(fps=5.0, transform=preprocess)`.

### Live Network Cameras — RTSP, HLS, DASH, MJPEG, RTMP, SRT (Python via `ffmpeg`)

Use `LiveStream` or `Webcam` as lightweight async iterators and push frames into `stream.send(frame)`:

```python
from openwatch import LiveStream, OpenWatch, Webcam

async with (
    OpenWatch() as client,
    client.live.connect(watches=watches, filters=filters) as stream,
):
    # Works with RTSP/RTSPS, HLS (.m3u8), DASH (.mpd), HTTP-MJPEG, RTMP, SRT, UDP, or Webcam(0)
    source = LiveStream("rtsp://user:pass@camera/stream1")
    async for frame in source.frames(fps=5.0):
        await stream.send(frame)
```

| Protocol / Source | Helper | Built-in handling |
|---|---|---|
| **RTSP / RTSPS** | `LiveStream("rtsp://...")` | TCP transport, socket timeout, low-latency flags, credential redaction |
| **HLS / DASH** | `LiveStream("https://.../live.m3u8")` | Live-edge pacing, HTTP reconnect, custom `headers` |
| **HTTP-MJPEG / FLV / RTMP / SRT / UDP** | `LiveStream(...)` | Low-latency decode, auto-restart with backoff |
| **Local Webcam** | `Webcam(0)` or `OpenCVSource(0)` | Auto-detects macOS AVFoundation, Linux V4L2, Windows DirectShow |

### Browser `<video>`, `MediaStream` (WebRTC / Webcam) & `<canvas>` (TypeScript)

```ts
import { OpenWatch, VideoElementSource } from "openwatch";

const client = new OpenWatch({ baseUrl: "/api/openwatch" });
const stream = await client.live.connect({
  watches,
  filters,
  fps: 5,
  maxFps: 5,       // skip excess 60fps frames before transform & encoding (adjustable via stream.maxFps)
  ringSeconds: 10, // built-in FrameSync buffer at stream.ring
});

stream.on("event", (event) => {
  const frameAtEvent = stream.ring?.at(event.t);
  console.log(event.type, event.name, event.t, frameAtEvent?.t);
});

// Option A: push a <video>, <canvas>, ImageBitmap, or WebCodecs VideoFrame directly
await stream.send(videoElement);

// Option B: iterate a live MediaStream (getUserMedia / WebRTC) at 5 fps
const source = VideoElementSource.fromMediaStream(mediaStream);
const ac = new AbortController();
for await (const frame of source.frames(5, ac.signal)) {
  await stream.send(frame);
}

await stream.close();
```

## Recorded Video Jobs (`client.analyze_video`)

For pre-recorded MP4, MOV, WebM, or MKV files (up to 100 MiB), `client.analyze_video()` runs the
4-step Span-03 video job lifecycle (`POST /v1/streams` with `source="video"` →
`PUT /v1/streams/{id}/video` → cursor-paginated `GET /v1/streams/{id}` polling → optional
`GET /v1/streams/{id}/frames/{index}`):

**Python**

```python
from pathlib import Path
from openwatch import OpenWatch

async with OpenWatch() as client:
    analysis = await client.analyze_video(
        Path("clip.mp4"),
        watches,
        fps=5.0,
    )
    print(len(analysis.frames), analysis.frames[0].answers)

    # Download any extracted frame as JPEG bytes:
    frame0_jpg = await client.get_stream_frame(analysis.video_id, 0)
    print(len(frame0_jpg))
```

**TypeScript**

```ts
import { readFile } from "node:fs/promises";
import { OpenWatch } from "openwatch";

const client = new OpenWatch();
const analysis = await client.analyzeVideo(await readFile("clip.mp4"), watches, { fps: 5 });
console.log(analysis.frames.length, analysis.frames[0]?.answers);

// Download any extracted frame as JPEG bytes:
const frame0Jpg = await client.getStreamFrame(analysis.video_id, 0);
console.log(frame0Jpg.byteLength);
```
