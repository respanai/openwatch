# OpenWatch for Python

**The real-time video streaming runtime for AI — in Python.**

Raw frame-by-frame vision outputs flicker, drop, and carry no application state. `openwatch` is the
non-invasive perception runtime you plug straight into your existing pipeline (OpenCV `cv2`, Pillow,
LiveKit/WebRTC, ROS, or FFmpeg) — turning pushed video frames into typed events with clean temporal
semantics (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`), follow-up `ask()`
queries, a queryable `Timeline`, and deterministic offline `replay()`. Powered out of the box by
**Span-03** (Respan's real-time video understanding model).

> **Status:** alpha pre-release (`0.1.0a4`). The API is stabilizing.

For RTSP cameras or files, see the [VP9 source guide](https://github.com/respanai/openwatch/blob/main/media/README.md)
for the optional native GStreamer worker and FFmpeg fallback.

For capture, run `python -m pip install "openwatch[media]==0.1.0a4"`.

## Install

```bash
pip install openwatch==0.1.0a4       # Python 3.11+
```

Optional integrations work automatically if installed — zero hard dependency:
- `opencv-python-headless` for `np.ndarray` BGR frames and `OpenCVSource`
- `pillow` for `PIL.Image.Image` and PyAV/LiveKit `VideoFrame`
- `ffmpeg` binary (`brew install ffmpeg`) for `LiveStream` (RTSP/HLS/RTMP/SRT), `Webcam`, and `VideoFile`

For direct v3 streaming from OpenCV or Pillow, see [local VP9 encoding](https://github.com/respanai/openwatch/blob/v0.1.0-alpha.4/docs/local-vp9.md) and the [webcam example](https://github.com/respanai/openwatch/blob/v0.1.0-alpha.4/python/examples/vp9_camera.py). The encoder requires FFmpeg with `libvpx-vp9`.

## Quickstart

```bash
export RESPAN_API_KEY="your_respan_api_key"
```

```python
import asyncio
import cv2
from openwatch import OpenWatch

watches = {
    "door_open": {"type": "yes_no", "text": "the door is open"},
    "queue_len": {"type": "number", "text": "people waiting in line"},
}


async def main() -> None:
    cap = cv2.VideoCapture(0)
    async with OpenWatch() as client, client.live.connect(watches=watches, max_fps=5.0) as stream:
        for _ in range(50):
            ok, bgr = await asyncio.to_thread(cap.read)
            if not ok:
                break
            if await stream.send(
                bgr
            ):  # also accepts PIL.Image, PyAV VideoFrame, bytes, Path, Frame
                result = await stream.receive()
                print(result.t, result.values())
    cap.release()


asyncio.run(main())
```

Add `filters` + `stream.events()` + `stream.values` when you want debounced state transitions instead
of raw per-frame results — see [Events](../docs/events.md) and [Filters](../docs/filters.md).

### Recorded Videos (`POST /v1/streams` + `PUT /video`)

```python
from pathlib import Path
from openwatch import OpenWatch

async with OpenWatch() as client:
    analysis = await client.analyze_video(Path("clip.mp4"), watches, fps=5.0)
    frame0_jpg = await client.get_stream_frame(analysis.video_id, 0)
    print(len(analysis.frames), len(frame0_jpg))
```

## Frame Inputs & Optional Source Iterators

| Input / Helper | Notes |
|---|---|
| `stream.send(bgr_array)` | OpenCV / NumPy `ndarray` (BGR by default, pass `bgr=False` for RGB) |
| `stream.send(pil_image)` | Pillow `PIL.Image.Image` |
| `stream.send(video_frame)` | PyAV / aiortc / LiveKit `VideoFrame` |
| `stream.send(raw_bytes)` | JPEG, PNG, or WebP `bytes` / `bytearray` / `memoryview` / `Path` |
| `OpenCVSource(cap_or_index)` | Non-blocking async iterator wrapping `cv2.VideoCapture` |
| `LiveStream("rtsp://...")` | Async iterator for RTSP/RTSPS, HLS, DASH, MJPEG, RTMP, SRT, UDP via `ffmpeg` |
| `Webcam(0)` / `VideoFile(path)` | Async iterators for webcams and local files via `ffmpeg` |

See [examples/](examples/) for runnable scripts.

## Configuration

| Variable | Purpose |
|---|---|
| `RESPAN_API_KEY` | Respan API key (fallback: `OPENWATCH_API_KEY`, `SPAN03_API_KEY`) |
| `OPENWATCH_BASE_URL` | API root when `base_url` is omitted or blank. Defaults to `https://gateway.respan.ai`. |

Python clients, including `V3Client`
use the first nonblank value from `base_url`, `OPENWATCH_BASE_URL`, and the default gateway.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache-2.0
