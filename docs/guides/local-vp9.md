# Encode VP9 locally

To sample a file or RTSP camera before upload, enable [local VP9 in `watch()`](../quickstart.md#encode-a-local-file-or-rtsp-camera-as-vp9). OpenWatch handles sampling, encoding and timestamps.

With `connect()`, your capture layer chooses which images to encode. The SDK accepts one raw VP9 frame per call
and handles sequence numbers, WebSocket framing and reconnect replay.

| Input | Where to start |
|---|---|
| OpenCV, NumPy or Pillow images | [Python webcam example](../../python/examples/vp9_camera.py) with `Vp9FrameEncoder` |
| RTSP cameras and video files in all six server SDKs | [Vp9Source setup and examples](vp9-source.md) using the native GStreamer API with FFmpeg fallback |
| Browser `VideoFrame` | [WebCodecsVp9Encoder](../../js/src/webcodecs.ts) with a VP9-capable browser, forwarding each chunk to `sendVp9` |
| C++17 | [GStreamer appsink example](../../cpp/examples/gstreamer_stream.cpp) |

For files and RTSP cameras, follow the [Vp9Source examples](vp9-source.md#send-frames-to-an-existing-stream).
If you supply your own encoder, send one raw VP9 packet per call, starting with a keyframe.
Strip any IVF or WebM container headers before sending.

## Encode OpenCV or Pillow images in Python

The Python in-memory encoder requires FFmpeg with `libvpx-vp9`. Install FFmpeg separately.
From the repository root, use a Python 3.11+ virtual environment to stream camera 0.

```bash
python -m pip install "openwatch==0.1.0a10" opencv-python-headless
python python/examples/vp9_camera.py
```

If you already have your own capture loop, use one encoder for the lifetime of one
`OpenWatch.connect(..., max_fps=5)` stream. The [camera example](../../python/examples/vp9_camera.py)
also shows how to read results concurrently.

```python
from openwatch import Vp9FrameEncoder

async with Vp9FrameEncoder(fps=5) as encoder:
    async for image in images:
        if stream.should_send():
            frame = await encoder.encode(image)
            await stream.send_vp9(frame)
```

- The first frame sets the input size. Crop, annotate or resize before encoding and keep
  the dimensions fixed. Use a new encoder for a new size or a new stream.
- Pass a `uint8` array in BGR or BGRA order. For RGB or RGBA arrays, use
  `await encoder.encode(image, bgr=False)`. Pillow images work directly. Alpha is discarded.
- The encoder keeps one FFmpeg process open and emits one raw packet per image. Set
  `ffmpeg_bin` to select a local executable. The default packet timeout is 10 seconds.
- Apply rate limiting **before encoding**. Send every encoded packet in order so later
  frames can reference earlier frames. If a packet is lost before submission, restart the
  encoder to produce a fresh keyframe.
