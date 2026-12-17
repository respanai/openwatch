# Encode VP9 locally

Use this path to send video directly to `https://gateway.respan.ai` with the v2 streaming API.
Your capture layer chooses which images to encode. The SDK accepts one raw VP9 frame per call
and handles sequence numbers, WebSocket framing and reconnect replay.

| Input | Where to start |
|---|---|
| OpenCV, NumPy or Pillow images | [Python webcam example](../../python/examples/vp9_camera.py) with `Vp9FrameEncoder` |
| RTSP cameras and video files in all six server SDKs | [Vp9Source setup and examples](vp9-source.md) using the native GStreamer API with FFmpeg fallback |
| Files or cameras in Go, Java or Rust | [Go](../../go/examples/vp9/main.go), [Java](../../java/examples/StreamVp9.java) or [Rust](../../rust/openwatch-core/examples/stream_vp9.rs) with the FFmpeg command below |
| Browser `VideoFrame` | [WebCodecsVp9Encoder](../../js/src/streaming.ts) with a VP9-capable browser, forwarding each chunk to `sendVp9` |
| C++17 | [GStreamer appsink example](../../cpp/examples/gstreamer_stream.cpp) |

Run the commands below from the repository root. The new Python encoder and the three
stdin examples use an external FFmpeg with the `libvpx-vp9` encoder. Check your build with
`ffmpeg -hide_banner -encoders | grep libvpx-vp9`. Install a compatible build if this prints
nothing. The SDK packages do not include FFmpeg.

## Try a synthetic video locally

Start the repository's mock gateway in one terminal. This needs Node.js 20+.

```bash
node spec/mock-server/server.mjs --port 8901
```

In another terminal, run one example below. The mock checks the wire format and returns
synthetic answers. Build the examples from this checkout so all six SDKs follow the
[same base URL rules](../quickstart.md#api-base-url).

```bash
export OPENWATCH_BASE_URL=http://127.0.0.1:8901
export RESPAN_API_KEY=local-test
set -o pipefail
demo_video() {
  ./examples/vp9-ivf.sh -f lavfi -i 'testsrc2=size=320x180:rate=5:duration=1'
}
```

Each of these commands should print five JSON results with `seq` values 0 through 4.

```bash
# Go 1.22+
demo_video | (cd go && go run ./examples/vp9)

# Java 17+ and Maven
mvn -q -f java/pom.xml compile
demo_video | java --source 17 -cp java/target/classes java/examples/StreamVp9.java

# Rust with Cargo
demo_video | cargo run --quiet --manifest-path rust/Cargo.toml -p openwatch --example stream_vp9
```

## Send a file or live camera

For production, unset `OPENWATCH_BASE_URL` and set `RESPAN_API_KEY` to your real key in
your environment. The following examples send video to the configured gateway.

```bash
./examples/vp9-ivf.sh -re -i video.mp4 | (cd go && go run ./examples/vp9)
./examples/vp9-ivf.sh -rtsp_transport tcp -i "$RTSP_URL" | (cd go && go run ./examples/vp9)
```

Use the same input with any of the three consumers above. For a USB camera, replace the
input options with your FFmpeg device settings, for example `-f v4l2 -i /dev/video0` on
Linux. Use `-re` for file playback at the original speed. Live devices already pace input.

The [shared command](../../examples/vp9-ivf.sh) samples at 5 fps, limits the long edge to
640 pixels, and sets a maximum keyframe interval of 10 frames. It writes IVF to preserve
frame boundaries in the pipe. Each consumer checks the 32-byte VP9 IVF header, reads a
12-byte packet header and sends only its payload. An IVF file, a WebM file or an arbitrary
stdout chunk cannot be passed directly to `send_vp9`.

## Encode OpenCV or Pillow images in Python

In a Python 3.11+ virtual environment, install the SDK from this checkout to stream
camera 0. This in-memory example uses FFmpeg with libvpx-vp9.

```bash
python -m pip install -e ./python opencv-python-headless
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
