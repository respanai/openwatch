# Local VP9 capture (unreleased)

Use `Vp9Source` to read an RTSP camera or a local video file. It produces raw VP9
frames for an existing v3 stream. It does not contact OpenWatch, read an API key,
or upload the video. Browsers use [WebCodecs](../docs/local-vp9.md) instead.

## Build the GStreamer worker

This optional executable links the GStreamer C API. It builds a pipeline, pulls
samples from `GstAppSink`, and checks the GStreamer bus for errors. Each SDK starts
one local worker per source and reads VP9 frames over a pipe. There is no server to
manage. The SDKs do not launch `gst-launch-1.0` or require per-language bindings.

Install a C++17 compiler, CMake, pkg-config, GStreamer 1.18+ development headers
(including gst-app), and the plugins for your source and `vp9enc`. For example,
on Ubuntu with a typical H.264 MP4 or RTSP camera, install the following packages.

```sh
sudo apt-get install cmake g++ pkg-config libgstreamer1.0-dev \
  libgstreamer-plugins-base1.0-dev gstreamer1.0-plugins-base \
  gstreamer1.0-plugins-good gstreamer1.0-plugins-bad gstreamer1.0-libav
```

On macOS with Homebrew, use `brew install cmake pkgconf gstreamer`. From the
repository root, build the worker and put it on the application's PATH.

```sh
cmake -S media -B media/build -DCMAKE_BUILD_TYPE=Release
cmake --build media/build --parallel
export PATH="$PWD/media/build:$PATH"
openwatch-gst-vp9 5 640 10 videotestsrc > /dev/null
```

For a persistent installation use `cmake --install media/build --prefix <prefix>`
and include `<prefix>/bin` on PATH. Install the GStreamer runtime and plugins on
the same host. If a worker fails, run the last command directly to see its diagnostic.
The worker accepts `FPS MAX_EDGE KEYINT FILE_OR_RTSP` and writes VP9 IVF to stdout.
Keep camera credentials out of command histories. Local encoder arguments may be
visible to other processes on the host.

## Backend selection

| Selection | Behavior |
|---|---|
| `auto` (default) | Try `openwatch-gst-vp9`. If unavailable or unable to deliver an initial keyframe, try FFmpeg once. |
| `gstreamer` | Require the native worker and its plugins. |
| `ffmpeg` | Use the local `ffmpeg` executable with `libvpx-vp9` directly. |

GStreamer alone is sufficient in explicit GStreamer mode. FFmpeg alone is sufficient
in auto or FFmpeg mode. Use a trusted PATH and trusted inputs. Only pass file paths
or `rtsp://` and `rtsps://` URLs. The C++ capture adapter targets macOS and Linux.

The defaults are 5 fps, a maximum edge of 640 pixels, and a 10-frame keyframe interval.
Match the capture settings to the stream. Frames are yielded in order. To limit latency
the live pipeline may discard old decoded images **before** VP9 encoding. Send all
encoded frames in sequence. File capture runs as fast as the consumer allows.

A worker failure after delivery starts ends the iterator with an error. Auto mode
never restarts the file or changes backend midstream. Handle a camera disconnect
by opening a new source and starting from its first keyframe. The SDK's WebSocket
reconnect and replay logic is independent of camera recovery.

## Send frames to an existing stream

The following examples assume an open v3 `stream` and a local file path or RTSP
URL named `input`. The application can receive results concurrently as usual.

### Python

```python
from contextlib import aclosing
from openwatch import Vp9Source

source = Vp9Source(input, backend="auto", fps=5, res=640)
async with aclosing(source.frames()) as frames:
    async for frame in frames:
        await stream.send_vp9(frame)
```

The older name `GStreamerVp9Source` remains an alias. If you set `gst_bin`,
point it at `openwatch-gst-vp9`. Remove any override pointing to `gst-launch-1.0`.
The in-memory OpenCV/Pillow encoder is a separate FFmpeg feature.

### Node.js

```ts
import { Vp9Source } from "openwatch/node";

const source = new Vp9Source(input, { backend: "auto" });
for await (const frame of source.frames()) {
  stream.sendVp9(frame);
}
```

Pass an `AbortSignal` to `frames(signal)` to cancel a pending read. Breaking the
loop also stops the worker.

### Go

```go
source, err := openwatch.NewVP9Source(ctx, input, openwatch.VP9SourceOptions{})
if err != nil { return err }
defer source.Close()
for {
    frame, err := source.Next()
    if err == io.EOF { break }
    if err != nil { return err }
    if _, err = stream.SendVP9(frame); err != nil { return err }
}
```

### Java 17+

```java
try (var source = new dev.openwatch.Vp9Source(input)) {
    for (byte[] frame; (frame = source.nextFrame()) != null;) {
        stream.sendVp9(frame);
    }
}
```

### Rust

```rust
let mut source = openwatch::Vp9Source::open(&input, Default::default()).await?;
while let Some(frame) = source.next_frame().await? {
    stream.send_vp9(frame)?;
}
```

### C++17

```cpp
openwatch::Vp9Source source(input);
while (auto frame = source.next_frame()) {
    stream.send_vp9(*frame);
}
```

For direct in-process integration, see the [C++ appsink example](../cpp/examples/gstreamer_stream.cpp).

## Run the cross-SDK capture tests

Put the worker and FFmpeg (with libx264 and libvpx) on PATH. Set the following
fixture before running the SDK test suites to exercise all three modes. Each
suite expects 10 VP9 frames. No camera or Respan key is needed.

```sh
export OPENWATCH_TEST_VIDEO="$PWD/media/build/test sample.mp4"
ffmpeg -nostdin -v error -y -f lavfi -i testsrc2=size=960x540:rate=10 \
  -f lavfi -i sine -t 2 -c:v libx264 -pix_fmt yuv420p -c:a aac "$OPENWATCH_TEST_VIDEO"
```
