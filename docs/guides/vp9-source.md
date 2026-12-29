# Local VP9 capture

For the shortest path from video to answers, use [`client.watch()`](../quickstart.md).

Use `Vp9Source` to read an RTSP camera or a local video file. It produces raw VP9
frames for an existing v2 stream. It does not contact OpenWatch, read an API key,
or upload the video. Browsers use [WebCodecs](local-vp9.md) instead.

## Install OpenWatch Media

OpenWatch alpha.12 sets up the shared GStreamer worker for RTSP and local VP9. Uploading an original file or sending an encoded image does not start the worker.

| Environment | How the worker is obtained |
|---|---|
| Python | Installing the SDK pulls the matching platform wheel. The old `[media]` extra remains compatible. |
| Node.js | Installing the SDK pulls the loader and one optional platform dependency. Keep npm optional dependencies enabled. |
| Browser | JPEG capture or WebCodecs in the browser. No worker executable is launched. |
| Go, Java and Rust | The first capture requiring a worker can download the compatible alpha.11 ZIP pinned by Respan and verify it against the release SHA256SUMS file before caching it. Set `OPENWATCH_MEDIA_OFFLINE=1` to disable downloads. |
| C++ | CMake downloads and verifies the release ZIP at configure time. Supply `-DOPENWATCH_MEDIA_DIR=/absolute/path/to/bin` for a local runtime or `-DOPENWATCH_INSTALL_MEDIA=OFF` to omit it. |

For offline or source builds, set `OPENWATCH_MEDIA_BIN` to the absolute path to a compatible worker. Preserve the libraries and plugins alongside it. Use the [alpha.12 release assets](https://github.com/respanai/openwatch/releases/tag/v0.1.0-alpha.12) for your platform. Verify the ZIP against `SHA256SUMS` before extracting it. An older worker on `PATH` may lack RTSP forwarding.

| Platform | x64 | ARM64 |
|---|---|---|
| macOS 13+ | `darwin-x64` | `darwin-arm64` |
| Windows | `win32-x64` | `win32-arm64` |
| Linux with glibc 2.36+ | `linux-x64` | `linux-arm64` |

The ZIP filename ends with the platform identifier. Linux requires glibc
(e.g. Debian 12 or Ubuntu 24.04). Alpine with musl needs a custom build.
macOS binaries are ad hoc signed and unnotarized. Windows workers are unsigned.
The bundles target H.264 MP4 and RTSP. Codec support varies by platform.
For other codecs, use a custom build or install FFmpeg with libvpx-vp9.

```sh
export OPENWATCH_MEDIA_BIN="/path/to/bin/openwatch-gst-vp9"
```

```powershell
$env:OPENWATCH_MEDIA_BIN = 'C:\OpenWatch\bin\openwatch-gst-vp9.exe'
```

An explicit application override takes priority, followed by `RESPAN_MEDIA_BIN` and then `OPENWATCH_MEDIA_BIN`.
Python and Node then look for the installed media package. Without the package
the SDKs look on PATH. A Python installation can also provide the worker path
to other SDKs with `openwatch-gst-vp9 --path`.

## Build the GStreamer worker from source (optional)

The worker links the GStreamer C API. It builds a pipeline, pulls
samples from `GstAppSink`, and checks the GStreamer bus for errors. Each SDK starts
one local worker per source and reads framed data over a pipe. There is no server to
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
For local VP9, the worker accepts `FPS MAX_EDGE KEYINT FILE_OR_RTSP` and writes VP9 IVF to stdout. The SDK also invokes `copy 0 0 RTSP_URL` for compressed camera forwarding. That private pipe uses a 32-byte DKIF header with H264, H265 or MJPG and a millisecond time base. Each record has a little-endian size and presentation timestamp followed by the original access unit or JPEG. This pipe framing stays local.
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
or `rtsp://` and `rtsps://` URLs.

The defaults are 5 fps, a maximum edge of 640 pixels, and a 10-frame keyframe interval.
Match the capture settings to the stream. Frames are yielded in order. To limit latency
the live pipeline may discard old decoded images **before** VP9 encoding. Send all
encoded frames in sequence. File capture runs as fast as the consumer allows.

A worker failure after delivery starts ends the iterator with an error. Auto mode
never restarts the file or changes backend midstream. Handle a camera disconnect
by opening a new source and starting from its first keyframe. The SDK's WebSocket
reconnect and replay logic is independent of camera recovery.

## Send frames to an existing stream

The following examples assume an open v2 `stream` and a local file path or RTSP
URL named `input`. Read results concurrently. For prerecorded footage, supply the elapsed video time in milliseconds if you send faster than playback. The Rust example assumes a function returning `Result<(), Box<dyn std::error::Error>>` so it can propagate both I/O and SDK errors.

### Python

```python
from contextlib import aclosing
from openwatch import Vp9Source

source = Vp9Source(input, fps=5, res=640)
async with aclosing(source.frames()) as frames:
    async for frame in frames:
        await stream.send_vp9(frame)
```

If you set `gst_bin`, point it at `openwatch-gst-vp9`. Remove any override pointing to `gst-launch-1.0`.
The in-memory OpenCV/Pillow encoder is a separate FFmpeg feature.

### Node.js

```ts
import { Vp9Source } from "openwatch/node";

const source = new Vp9Source(input);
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

For direct in-process integration, see the [C++ appsink example](../../cpp/examples/gstreamer_stream.cpp).

## Run the cross-SDK capture tests

To exercise `watch()` against the local mock gateway, set
`OPENWATCH_WATCH_VIDEO="$PWD/media/packaging/test.mp4"` in the repository root and
export it before running the suites. Set `OPENWATCH_MEDIA_BIN` to the worker from this checkout and `OPENWATCH_RTSP_TEST=1` for the loopback camera fixtures. All six SDKs check five results at 200 ms intervals.

Put the worker and FFmpeg (with libx264 and libvpx) on PATH. Set the following
fixture before running the SDK test suites to exercise all three modes. Each
suite expects 10 VP9 frames. No camera or Respan key is needed.

```sh
export OPENWATCH_TEST_VIDEO="$PWD/media/build/test sample.mp4"
ffmpeg -nostdin -v error -y -f lavfi -i testsrc2=size=960x540:rate=10 \
  -f lavfi -i sine -t 2 -c:v libx264 -pix_fmt yuv420p -c:a aac "$OPENWATCH_TEST_VIDEO"
```
