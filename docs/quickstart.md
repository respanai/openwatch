# Quickstart

Ask Span-03 a yes/no question about a video, count objects or [choose another question type](concepts/watches.md). Each result includes the frame time in seconds and the answers for that frame. Filters are opt-in.

[OpenWatch alpha.12](https://github.com/respanai/openwatch/releases/tag/v0.1.0-alpha.12) includes `watch()` and sets up OpenWatch Media automatically. The default gateway is `https://gateway.respan.ai`.

Set `RESPAN_API_KEY` on your server. Save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory. The SDK sends the original file to the video upload endpoint. Use [local VP9](guides/vp9-source.md) to reduce upload bandwidth or to send a camera stream to a gateway that only accepts images and VP9.

OpenWatch uses the [Respan SDKs](reference/architecture.md#respan-adapters) for Span-03 requests. File uploads use `/v1/streams/videos` in alpha.12. Keep using the same OpenWatch imports, `watch()` calls and gateway base URL.

## Ask one question

Pass a question string to ask for a yes/no answer. Each SDK delivers the frame time in seconds and the answers for that frame. The linked guides show how to supply a callback or iterate over results.

| SDK | Ask one question | Read the result |
|---|---|---|
| [Python](sdks/python.md) | `client.watch(source, "Is an animal visible?")` | `result.t`, `result.answers` |
| [TypeScript](sdks/typescript.md) | `client.watch(source, "Is an animal visible?")` | `result.t`, `result.answers` |
| [Go](sdks/go.md) | `client.Watch(ctx, source, "Is an animal visible?", onResult)` | `result.T`, `result.Answers` |
| [Java](sdks/java.md) | `client.watch(source, "Is an animal visible?", onResult)` | `result.t()`, `result.answers()` |
| [Rust](sdks/rust.md) | `client.watch(source, "Is an animal visible?", on_result).await?` | `result.t`, `result.answers` |
| [C++](sdks/cpp.md) | `client.watch(source, "Is an animal visible?", on_result)` | `result.t`, `result.answers` |

### Ask several questions at once

Give each question a unique `id`. For example, these two questions both use `count`.

```json
[
    {"id": "people", "text": "How many people are visible?", "type": "count"},
    {"id": "cars", "text": "How many cars are visible?", "type": "count"}
]
```

Each answer's `question` field carries the ID (`people` or `cars`). Use it to match answers even if you reorder the questions. Python and TypeScript accept the list directly. C++ accepts a JSON configuration containing this list under `questions`. Go, Java and Rust use their native question types.

The optional [question helpers](concepts/watches.md) assign `q1`, `q2` and so on in input order, skipping every ID you specify anywhere in the list. Points and boxes default to heatmaps off.

## Python

Use Python 3.11–3.14.

```sh
python -m pip install "openwatch==0.1.0a12"
```

```python
from openwatch import OpenWatch

with OpenWatch() as client:
    for result in client.watch("wildlife.mp4", "Is an animal visible?"):
        print(result.t, result.answers)
```

Use [`AsyncOpenWatch`](sdks/python.md#async-applications) for asynchronous applications. Leaving the client context closes the watch if you stop early.

## TypeScript

Use Node.js 22.12 or newer with ES modules. Keep npm optional dependencies enabled for camera support.

```sh
npm install openwatch@0.1.0-alpha.12
npm install -D tsx
```

Save as `wildlife.mts` and run `npx tsx wildlife.mts`.

```ts
import { OpenWatch } from "openwatch";

const client = new OpenWatch();
for await (const result of client.watch("wildlife.mp4", "Is an animal visible?")) {
  console.log(result.t, result.answers);
}
```

In the browser, pass a playing video element, a canvas or a `MediaStream` to `client.watch(source, { questions, signal })`. The default captures JPEG frames. For local VP9, use a secure context with WebCodecs support. Use an [authenticated backend proxy](guides/browser-proxy.md). Breaking the loop closes the encoder. Your application owns the camera tracks. Pass an `AbortSignal` to interrupt capture.

## Go, Java, Rust and C++

Install the package for your language. See [media setup](guides/vp9-source.md#install-openwatch-media) for offline and development builds. Set the `RESPAN_API_KEY` environment variable before running each program. Return `false` to stop early in Java, Rust and C++. In Go, cancel the context or return an error.

### Go

Save as `main.go` in a Go module and run `go run .`. Start a new module with `go mod init wildlife`.

```sh
go get github.com/respanai/openwatch/go@v0.1.0-alpha.12
```

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	openwatch "github.com/respanai/openwatch/go"
)

func main() {
	client, err := openwatch.NewClient(os.Getenv("RESPAN_API_KEY"), "")
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	source := "wildlife.mp4"
	onResult := func(r *openwatch.FrameResult) error {
		fmt.Println(r.T, r.Answers)
		return nil
	}
	if err := client.Watch(ctx, source, "Is an animal visible?", onResult); err != nil {
		log.Fatal(err)
	}
}
```

### Java

Add [`dev.openwatch:openwatch:0.1.0-alpha.12`](sdks/java.md#installation-maven) to your Maven project. Save the class as `Wildlife.java` and run its `main` method.

```java
import dev.openwatch.OpenWatchClient;
import dev.openwatch.Protocol;
import dev.openwatch.Protocol.Question;
import java.util.List;
import java.util.function.Predicate;

public class Wildlife {
    public static void main(String[] args) throws Exception {
        Predicate<Protocol.FrameResult> onResult = frame -> {
            for (var answer : frame.answers()) {
                System.out.println(frame.t() + "s " + answer.question() + " " + answer.value());
            }
            return true;
        };
        try (var client = new OpenWatchClient(System.getenv("RESPAN_API_KEY"))) {
            String source = "wildlife.mp4";
            client.watch(source, "Is an animal visible?", onResult);
        }
    }
}
```

### Rust

In a new Cargo binary project, save this as `src/main.rs` and use `cargo run`.

```sh
cargo add openwatch@=0.1.0-alpha.12
cargo add tokio --features macros,rt-multi-thread
```

```rust
use openwatch::{FrameResult, OpenWatchClient};

#[tokio::main]
async fn main() -> openwatch::Result<()> {
    let key = std::env::var("RESPAN_API_KEY").unwrap_or_default();
    let client = OpenWatchClient::new(key, None)?;
    let source = "wildlife.mp4";
    let on_result = |r: FrameResult| {
        println!("{} {:?}", r.t, r.answers);
        true
    };
    client.watch(source, "Is an animal visible?", on_result).await?;
    Ok(())
}
```

### C++

Save the program as `main.cpp` and build it with C++17.

Use [CMake FetchContent](sdks/cpp.md#install-with-cmake) to link `openwatch::openwatch` from `v0.1.0-alpha.12`.

```cpp
#include "openwatch.hpp"
#include <cstdlib>
#include <iostream>

int main() {
    const char* api_key = std::getenv("RESPAN_API_KEY");
    if (!api_key) return 1;
    const std::string source = "wildlife.mp4";
    openwatch::OpenWatchClient client(api_key);
    auto on_result = [](const openwatch::FrameResult& frame) {
        for (const auto& answer : frame.answers) {
            std::cout << frame.t << "s " << answer.question << " " << answer.kind;
            if (auto value = std::get_if<bool>(&answer.value)) std::cout << " " << std::boolalpha << *value;
            if (auto count = std::get_if<double>(&answer.value)) std::cout << " " << *count;
            std::cout << "\n";
        }
        return true;
    };
    client.watch(source, "Is an animal visible?", on_result);
}
```

## Capture settings and other inputs

`watch()` accepts original video files, still images, HTTP MJPEG, RTSP cameras and supported HLS playlists. The SDK connects to the source locally. The gateway never needs a camera URL. Only open trusted URLs and playlists. A playlist can reference additional hosts on your network.

| Input | Default behavior |
|---|---|
| Local video or finite HTTP video | Upload the original file. Switch to multipart when required, then read the job results. |
| JPEG, PNG, WebP, image sequence or MJPEG | Send images over the image stream. Each submitted image is an input. |
| RTSP H.264 or H.265 | Use the native worker to remove RTP framing and forward compressed access units. |
| Unencrypted HLS or continuous HTTP TS | Read TS packets or fragmented MP4 segments locally and forward them. |
| Browser capture | Sample JPEG images. A browser cannot open an RTSP socket. |

**Gateway availability.** H.264, H.265, MPEG-TS and fragmented MP4 live forwarding require the [compressed input handshake](../spec/ingress-forwarding.md). If negotiation fails, the SDK stops before sending compressed data. For RTSP, explicitly enable local VP9 below. Encrypted playlists, partial-only low latency HLS and byte-range HLS are outside the shared SDK contract.

### Encode a local file or RTSP camera as VP9

| SDK | Local encoding option |
|---|---|
| Python | `client.watch(source, questions=questions, encode_locally=True)` |
| Node.js | `client.watch(source, { questions, encodeLocally: true })` |
| Go | `client.WatchWithOptions(ctx, source, cfg, openwatch.WatchOptions{EncodeLocally: true}, onResult)` |
| Java | `client.watch(source, config, true, onResult)` |
| Rust | `client.watch_with_options(source, config, openwatch::WatchOptions { encode_locally: true }, on_result).await` |
| C++ | `client.watch(source, config, on_result, true)` |

`watch()` keeps sending frames while it waits for results. A stream can produce fewer results than input frames, including none. Keep reading through the end of the stream to receive any remaining results. If you manage the WebSocket yourself, send frames and read results in separate tasks.

Video sampling defaults to 5 fps. Forwarded files use the video endpoint's sampling clock. For local encoding, the SDK samples and scales before VP9 encoding. File timestamps follow the sampled video timeline. Live streams use elapsed time. Python and TypeScript accept `fps` on `watch()`. Use [Vp9Source](guides/vp9-source.md) for custom capture settings in other languages. The existing image endpoint processes individual submissions without resampling them. Pace image submissions at the source if needed.

Use `connect()` for direct packets, [filters](concepts/filters.md) and [image input](guides/sources-and-formats.md).

## Upgrading to alpha.12

Update proxy rules to allow `/v1/streams/videos` and its subpaths for uploads, multipart operations, status and results. Keep `/v1/videos` while older clients still use it. The Next.js helper accepts both. Keep the existing `OPENWATCH_BASE_URL` without a `/v1` suffix. Respan is installed automatically.

## Upgrading to alpha.11

Local VP9 and image sequences can continue sending frames without waiting for one decision per input. Read the results through completion. If you run your own camera loop, keep result consumption independent from frame submission.

## Upgrading to alpha.10

- Existing question lists and full stream configurations still work. A plain string asks one yes/no question. Use an explicit ID when matching answers across changes to a list.
- Python supports `for` with `OpenWatch` and `async for` with `AsyncOpenWatch`. Existing `async with OpenWatch()` and dictionary access still work. The low-level `connect()` API remains asynchronous.
- In Go, update custom interfaces for `Watch`, `WatchImages` and `WatchWithOptions` to accept `any` in the question slot. Calls passing `StreamConfig` still work.
- In C++, use `Question::yes_no(text)` when a prompt looks like JSON.

## Upgrading to alpha.9

- Replace a manual capture, send and receive loop with `watch()` for standard sources. Keep `connect()` if you supply frames, timestamps or filters yourself.
- Install the SDK alone. Python and Node.js include the media dependency. Other runtimes handle it at build time or first use. Update any [manually installed worker](guides/vp9-source.md#install-openwatch-media) to alpha.9 for RTSP forwarding.
- After a disconnect, the SDK resends buffered images that still need results. Match images by [`client_seq`](reference/spec.md#matching-results-to-input-images) and check drop counts.

## Migrating from alpha.7 to alpha.8

Live streams now return raw results by default across all six SDKs. If you rely on events, values, verifiers or the timeline, include each relevant question ID in [filters](concepts/filters.md). For example, `{"door": {}}` restores default filtering for `door` only.

In Python, `stream.signal(id)` now raises `OpenWatchError` with code `invalid_config` for an unknown ID or a question without a filter. Update handlers that caught `KeyError` for unknown IDs.

| Removed API | Migration |
|---|---|
| Python and TypeScript `Watch` classes and string parsers | Pass the same [question objects](concepts/watches.md) to the stream, signals and verifiers. Use `id` for the question ID. |
| Stream configuration `fps` and stream FPS getters | Set the capture rate on the source or encoder. Use frame timestamps for playback time. |
| Python `GStreamerVp9Source` and `ExistingVideo` | Use [Vp9Source](guides/vp9-source.md) for local video capture. |
| Legacy `AskResult` wrapper | Return one v2 answer directly from your [verification provider](concepts/features.md). |
| Python and TypeScript frame sources, frame buses and ring buffers | Use your own [image capture loop](guides/sources-and-formats.md) or stream files and RTSP with [Vp9Source](guides/vp9-source.md). |
| Python JSONL recording and offline replay | Read existing v1 files with alpha.7. Save new results in your application using `stream.results()`. Automatic VP9 retransmission on reconnect is unchanged. |

The REST path remains `/v1/streams`. The stream protocol version is 2.

## Upgrading from alpha.6

Upgrade the gateway before upgrading your SDK. Keep alpha.6 installed while using a gateway that only supports the previous frame header.

| Previous usage | Protocol v2 |
|---|---|
| `V3Client`, `Span03` or `SyncOpenWatch` | Use `OpenWatch` for Python loops or `AsyncOpenWatch` for async applications. |
| `client.live.connect(watches=...)` | Await `client.connect` with a list of [questions](concepts/watches.md). |
| `send(frame)` | Encode the frame and use `send_image` or `send_vp9`. TypeScript uses `sendImage` or `sendVp9`. |
| Session handlers | Read each result with `receive()`. Configure filters before using `stream.events()`. |
| Video uploads | Pass a file directly to `watch()` or [encode VP9 locally](guides/vp9-source.md). |
| Server-side `ask` | Use an application verifier or include the extra question when creating the stream. |
| `createSpan03Proxy` | Use `createOpenWatchProxy` from `openwatch/next`. |

## API base URL

All six SDKs, including the Python and TypeScript `OpenWatch` and the Next.js proxy, use the first nonblank value in
this order:

1. The base URL passed to the client or proxy.
2. The `OPENWATCH_BASE_URL` environment variable, when available.
3. `https://gateway.respan.ai`.

Use the API root without `/v1`. The SDK trims whitespace and trailing slashes and keeps any proxy path prefix. In a
browser, pass `baseUrl` directly. For v2 streams, the selected gateway returns the WebSocket URL.

If you used `SPAN03_BASE_URL`, move its value to `OPENWATCH_BASE_URL` before upgrading.
