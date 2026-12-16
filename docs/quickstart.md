# Quickstart

Set your Respan API key once:

```bash
export RESPAN_API_KEY="your_respan_api_key"
```

Then install the SDK for your language from its guide: [Python](sdks/python.md), [TypeScript](sdks/typescript.md),
[Go](sdks/go.md), [Java](sdks/java.md), [C++](sdks/cpp.md) or [Rust](sdks/rust.md). Go, Java, C++ and Rust stream
VP9 frames: their guides open with a complete example, and [Encode VP9 locally](guides/local-vp9.md) shows how to
produce the frames.

## Stream live frames

Open a stream with your **watches**, push frames from your own loop, and read per-frame decisions.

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

Want debounced alerts instead of raw per-frame results? Pass `filters` and consume `stream.events()` and
`stream.values`. See [Events and values](concepts/events.md) and [Filters](concepts/filters.md).

## Analyze a recorded video

For pre-recorded MP4, MOV or WebM files up to 100 MiB, upload to a Span-03 video job (`POST /v1/streams`, then
`PUT /v1/streams/{id}/video`, then a cursor-paginated `GET /v1/streams/{id}`).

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

## API base URL

All six SDKs, including the Python and TypeScript `V3Client` and the Next.js proxy, use the first nonblank value in
this order:

1. The base URL passed to the client or proxy.
2. The `OPENWATCH_BASE_URL` environment variable, when available.
3. `https://gateway.respan.ai`.

Use the API root without `/v1`. The SDK trims whitespace and trailing slashes and keeps any proxy path prefix. In a
browser, pass `baseUrl` directly. For v3 streams, the selected gateway returns the WebSocket URL.

If you used `SPAN03_BASE_URL`, move its value to `OPENWATCH_BASE_URL` before upgrading.
