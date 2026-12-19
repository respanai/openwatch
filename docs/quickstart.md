# Quickstart

Use a gateway with Span-03 protocol v2 and image transcoding enabled. Set `RESPAN_API_KEY` in your server environment and put a JPEG named `door.jpg` in your working directory.

## Python

Install `openwatch==0.1.0a7` in Python 3.11 or newer.

```python
import asyncio
from pathlib import Path
from openwatch import OpenWatch

async def main():
    questions = [{"id": "door", "text": "Is the door open?", "type": "yes_no"}]
    async with OpenWatch() as client, await client.connect(questions=questions) as stream:
        await stream.send_image(Path("door.jpg").read_bytes())
        print(await stream.receive(wait_s=15))

asyncio.run(main())
```

## TypeScript

Install `openwatch@0.1.0-alpha.7` in Node.js 22.4 or newer.

```ts
import { readFile } from "node:fs/promises";
import { OpenWatch } from "openwatch";

const client = new OpenWatch();
const stream = await client.connect({
  questions: [{ id: "door", text: "Is the door open?", type: "yes_no" }],
});
try {
  stream.sendImage(await readFile("door.jpg"));
  console.log(await stream.receive(15_000));
} finally {
  await stream.close();
}
```

The timeout is in seconds in Python and milliseconds in TypeScript. For continuous video, run a consumer alongside your capture loop. See [local VP9](guides/local-vp9.md) and [browser authentication](guides/browser-proxy.md).

## Migrating from alpha.7 to the development branch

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
| `V3Client`, `Span03` or `SyncOpenWatch` | Use the asynchronous `OpenWatch` client. |
| `client.live.connect(watches=...)` | Await `client.connect` with a list of [questions](concepts/watches.md). |
| `send(frame)` | Encode the frame and use `send_image` or `send_vp9`. TypeScript uses `sendImage` or `sendVp9`. |
| Session handlers | Read each result with `receive()`. Configure filters before using `stream.events()`. |
| Video uploads | Decode the file locally with [Vp9Source](guides/vp9-source.md). |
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
