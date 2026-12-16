# OpenWatch for TypeScript

**The real-time video streaming runtime for AI — in TypeScript, Node, edge, and the browser.**

Raw frame-by-frame vision outputs flicker, drop, and carry no application state. `openwatch` is the
non-invasive perception runtime you plug straight into your existing video pipeline (WebRTC,
LiveKit, browser `<video>`/`<canvas>`, Node workers, or edge runtimes) — turning pushed video frames
into typed events with clean temporal semantics (`debounce`, `hysteresis`, `throttle`, `timeout`,
`window`, `deadband`), follow-up `ask()` queries, and a queryable `Timeline`. Powered out of the box
by **Span-03** (Respan's real-time video understanding model), with strict behavioural parity with
the Python runtime ([`python/`](https://github.com/respanai/openwatch/tree/main/python)).

> **Status:** alpha pre-release (`0.1.0-alpha.6`). The API is stabilizing.

For RTSP cameras or files, see the [VP9 source guide](https://github.com/respanai/openwatch/blob/main/media/README.md)
for the optional native GStreamer worker and FFmpeg fallback.

Install `npm install openwatch openwatch-media` for Node.js capture.
Upgrade both packages together. npm selects one optional runtime for the current OS and Node.js architecture (macOS 13+, Windows or Linux with glibc 2.36+, x64 or arm64).
Keep optional dependencies enabled. If you manage the worker separately, set `OPENWATCH_MEDIA_BIN` to its absolute path.

## Install

```bash
npm install openwatch@0.1.0-alpha.6
```

ESM only. Runs in Node 22.4+, edge runtimes, and browsers (uses built-in `fetch` and `WebSocket`). Zero runtime dependencies.

## Quickstart: Live Push Streaming (Node / Edge / WebRTC)

```ts
import { OpenWatch } from "openwatch";

const watches = {
  door_open: { type: "yes_no", text: "the door is open" },
  queue_len: { type: "number", text: "people waiting in line" },
} as const;

const client = new OpenWatch(); // reads RESPAN_API_KEY
const stream = await client.live.connect({ watches });

// Push Uint8Array / Buffer / Blob / <video> / <canvas> / OffscreenCanvas / ImageBitmap / VideoFrame
await stream.send(frameBytes);

const result = await stream.receive();
console.log(result?.t, result?.answers);

await stream.close();
```

Add `filters` + `stream.events()` / `stream.on("event", ...)` + `stream.values` when you want
debounced state transitions — see [Events](../docs/events.md) and [Filters](../docs/filters.md).

## Quickstart: Browser with Next.js Proxy (Zero Exposed Keys)

Mount a proxy route on your server so the browser never sees `RESPAN_API_KEY`:

```ts
// app/api/openwatch/[...path]/route.ts (Next.js)
import { createOpenWatchProxy } from "openwatch/next";

export const { GET, POST, PUT, DELETE } = createOpenWatchProxy({
  authorize: async (request) => Boolean(await getUser(request)),
});
```

Then push frames from a `<video>`, `<canvas>`, or WebRTC `MediaStream` in your client component:

```ts
import { OpenWatch, VideoElementSource } from "openwatch";

const client = new OpenWatch({ baseUrl: "/api/openwatch" });
const stream = await client.live.connect({ watches });

stream.on("result", (r) => console.log(r.t, r.answers));

const source = VideoElementSource.fromMediaStream(mediaStream);
const ac = new AbortController();
for await (const frame of source.frames(5, ac.signal)) {
  await stream.send(frame);
}
await stream.close();
```

## Recorded Videos (`POST /v1/streams` + `PUT /video`)

```ts
const analysis = await client.analyzeVideo(videoBytesOrFile, watches, { fps: 5 });
const frame0Jpg = await client.getStreamFrame(analysis.video_id, 0);
console.log(analysis.frames.length, frame0Jpg.byteLength);
```

## Supported Frame Inputs & Helpers

| Input / Helper                                    | Environment               | Notes                                                        |
| ------------------------------------------------- | ------------------------- | ------------------------------------------------------------ |
| `Uint8Array` / `ArrayBuffer` / `Buffer`           | Node, edge, browsers      | Raw JPEG, PNG, or WebP bytes                                 |
| `Blob` / `File`                                   | Browsers, Node 22+        | Encoded image blobs                                          |
| `HTMLCanvasElement` / `OffscreenCanvas`           | Browsers, Web Workers     | Auto-encodes JPEG (`jpegQuality`)                            |
| `HTMLVideoElement` / `ImageBitmap` / `VideoFrame` | Browsers, WebRTC, LiveKit | Draws & encodes JPEG via canvas                              |
| `VideoElementSource`                              | Browsers                  | Async frame iterator for `<video>`, `MediaStream`, or `File` |
| `Images`                                          | All                       | Async iterator over in-memory frames                         |

## Configuration

| Variable             | Purpose                                                                               |
| -------------------- | ------------------------------------------------------------------------------------- |
| `RESPAN_API_KEY`     | Respan API key (server-side only; fallback: `OPENWATCH_API_KEY` / `SPAN03_API_KEY`)   |
| `OPENWATCH_BASE_URL` | API root when `baseUrl` is omitted or blank. Defaults to `https://gateway.respan.ai`. |

TypeScript clients, including `V3Client`, and the Next.js proxy
use the first nonblank value from `baseUrl`, `OPENWATCH_BASE_URL`, and the default gateway. In a browser, pass `baseUrl` directly.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

Apache-2.0
