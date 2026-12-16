# Browser & Next.js Proxy

Never expose your `RESPAN_API_KEY` in browser code. For web apps, mount a lightweight proxy route
on your server with `openwatch/next` (standard Web `Request` / `Response`, works in Next.js App
Router, Cloudflare Workers, Deno, Bun, and Node 22.4+).

## 1. Add the Server Route

```ts
// app/api/openwatch/[...path]/route.ts
import { createOpenWatchProxy } from "openwatch/next";

export const { GET, POST, PUT, DELETE } = createOpenWatchProxy({
  // Required: verify the caller is signed in before spending quota.
  authorize: async (request) => Boolean(await getSessionUser(request)),

  // Optional: attach server-controlled attribution headers.
  // Server-configured headers always override any browser-sent value.
  headers: () => ({
    "x-data-respan-params": btoa(JSON.stringify({ customer_identifier: "acme-web" })),
  }),
});
```

Set `RESPAN_API_KEY` in your server environment (never `NEXT_PUBLIC_*`).

## 2. Connect from the Browser

Point `OpenWatch` at your proxy `baseUrl` with no API key. Because browsers cannot send custom
`Authorization` headers on WebSocket upgrades, the SDK authenticates each WebSocket connection
using the single-use `ws_token` returned by `POST /v1/streams` via the `respan-auth.<ws_token>`
subprotocol, and automatically renews it via your proxy (`POST /v1/streams/{id}/ws-token`) on
every reconnect.

```tsx
import { OpenWatch, StateStarted, VideoElementSource } from "openwatch";

const watches = {
  door_open: { type: "yes_no", text: "the door is open" },
  queue_len: { type: "number", text: "people waiting in line" },
} as const;

const client = new OpenWatch({ baseUrl: "/api/openwatch" });
const stream = await client.live.connect({
  watches,
  filters: { door_open: { debounce: [0.6, 1.0] } },
});

stream.on("event", (event) => {
  if (event instanceof StateStarted && event.name === "door_open") {
    console.log(`Door opened at ${event.t.toFixed(1)}s`);
  }
});

// Push directly from a <video>, <canvas>, ImageBitmap, or WebRTC MediaStream loop:
const source = VideoElementSource.fromMediaStream(mediaStream);
const ac = new AbortController();
for await (const frame of source.frames(5, ac.signal)) {
  await stream.send(frame);
}
await stream.close();
```

### Analyze an Uploaded Video File from the Browser

```ts
const analysis = await client.analyzeVideo(uploadedFile, watches, { fps: 2 });
console.log(analysis.frames);
```

## Security & Limits

- **Strict endpoint allow-list**: Only Span-03 health, models, streams (`POST /v1/streams`,
  `GET /v1/streams/{id}`, `DELETE /v1/streams/{id}`), single-use WebSocket tokens
  (`POST /v1/streams/{id}/ws-token`), video uploads (`PUT /v1/streams/{id}/video`), and extracted
  frames (`GET /v1/streams/{id}/frames/{index}`) are forwarded.
- **Streaming video uploads**: `PUT /v1/streams/{id}/video` streams uploaded video bytes directly
  upstream (default `maxVideoBodyBytes`: 100 MiB, matching the Span-03 upload limit) without
  buffering the full file in memory.
- **Chunked body protection**: Non-video `POST` routes enforce `maxBodyBytes` (default 16 MiB)
  incrementally even when `Content-Length` is omitted.
- **Header integrity**: Server-configured `headers` (including `authorization` and
  `x-data-respan-params`) always override client-supplied headers.
