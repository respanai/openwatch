# OpenWatch for TypeScript

The real-time video streaming runtime for AI, in TypeScript for Node, edge runtimes and the browser. Push frames from WebRTC, LiveKit, `<video>` or `<canvas>`, and get typed events, debounced states and a queryable timeline back from Span-03, Respan's real-time video understanding model.

> **Status:** alpha pre-release (`0.1.0-alpha.7`). The API is stabilizing.

## Install

```bash
npm install openwatch@0.1.0-alpha.7
```

ESM only, with no runtime dependencies. Runs in Node 22.4+, edge runtimes and browsers. For RTSP cameras and video files in Node, also install `openwatch-media@0.1.0-alpha.7`.

## Quickstart

Set `RESPAN_API_KEY` on the server, then:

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

## Documentation

- [Full TypeScript guide](https://openwatch.dev/docs/sdks/typescript/): every option, input and example
- [Quickstart](https://openwatch.dev/docs/quickstart/), [Watches](https://openwatch.dev/docs/concepts/watches/), [Events and values](https://openwatch.dev/docs/concepts/events/) and [Filters](https://openwatch.dev/docs/concepts/filters/)
- [Capture RTSP cameras and files with Vp9Source](https://openwatch.dev/docs/guides/vp9-source/)
- Source of these docs: [`docs/`](https://github.com/respanai/openwatch/tree/main/docs) in respanai/openwatch

## Development

See [CONTRIBUTING.md](https://github.com/respanai/openwatch/blob/main/js/CONTRIBUTING.md).

## License

Apache-2.0
