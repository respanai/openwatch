# OpenWatch for TypeScript

Use Node.js 22.12 or newer with ES modules. Keep npm optional dependencies enabled for RTSP and local VP9.

```sh
npm install openwatch@0.1.0-alpha.12
```

OpenWatch alpha.12 uses the Respan SDK for Span-03 requests. The package manager resolves this dependency automatically. `watch()` uploads the original file to `/v1/streams/videos` by default. Set `RESPAN_API_KEY` on the server.

## Watch a video

Save this example as `watch.mjs` alongside the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) saved as `wildlife.mp4` and run `node watch.mjs`.

A string asks a yes/no question. Each result includes the time `t` in seconds and the answers for that frame.

```ts
import { OpenWatch } from "openwatch";

const client = new OpenWatch();
for await (const result of client.watch("wildlife.mp4", "Is an animal visible?")) {
  console.log(result.t, result.answers);
}
```

[Full TypeScript guide](https://openwatch.dev/docs/sdks/typescript/) · [Multiple questions](https://openwatch.dev/docs/quickstart/#ask-several-questions-at-once) · [Media setup](https://openwatch.dev/docs/guides/vp9-source/) · [Migration guide](https://openwatch.dev/docs/quickstart/#upgrading-to-alpha12)
