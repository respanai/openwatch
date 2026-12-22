# OpenWatch for TypeScript

Use Node.js 22.4 or newer with ES modules. Keep npm optional dependencies enabled for RTSP and local VP9. Set `RESPAN_API_KEY` on the server.

```sh
npm install openwatch@0.1.0-alpha.10
```

## Watch a video

Save this example as `watch.mjs` alongside `doorway.mp4` and run `node watch.mjs`.

A string asks a yes/no question. Each result includes the time `t` in seconds and the answers for that frame.

```ts
import { OpenWatch } from "openwatch";

const client = new OpenWatch();
const source = "doorway.mp4";
for await (const result of client.watch(source, "Is anyone here?")) {
  console.log(result.t, result.answers);
}
```

For several questions, pass an array of objects with distinct IDs. Here both questions ask for a count. Use `answer.question` to identify the count. Options such as `fps` go in the third argument.

```ts
const results = client.watch(
  "traffic.mp4",
  [
    { id: "people", text: "How many people are visible?", type: "count" },
    { id: "cars", text: "How many cars are visible?", type: "count" },
  ],
  { fps: 4 },
);

for await (const result of results) {
  for (const answer of result.answers ?? []) {
    console.log(result.t, answer.question, answer.value.count);
  }
}
```

For type hints, you can also import `Question` from `openwatch` and use `Question.count("How many people are visible?", { id: "people" })`. The six helpers are `yesNo`, `count`, `moment`, `choice`, `points` and `boxes`. Each helper accepts an optional `id`. The SDK assigns `q1`, `q2`, … in order, skipping all explicit IDs in the list. Points and boxes omit heatmaps by default. The same inputs work in `client.watch(source, { questions, fps: 4 })` and `client.connect({ questions })`.

For local VP9 on a file or RTSP camera, pass `{ encodeLocally: true }` as the third argument to `watch()`. Compressed live forwarding requires gateway support.

### Choosing an input

| Source passed to `client.watch(source, { questions })` | Default behavior                                                                                                                                                 |
| ------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Node file path, browser `File` or `Blob`               | Upload original video, including animated GIF. For large files, upload in parts and poll the resulting job.                                                      |
| HTTP(S) URL                                            | Fetch locally and forward the media. Supports files, multipart MJPEG, unencrypted HLS (TS or fMP4) and continuous TS.                                            |
| Node RTSP or RTSPS URL                                 | Use the local GStreamer worker to forward H.264 or H.265 access units, or MJPEG images.                                                                          |
| Image file, encoded image bytes or iterable of images  | Send one at a time, waiting for a result before reading the next. JPEG, PNG, WebP, BMP, TIFF, AVIF, HEIC and HEIF are recognized. GIF bytes send a single image. |
| Playing video, canvas, OffscreenCanvas or MediaStream  | Sample JPEG frames in the browser. Pass a camera or screen stream acquired with the browser’s permission APIs.                                                   |
| ImageBitmap or VideoFrame                              | Capture one image. The caller owns the frame and closes it after use.                                                                                            |

Compressed live forwarding requires a gateway that explicitly acknowledges the encoding. An older gateway will reject this path. For Node file paths or RTSP, pass `{ questions, encodeLocally: true }` to send VP9 instead. The same option uses WebCodecs in a browser for playing video, canvas and MediaStream inputs. Set `fps` (default 5) and `res` (default 640) to tune capture. Pass an `AbortSignal` as `signal` to interrupt a pending read, or break the loop to release resources.

The npm package installs OpenWatch Media automatically for the current platform. Keep npm optional dependencies enabled for RTSP or local VP9.

In the browser, use `new OpenWatch({ baseUrl: "/api/span03" })`. On your server, export `GET`, `POST`, `PUT` and `DELETE` from `createOpenWatchProxy({ authorize })` in `openwatch/next`. Authenticate each request and allow at least 8 MiB per upload part. Use trusted media URLs. The SDK follows HLS playlist references, blocks HTTP redirects and keeps the gateway key off source requests. Browser sources need appropriate CORS permissions.

## Sending a snapshot

Pass `"door.jpg"` to `watch()` to ask the same questions about a photo. If you already have a capture loop, use `connect()` and send each image yourself. This example reads `door.jpg` from the working directory.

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

Use Node.js 22.4 or newer. `stream.sendVp9(packet, 731)` sends one raw VP9 frame. The default stream returns raw results only. To read changes with `stream.events()`, include the question ID in `filters` when connecting. Set `new OpenWatch({ baseUrl })` to override the environment. In a browser, create streams through your authenticated application server and keep the API key there.

The API root defaults to `https://gateway.respan.ai`. Set `OPENWATCH_BASE_URL` to use another gateway. Omit `/v1` from the base URL.

See the [OpenWatch documentation](https://openwatch.dev/docs/) for filters and video capture.
