# OpenWatch for TypeScript

Set `RESPAN_API_KEY` on the server. The new `watch()` API is available in this checkout. It returns one result per processed frame. For video uploads, `result.t` is the position in the video in seconds.

```ts
import { OpenWatch, type Question } from "openwatch";

const client = new OpenWatch();
const questions: Question[] = [
  { id: "animals", text: "How many animals are visible?", type: "count" },
  { id: "arrival", text: "An animal enters the scene", type: "moment" },
];

for await (const result of client.watch("wildlife.mp4", { questions })) {
  console.log(result.t, result.answers);
}
```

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

The new npm package installs OpenWatch Media automatically for the current platform. Keep npm optional dependencies enabled for RTSP or local VP9. During development, set `OPENWATCH_MEDIA_BIN` to the worker built from this checkout to use RTSP forwarding.

In the browser, use `new OpenWatch({ baseUrl: "/api/span03" })`. On your server, export `GET`, `POST`, `PUT` and `DELETE` from `createOpenWatchProxy({ authorize })` in `openwatch/next`. Authenticate each request and allow at least 8 MiB per upload part. Use trusted media URLs. The SDK follows HLS playlist references, blocks HTTP redirects and keeps the gateway key off source requests. Browser sources need appropriate CORS permissions.

## Sending a snapshot with alpha.8

The published alpha.8 package supports `connect()`. The `watch()` example above requires the development checkout. To send a JPEG without a local encoder, use a gateway with image transcoding enabled and put `door.jpg` in your working directory.

```sh
npm install openwatch@0.1.0-alpha.8
```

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

Use Node.js 22.4 or newer. `stream.sendVp9(packet, 731)` sends one raw VP9 frame. On the development branch, the default stream returns raw results only. To read changes with `stream.events()`, include the question ID in `filters` when connecting. Set `new OpenWatch({ baseUrl })` to override the environment. In a browser, create streams through your authenticated application server and keep the API key there.

The API root defaults to `https://gateway.respan.ai`. Set `OPENWATCH_BASE_URL` to use another gateway. Omit `/v1` from the base URL.

See the [OpenWatch documentation](https://openwatch.dev/docs/) for filters and video capture.
