# OpenWatch for TypeScript

Use Node.js 22.4 or newer with ES modules. Keep npm optional dependencies enabled for RTSP and local VP9. Set `RESPAN_API_KEY` on the server.

```sh
npm install openwatch@0.1.0-alpha.9
npm install -D tsx
```

## Watch a video

Place `wildlife.mp4` in your working directory. `watch()` uploads the original file and returns answers for each processed frame. The time `t` is in seconds. Save the example as `wildlife.mts` and run `npx tsx wildlife.mts`.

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

For a local file or RTSP camera, pass `encodeLocally: true` to `watch()` to sample and encode VP9 locally. Compressed live forwarding requires a gateway that confirms the input encoding.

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

See [local VP9 capture](../guides/vp9-source.md), [filters](../concepts/filters.md) and the [migration guide](../quickstart.md#upgrading-to-alpha9).

### Reading events on long streams

Read events continuously if you need the full history. The live queue holds 1,024
events. At capacity it evicts the oldest event other than a state ending first.
If every queued event is a state ending, a new ending replaces the oldest one
and other incoming events are discarded. Result delivery continues independently.
Final state endings are appended when the stream finishes.
