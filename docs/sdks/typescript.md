# OpenWatch for TypeScript

Use Node.js 22.12 or newer with ES modules. Keep npm optional dependencies enabled for RTSP and local VP9. Set `RESPAN_API_KEY` on the server.

```sh
npm install openwatch@0.1.0-alpha.12
```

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

For several questions, pass an array of objects with distinct IDs. Here both questions ask for a count. Use `answer.question` to identify the count. Options such as `fps` go in the third argument.

```ts
import { OpenWatch } from "openwatch";

const client = new OpenWatch();
const results = client.watch("wildlife.mp4", [
  { id: "people", text: "How many people are visible?", type: "count" },
  { id: "cars", text: "How many cars are visible?", type: "count" },
], { fps: 4 });

for await (const result of results) {
  for (const answer of result.answers ?? []) {
    if (answer.value && "count" in answer.value) {
      console.log(result.t, answer.question, answer.value.count);
    }
  }
}
```

For type hints, you can also import `Question` from `openwatch` and use `Question.count("How many people are visible?", { id: "people" })`. The six helpers are `yesNo`, `count`, `moment`, `choice`, `points` and `boxes`. Each helper accepts an optional `id`. The SDK assigns `q1`, `q2`, … in order, skipping all explicit IDs in the list. Points and boxes omit heatmaps by default. The same inputs work in `client.watch(source, { questions, fps: 4 })` and `client.connect({ questions })`.

For local VP9 on a file or RTSP camera, pass `{ encodeLocally: true }` as the third argument to `watch()`. Compressed live forwarding requires gateway support.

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

`stream.sendVp9(packet, 731)` sends one raw VP9 frame. The default stream returns raw results only. To read changes with `stream.events()`, include the question ID in `filters` when connecting. Set `new OpenWatch({ baseUrl })` to override the environment. In a browser, create streams through your authenticated application server and keep the API key there.

The API root defaults to `https://gateway.respan.ai`. Set `OPENWATCH_BASE_URL` to use another gateway. Omit `/v1` from the base URL.

See [local VP9 capture](../guides/vp9-source.md), [filters](../concepts/filters.md) and the [migration guide](../quickstart.md#upgrading-to-alpha12).

### Reading events on long streams

Read events continuously if you need the full history. The live queue holds 1,024
events. At capacity it evicts the oldest event other than a state ending first.
If every queued event is a state ending, a new ending replaces the oldest one
and other incoming events are discarded. Result delivery continues independently.
Final state endings are appended when the stream finishes.
