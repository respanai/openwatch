# OpenWatch for TypeScript

Use a gateway with Span-03 protocol v2 and image transcoding enabled. Set `RESPAN_API_KEY` in your server environment and put a JPEG named `door.jpg` in your working directory.

```sh
npm install openwatch@0.1.0-alpha.7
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

Use Node.js 22.4 or newer. `stream.sendVp9(packet, 731)` sends one raw VP9 frame. Use `for await (const event of stream.events())` to read filtered events. Set `new OpenWatch({ baseUrl })` to override the environment. In a browser, create streams through your authenticated application server and keep the API key there.

The API root defaults to `https://gateway.respan.ai`. Set `OPENWATCH_BASE_URL` to use another gateway. Omit `/v1` from the base URL.

See [local VP9 capture](../guides/vp9-source.md), [filters](../concepts/filters.md) and the [migration guide](../quickstart.md#upgrading-from-alpha6).
