# Connect from a browser

Keep `RESPAN_API_KEY` on your server. The proxy forwards authenticated stream creation, status and deletion requests. The browser uses the WebSocket URL and short-lived token returned by the gateway.

## Next.js route

Put this route in `app/api/span03/[...path]/route.ts`. Replace `auth` with your application’s session check. Authorize access to each stream and enforce a quota for new streams.

```ts
import { createOpenWatchProxy } from "openwatch/next";
import { auth } from "@/auth";

export const { GET, POST, DELETE } = createOpenWatchProxy({
  authorize: async () => Boolean(await auth()),
});
```

## Browser code

```ts
import { OpenWatch } from "openwatch";

async function inspect(jpeg: Uint8Array) {
  const client = new OpenWatch({ baseUrl: "/api/span03" });
  const stream = await client.connect({
    questions: [{ id: "door", type: "yes_no", text: "Is the door open?" }],
  });
  try {
    stream.sendImage(jpeg);
    return await stream.receive(15_000);
  } finally {
    await stream.close();
  }
}
```

Use a [local VP9 encoder](local-vp9.md) when the gateway accepts only VP9. The proxy forwards JSON requests and never receives the video frames.
