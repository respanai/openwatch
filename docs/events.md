# Events & Current Values

Raw frame-by-frame model results (`stream.receive()`) fire on every frame (for example, 5 or 10
times per second) and can flicker on individual frames.

When you want clean application triggers instead of raw per-frame output, consume **`stream.events()`**
(or `stream.on("event", ...)` in TypeScript) and read the latest filtered values anytime via
**`stream.values`**.

## Event Types & `stream.values`

Every watch automatically produces filtered transitions on `stream.events()` and keeps its latest
filtered value in `stream.values[name]`:

| Watch `type` | Emitted events (`stream.events()`) | Latest filtered value (`stream.values[name]`) |
|---|---|---|
| `moment` | `EventFired` | Latest fire onset timestamp `t` (or `None` / `null`) |
| `yes_no` | `StateStarted`, `StateEnded` | Current debounced `bool` (or `None` / `null`) |
| `choice` | `StateStarted`, `StateEnded` | Current debounced option `str` (or `None` / `null`) |
| `number` | `CountChanged` | Current smoothed count `float` (or `None` / `null`) |
| `box`, `point` | None (continuous coordinates) | Latest confident `[x1, y1, x2, y2]` or `[x, y]` (or `None` / `null`) |

## Consuming Filtered Events

Use `stream.events()` to react to meaningful transitions, and read `stream.values` for surrounding
context at the moment an event fires:

**Python**

```python
import asyncio
from openwatch import CountChanged, EventFired, OpenWatch, StateEnded, StateStarted

async with (
    OpenWatch() as client,
    client.live.connect(watches=watches, filters=filters) as stream,
):
    async def consume() -> None:
        async for event in stream.events():
            if isinstance(event, StateStarted) and event.name == "door_open":
                print(
                    f"Door opened at {event.t:.1f}s "
                    f"(confirmed at {event.confirmed_t:.1f}s, queue={stream.values['queue_len']})"
                )
            elif isinstance(event, StateEnded) and event.name == "door_open":
                print(f"Door closed after {event.duration:.1f}s (reason: {event.reason})")
            elif isinstance(event, EventFired) and event.name == "person_enters":
                print(f"Person entered at {event.t:.1f}s (conf={event.conf:.2f})")
            elif isinstance(event, CountChanged) and event.name == "queue_len":
                print(f"Queue changed: {event.previous} -> {event.value:g}")

    consumer = asyncio.create_task(consume())
    for frame in my_frames():
        await stream.send(frame)
    await stream.close()
    await consumer
```

**TypeScript**

```ts
import { CountChanged, EventFired, OpenWatch, StateEnded, StateStarted } from "openwatch";

const client = new OpenWatch();
const stream = await client.live.connect({ watches, filters });

// Subscribe via callback (or iterate with `for await (const event of stream.events())`):
stream.on("event", (event) => {
  if (event instanceof StateStarted && event.name === "door_open") {
    console.log(
      `Door opened at ${event.t.toFixed(1)}s ` +
        `(confirmed at ${event.confirmedT.toFixed(1)}s, queue=${stream.values.queue_len})`,
    );
  } else if (event instanceof StateEnded && event.name === "door_open") {
    console.log(`Door closed after ${event.duration.toFixed(1)}s (reason: ${event.reason})`);
  } else if (event instanceof EventFired && event.name === "person_enters") {
    console.log(`Person entered at ${event.t.toFixed(1)}s (conf=${event.conf.toFixed(2)})`);
  } else if (event instanceof CountChanged && event.name === "queue_len") {
    console.log(`Queue changed: ${event.previous} -> ${event.value}`);
  }
});

for (const frame of myFrames()) {
  await stream.send(frame);
}
await stream.close();
```

## Raw Decisions vs. Filtered Events

| Entry point | Frequency | Filtered? | Best for |
|---|---|---|---|
| `stream.receive()` / `stream.on("result")` | Every frame | No (raw model output) | Live HUD overlays, debugging, custom post-processing |
| `stream.events()` / `stream.on("event")` | Only on transitions | Yes (via `filters`) | Alerts, webhooks, agent tool triggers |
| `stream.values` | Synchronous lookup anytime | Yes (via `filters`) | Reading current state/count/location in handlers or UIs |

See [Filters](filters.md) to configure `debounce`, `hysteresis`, `throttle`, `timeout`, `window`,
`deadband`, `integer`, and `min_conf`.
