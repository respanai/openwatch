# Features

OpenWatch is the non-invasive perception runtime you drop into your existing video pipeline —
handling WebSocket delivery guarantees, temporal signal filtering, follow-up queries, agent memory,
and offline iteration without taking over your event loop.

## Follow-Up Verification (`stream.ask` & `client.ask_video`)

Reduce false positives on high-stakes alerts by asking a follow-up question against the stream's
running visual memory whenever a filtered event fires:

**Python**

```python
from openwatch import OpenWatch, StateStarted

watches = {"fall": {"type": "yes_no", "text": "a person is lying on the floor"}}
filters = {"fall": {"debounce": 1.0}}

async with (
    OpenWatch() as client,
    client.live.connect(watches=watches, filters=filters) as stream,
):
    async for event in stream.events():
        if isinstance(event, StateStarted) and event.name == "fall":
            check = await stream.ask("yes_no:is the person genuinely down and not sitting?")
            if check.answer.value:
                location = await stream.ask("what area of the room is the person in?")
                print(f"Verified fall at {event.t:.1f}s: {location.answer}")
```

**TypeScript**

```ts
import { OpenWatch, StateStarted } from "openwatch";

const watches = {
  fall: { type: "yes_no", text: "a person is lying on the floor" },
} as const;
const filters = { fall: { debounce: 1.0 } };

const client = new OpenWatch();
const stream = await client.live.connect({ watches, filters });

stream.on("event", async (event) => {
  if (event instanceof StateStarted && event.name === "fall") {
    const check = await stream.ask("yes_no:is the person genuinely down and not sitting?");
    if (check.answer.value) {
      const location = await stream.ask("what area of the room is the person in?");
      console.log(`Verified fall at ${event.t.toFixed(1)}s:`, location.answer);
    }
  }
});
```

For pre-recorded videos analyzed with `client.analyze_video()`, call `client.ask_video(video_id, t, question)`
to query at any exact timestamp `t`.

## Agent Memory (`Timeline`)

Because streaming models are stateless across connections, `stream.timeline` keeps a rolling,
structured history of state intervals, count changes, and events. Export it directly into an LLM
prompt with `to_text()` / `toText()`:

**Python**

```python
summary = stream.timeline.to_text()
print(summary)
```

**TypeScript**

```ts
const summary = stream.timeline.toText();
console.log(summary);
```

## Offline Recording & Replay (Python)

Record raw per-frame model answers to JSONL once (`record="run.jsonl"`), then replay and tune
`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, or `deadband` locally with zero extra
model calls. `Recording.load()` tolerates truncated final lines from crashed runs.

```python
from openwatch import OpenWatch, VideoFile, replay

# 1. Record once during a push run
async with (
    OpenWatch() as client,
    client.live.connect(watches=watches, record="run.jsonl", queue_policy="block") as stream,
):
    async for frame in VideoFile("clip.mp4").frames(fps=5.0):
        await stream.send(frame)

# 2. Tune filters offline in milliseconds
result = replay("run.jsonl", options={"door_open": {"debounce": (0.8, 1.5)}})
print(result.timeline.to_text())
```

## Backpressure & Delivery Policies

Control how `client.live.connect()` behaves when frames are pushed faster than the model answers:

| `queue_policy` / `queuePolicy` | Default `queue_max` | Guarantee |
|---|---|---|
| `"drop_oldest"` (default) | `2` | Best for live cameras & WebRTC: newest frame wins so latency never drifts. |
| `"block"` | `1` | Best for exhaustive analysis: waits for in-flight frames to finish in order and never silently drops results — raises `TransportError` if a disconnect or server drop loses a frame. |

## Built-In Resilience & Security

- **Cold starts & busy slots**: Automatically waits out GPU warm-ups (`warming`) and slot limits
  (`waiting_for_slot`), honoring server `retry_after` hints up to `cold_start_timeout` /
  `busy_timeout`. Observe state transitions via `on_state=` (Python) or `stream.on("state", ...)`
  (TypeScript).
- **Automatic WebSocket reconnect & resume**: Reconnects with bounded backoff, probes stream state
  via `ping` / `resumed`, resumes without dropping frames mid-reconnect, refreshes short-lived
  stream tokens automatically, and never creates a new billed stream on a clean server `1000` close.
- **Zero-key browser proxy**: Ship browser and edge apps safely with `openwatch/next`
  ([Browser & Next.js Proxy](../guides/browser-proxy.md)).
