# Filters

**Filters** are client-side parameters that control when `stream.events()` emits an event and how
`stream.values` is smoothed. They are never sent to the model API — every duration is measured in
**seconds of video time**, so the same configuration behaves identically across live streams and
offline replays.

## Filter Reference

OpenWatch uses one consistent set of 8 filter parameters across Python, TypeScript, and the
shared conformance spec:

| Parameter | Applies to | Default | What it does |
|---|---|---|---|
| `throttle` | `moment` | `0.0` | Minimum video seconds between delivered `EventFired` events. |
| `debounce` | `yes_no`, `choice` | `(0.6, 1.0)` | Seconds a new value must persist before switching. Scalar or `(on, off)`. |
| `hysteresis` | `yes_no` | `None` | `(upper, lower)` confidence thresholds on `P(yes)`: enter ≥ `upper`, exit ≤ `lower`, hold in between. |
| `timeout` | `yes_no`, `choice` | `3.0` | Seconds without an observation before an active state ends with `reason="stale"`. |
| `window` | `number` | `1.0` | Sliding median smoothing window (seconds) over raw count answers. |
| `deadband` | `number` | `0.6` | Minimum delta from the last reported level required before emitting `CountChanged`. |
| `integer` | `number` | `True` | Round smoothed count levels to whole numbers (round-half-to-even). |
| `min_conf` / `minConf` | all | `None` | Ignore observations with confidence below this threshold (`min_conf` is also accepted in TS). |

## Configuring Filters on `client.live.connect()`

Pass `filters` keyed by watch name alongside `watches`:

**Python**

```python
from openwatch import OpenWatch

watches = {
    "person_enters": {"type": "moment", "text": "a person enters the room"},
    "door_open": {"type": "yes_no", "text": "the door is open"},
    "queue_len": {"type": "number", "text": "people waiting in line"},
}

filters = {
    "person_enters": {"throttle": 5.0, "min_conf": 0.75},
    "door_open": {"debounce": (0.6, 1.0), "hysteresis": (0.7, 0.4), "timeout": 10.0},
    "queue_len": {"window": 2.0, "deadband": 1.0, "integer": True},
}

async with (
    OpenWatch() as client,
    client.live.connect(watches=watches, filters=filters) as stream,
):
    await stream.send(frame)
```

**TypeScript**

```ts
import { OpenWatch } from "openwatch";

const watches = {
  person_enters: { type: "moment", text: "a person enters the room" },
  door_open: { type: "yes_no", text: "the door is open" },
  queue_len: { type: "number", text: "people waiting in line" },
} as const;

const filters = {
  person_enters: { throttle: 5.0, minConf: 0.75 },
  door_open: { debounce: [0.6, 1.0] as const, hysteresis: [0.7, 0.4] as const, timeout: 10.0 },
  queue_len: { window: 2.0, deadband: 1.0, integer: true },
};

const client = new OpenWatch();
const stream = await client.live.connect({ watches, filters });
await stream.send(frame);
await stream.close();
```

## Tuning Without Re-Running Inference

In Python, record a live run once (`client.live.connect(..., record="run.jsonl")`) and iterate on
filter settings offline with `replay()`:

```python
from openwatch import replay

result = replay(
    "run.jsonl",
    options={
        "door_open": {"debounce": (0.8, 1.5), "hysteresis": (0.75, 0.45)},
        "queue_len": {"window": 3.0, "deadband": 1.0},
    },
)
print(result.timeline.to_text())
```
