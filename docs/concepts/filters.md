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

## Configure filters by question ID

```python
questions = [{"id": "door", "type": "yes_no", "text": "Is the door open?"}]
filters = {"door": {"debounce": (0.6, 1.0), "hysteresis": (0.7, 0.4)}}
stream = await client.connect(questions=questions, filters=filters)
```

```ts
const stream = await client.connect({
  questions: [{ id: "door", type: "yes_no", text: "Is the door open?" }],
  filters: { door: { debounce: [0.6, 1.0], hysteresis: [0.7, 0.4] } },
});
```

With these settings the door must stay open for 0.6 seconds before the state starts and closed for 1 second before it ends. Run the [recording example](features.md) to compare thresholds offline.
