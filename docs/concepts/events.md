# Events and current values

Use `receive` for per-frame results. Use `events()` for filtered changes. Run the consumer concurrently with the sender for a continuous stream.

```python
async def consume(stream):
    async for event in stream.events():
        print(event.name, event.t, stream.values)
```

```ts
async function consume(stream: import("openwatch").Stream) {
  for await (const event of stream.events()) {
    console.log(event.name, event.t, stream.values);
  }
}
```

| Event | Meaning |
|---|---|
| `StateStarted` | A yes/no or choice state became active. |
| `StateEnded` | The state changed, expired or was active when the stream finished. Match its ID to the start. |
| `EventFired` | A moment passed the configured thresholds. |
| `CountChanged` | The smoothed count changed enough to pass the deadband. |

`stream.values` reports filtered observations. For actions that require confirmation, consume [verified events](features.md). In Python and TypeScript, both the event and result readers raise the terminal stream error after queued items drain. Event and result queues are bounded. Read them promptly, including while closing the stream.

### Finishing a stream

Finishing ends each active state exactly once. The final `StateEnded` event
retains the last value and its interval. The live yes/no or choice signal then
has no current value or start time and is inactive. Read the events or timeline
to inspect completed states.
