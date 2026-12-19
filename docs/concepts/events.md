# Events and current values

Use `receive()` to read each result, including repeated answers on different frames. On the development branch, `stream.values` and the timeline start empty and stay empty unless you enable filters. An event reader waits until the stream ends, fails or the read times out.

To receive changes, [configure filters](filters.md) for the relevant question IDs when connecting. For example, `{"door": {"debounce": 0}}` enables immediate door changes. Consecutive frames showing an open door each have a raw answer, but only the transition into the open state starts an event. Run the consumer concurrently with the sender for a continuous stream.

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

`stream.values` reports filtered observations. For actions that require confirmation, consume [verified events](features.md). In Python and TypeScript, both the event and result readers raise the terminal stream error after queued items drain. Each stream buffers up to 1,024 unread results. When full, a new result replaces the oldest unread one. The next result read reports `result_overflow` once for the accumulated loss (`ErrResultOverflow` in Go, `RESULT_OVERFLOW` in Java, `ResultOverflow` in Rust and C++). Read again to receive retained results. This does not close the stream or interrupt the event reader. Keep reading while sending and closing the stream. A repeated sequence number after reconnect is delivered only once.

### Finishing a stream

Finishing ends each active state exactly once. The final `StateEnded` event
retains the last value and its interval. The live yes/no or choice signal then
has no current value or start time and is inactive. Read the events or timeline
to inspect completed states.
