# Verification and timelines

## Verify an event

Enable the `arrival` question with `filters={"arrival": {}}` in Python or `filters: { arrival: {} }` in TypeScript when connecting. Attach a verifier before sending frames. It runs on `StateStarted` and `EventFired`. This example checks the confidence of an arrival event. A verifier can also consult another service.

```python
from openwatch import EventFired, Verification

async def check(event, context):
    passed = isinstance(event, EventFired) and event.conf >= 0.9
    return Verification(passed=passed, source="confidence")

stream.signal("arrival").verify(check, require=True)
```

```ts
import { EventFired } from "openwatch";

stream.signal("arrival").verify(
  async event => ({ passed: event instanceof EventFired && event.conf >= 0.9, source: "confidence" }),
  { require: true },
);
```

With required verification, a rejection suppresses the onset and its matching state ending. Otherwise events carry the verdict in `verification`. Verifier errors fail the stream. Use a timeout on external checks. Raw answers remain available. Required verification keeps pending or rejected states out of the current values and only updates the latest moment after acceptance.

For question-based checks, supply an application context with `ask` through `verifier_context` or `verifierContext` when connecting. Protocol v2 has no built-in follow-up endpoint.

On the development branch, pass a [question](watches.md) to `verify`. The provider receives that question and returns a single v2 answer such as `{"question":"door","value":{"yes_no":true},"confidence":0.92}`. The question ID and value kind must match. A required verification that rejects a moment leaves the throttle available for the next occurrence.

## Inspect the timeline

Use `stream.timeline.to_text()` in Python or `stream.timeline.toText()` in TypeScript to summarize changes. Use `stream.timeline.events()` to inspect admitted events.
