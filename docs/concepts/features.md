# Verification, timelines and replay

## Verify an event

Attach a verifier before sending frames. It runs on `StateStarted` and `EventFired`. This example checks the confidence of an arrival event. A verifier can also consult another service.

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

With required verification, a rejection suppresses the onset and its matching state ending. Otherwise events carry the verdict in `verification`. Verifier errors fail the stream. Use a timeout on external checks. Raw answers and current values remain available independently of event admission.

For question-based checks, supply an application context with `ask` through `verifier_context` or `verifierContext` when connecting. Protocol v2 has no built-in follow-up endpoint.

## Inspect the timeline

Use `stream.timeline.to_text()` in Python or `stream.timeline.toText()` in TypeScript to summarize changes. Use `stream.timeline.events()` to inspect admitted events.

## Replay a recording in Python

The [robot example](../../python/examples/robot_success.py) can record answers as JSONL. Run the following from the Python directory to compare debounce settings without sending the video again.

```sh
python examples/robot_success.py clip.mp4 --record runs/robot.jsonl
python examples/replay_tuning.py runs/robot.jsonl --watch inside --debounce 0.2 0.6 1.5
```

This local analysis is separate from [VP9 replay during reconnect](../reference/spec.md).
