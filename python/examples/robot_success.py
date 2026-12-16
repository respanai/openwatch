"""Did the robot put the marker pen in the cup?

RESPAN_API_KEY=... python examples/robot_success.py path/to/robot.mp4 --record runs/robot.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
from typing import Any

from openwatch import (
    EventFired,
    LocationSignal,
    OpenWatch,
    StateEnded,
    StateStarted,
    VideoFile,
)


async def main(clip: str, seconds: float | None, record: str | None) -> None:
    watches: dict[str, dict[str, Any]] = {
        "insert": {"type": "moment", "text": "the robot puts the marker pen into the yellow cup"},
        "inside": {"type": "yes_no", "text": "the marker pen is inside the yellow cup"},
        "cup": {"type": "box", "text": "the yellow cup"},
    }
    filters: dict[str, dict[str, Any]] = {
        "insert": {"throttle": 2.0},
        "inside": {"debounce": (0.6, 1.0)},
    }

    async with (
        OpenWatch() as client,
        client.live.connect(
            watches=watches,
            filters=filters,
            record=record,
            queue_policy="block",
            on_state=lambda s, _p, reason: print(f"[{s.value}] {reason}"),
        ) as conn,
    ):
        cup = conn.signals["cup"]
        assert isinstance(cup, LocationSignal)

        async def consume() -> None:
            async for event in conn.events():
                if isinstance(event, EventFired) and event.name == "insert":
                    print(f"{event.t:6.1f}s  pen goes in (conf {event.conf:.2f})")
                elif isinstance(event, StateStarted) and event.name == "inside":
                    print(f"{event.t:6.1f}s  pen is inside the cup (cup at {cup.box})")
                elif isinstance(event, StateEnded) and event.name == "inside":
                    print(
                        f"{event.t:6.1f}s  pen no longer inside "
                        f"after {event.duration:.1f}s ({event.reason})"
                    )

        consumer = asyncio.create_task(consume())
        async for frame in VideoFile(clip, duration=seconds).frames(fps=5.0):
            await conn.send(frame)
        await conn.close()
        await consumer

        succeeded = any(
            e.reason == "session_ended" for e in conn.timeline.events(StateEnded, name="inside")
        )
        print("\nTimeline:\n" + conn.timeline.to_text())
        print(f"\nVerdict: {'success' if succeeded else 'not done'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Did the robot put the marker pen in the cup?")
    parser.add_argument("clip")
    parser.add_argument("--seconds", type=float, help="only watch the first N seconds")
    parser.add_argument("--record", help="write raw answers to this JSONL file")
    args = parser.parse_args()
    asyncio.run(main(args.clip, args.seconds, args.record))
