"""Alert when someone is down, with a follow-up ask and snapshot.

RESPAN_API_KEY=... python examples/fall_alert.py path/to/cctv.mp4
RESPAN_API_KEY=... python examples/fall_alert.py path/to/cctv.mp4 --live
"""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from typing import Any

from openwatch import (
    LiveStream,
    OpenWatch,
    RingBuffer,
    Source,
    StateEnded,
    StateStarted,
    VideoFile,
)


async def main(clip: str, live: bool, out: Path) -> None:
    source: Source = LiveStream(clip, input_args=["-re"]) if live else VideoFile(clip)
    ring = RingBuffer(seconds=30.0)
    watches: dict[str, dict[str, Any]] = {
        "down": {"type": "yes_no", "text": "a person is lying or collapsed on the floor"},
        "person": {"type": "box", "text": "the person lying on the floor"},
    }
    filters: dict[str, dict[str, Any]] = {
        "down": {"debounce": (1.0, 2.0)},
    }

    async with (
        OpenWatch() as client,
        client.live.connect(
            watches=watches,
            filters=filters,
            queue_policy="drop_oldest" if live else "block",
        ) as conn,
    ):

        async def consume() -> None:
            async for event in conn.events():
                if isinstance(event, StateStarted) and event.name == "down":
                    check = await conn.ask("yes_no:Is anyone in danger in this scene?")
                    if not check.answer.value:
                        continue
                    frame = ring.at(event.confirmed_t)
                    snapshot = None
                    if frame is not None:
                        snapshot = out / f"down_{event.t:06.1f}s.jpg"
                        await asyncio.to_thread(snapshot.write_bytes, frame.data)
                    print(
                        f"{event.t:6.1f}s  ALERT person down "
                        f"(danger={check.answer.value}, saved={snapshot})"
                    )
                elif isinstance(event, StateEnded) and event.name == "down":
                    print(f"{event.t:6.1f}s  clear after {event.duration:.1f}s ({event.reason})")

        consumer = asyncio.create_task(consume())
        async for frame in source.frames(fps=5.0):
            ring.add(frame)
            await conn.send(frame)
        await conn.close()
        await consumer

        print(f"\n{conn.timeline.to_text()}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Alert when someone is down.")
    parser.add_argument("clip")
    parser.add_argument("--live", action="store_true", help="play the file like a live camera")
    parser.add_argument("--out", type=Path, default=Path("runs/fall_alert"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    asyncio.run(main(args.clip, args.live, args.out))
