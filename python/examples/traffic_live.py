"""Watch a live traffic camera and print filtered events as they happen.

RESPAN_API_KEY=... python examples/traffic_live.py --minutes 3
RESPAN_API_KEY=... python examples/traffic_live.py --url rtsp://camera/stream
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from datetime import datetime
from pathlib import Path
from typing import Any

from openwatch import (
    Category,
    CountChanged,
    EventFired,
    LiveStream,
    OpenWatch,
    RingBuffer,
    StateEnded,
    StateStarted,
)

FREMONT_ST = "https://wzmedia.dot.ca.gov/D4/W80_at_Fremont_St_Ofr.stream/playlist.m3u8"


def now() -> str:
    return datetime.now().strftime("%H:%M:%S")


async def main(url: str, minutes: float, out: Path) -> None:
    watches: dict[str, dict[str, Any]] = {
        "vehicles": {"type": "number", "text": "vehicles on the road"},
        "traffic": {
            "type": "choice",
            "text": "how heavy the traffic is",
            "options": ["light", "moderate", "heavy"],
        },
        "stopped": {"type": "yes_no", "text": "a vehicle is stopped on the road or shoulder"},
        "emergency": {
            "type": "moment",
            "text": "a vehicle with flashing emergency lights appears",
        },
        "truck": {"type": "moment", "text": "a large truck drives by"},
    }
    filters: dict[str, dict[str, Any]] = {
        "vehicles": {"window": 3.0, "deadband": 2.0},
        "traffic": {"debounce": 5.0},
        "stopped": {"debounce": 3.0},
        "emergency": {"throttle": 30.0},
        "truck": {"throttle": 5.0},
    }
    ring = RingBuffer(seconds=30.0)

    async def snapshot(t: float, label: str) -> Path | None:
        frame = ring.at(t)
        if frame is None:
            return None
        path = out / f"{now().replace(':', '')}_{label}.jpg"
        await asyncio.to_thread(path.write_bytes, frame.data)
        return path

    async with (
        OpenWatch() as client,
        client.live.connect(
            watches=watches,
            filters=filters,
            record=out / "answers.jsonl",
            on_state=lambda s, _p, reason: print(f"{now()}  [{s.value}] {reason}"),
        ) as conn,
    ):

        async def consume() -> None:
            async for event in conn.events():
                if isinstance(event, CountChanged) and event.name == "vehicles":
                    print(f"{now()}  vehicles: {event.previous} -> {event.value:g}")
                elif isinstance(event, StateStarted) and event.name == "traffic":
                    print(f"{now()}  traffic is {event.value} (was {event.previous})")
                elif isinstance(event, StateStarted) and event.name == "stopped":
                    where = await conn.ask(
                        Category(
                            "where is the stopped vehicle",
                            ["in a travel lane", "on the shoulder", "on the off-ramp"],
                        )
                    )
                    path = await snapshot(event.confirmed_t, "stopped")
                    print(f"{now()}  ALERT stopped vehicle {where.answer.value} -> {path}")
                elif isinstance(event, StateEnded) and event.name == "stopped":
                    print(f"{now()}  stopped vehicle cleared after {event.duration:.0f}s")
                elif isinstance(event, EventFired) and event.name == "emergency":
                    kind = await conn.ask(
                        Category(
                            "what kind of emergency vehicle is it",
                            ["police car", "ambulance", "fire truck", "tow truck", "other"],
                        )
                    )
                    path = await snapshot(event.t, "emergency")
                    print(f"{now()}  ALERT emergency vehicle: {kind.answer.value} -> {path}")
                elif isinstance(event, EventFired) and event.name == "truck":
                    print(f"{now()}  truck (conf {event.conf:.2f})")

        async def push_frames() -> None:
            async for frame in LiveStream(url).frames(fps=5.0):
                ring.add(frame)
                await conn.send(frame)

        consumer = asyncio.create_task(consume())
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(push_frames(), timeout=minutes * 60.0)
        await conn.close()
        await consumer

        print(f"\nWhat happened:\n{conn.timeline.to_text()}")
        print(f"Answers recorded to {out / 'answers.jsonl'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Watch a live traffic camera.")
    parser.add_argument("--url", default=FREMONT_ST, help="HLS or RTSP camera URL")
    parser.add_argument("--minutes", type=float, default=3.0)
    parser.add_argument("--out", type=Path, default=Path("runs/traffic"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    asyncio.run(main(args.url, args.minutes, args.out))
