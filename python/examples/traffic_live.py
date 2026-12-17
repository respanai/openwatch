"""Watch a traffic camera and save the answers for offline replay."""

import argparse
import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from image_loop import run_images

from openwatch import (
    Frame,
    LiveStream,
    OpenWatch,
    VideoFile,
)

FREMONT_ST = "https://wzmedia.dot.ca.gov/D4/W80_at_Fremont_St_Ofr.stream/playlist.m3u8"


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

    async def frames() -> AsyncIterator[Frame]:
        if "://" not in url:
            async for frame in VideoFile(url, duration=minutes * 60).frames(fps=5):
                yield frame
            return
        source = LiveStream(url).frames(fps=5)
        deadline = asyncio.get_running_loop().time() + minutes * 60
        try:
            while True:
                try:
                    async with asyncio.timeout_at(deadline):
                        frame = await anext(source)
                except (StopAsyncIteration, TimeoutError):
                    break
                yield frame
        finally:
            await source.aclose()

    async with OpenWatch() as client:
        stream = await run_images(client, frames(), watches, filters, record=out / "answers.jsonl")
        print(stream.timeline.to_text())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Watch a live traffic camera.")
    parser.add_argument("--url", default=FREMONT_ST, help="HLS or RTSP camera URL")
    parser.add_argument("--minutes", type=float, default=3.0)
    parser.add_argument("--out", type=Path, default=Path("runs/traffic"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    asyncio.run(main(args.url, args.minutes, args.out))
