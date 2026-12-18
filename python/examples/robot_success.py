"""Track whether a robot placed a pen in a cup and optionally record the answers."""

import argparse
import asyncio
from typing import Any

from image_loop import run_images

from openwatch import OpenWatch, VideoFile


async def main(clip: str, seconds: float | None, record: str | None) -> None:
    questions: list[dict[str, Any]] = [
        {
            "id": "insert",
            "text": "the robot puts the marker pen into the yellow cup",
            "type": "moment",
        },
        {"id": "inside", "text": "the marker pen is inside the yellow cup", "type": "yes_no"},
        {"id": "cup", "text": "the yellow cup", "type": {"boxes": {"heatmap": False}}},
    ]
    filters: dict[str, dict[str, Any]] = {
        "insert": {"throttle": 2.0},
        "inside": {"debounce": (0.6, 1.0)},
    }

    async with OpenWatch() as client:
        frames = VideoFile(clip, duration=seconds).frames(fps=5)
        stream = await run_images(client, frames, questions, filters, record=record)
        print(stream.timeline.to_text())
        print("success" if stream.values.get("inside") else "not done")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Did the robot put the marker pen in the cup?")
    parser.add_argument("clip")
    parser.add_argument("--seconds", type=float, help="only watch the first N seconds")
    parser.add_argument("--record", help="write raw answers to this JSONL file")
    args = parser.parse_args()
    asyncio.run(main(args.clip, args.seconds, args.record))
