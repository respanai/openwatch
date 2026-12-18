"""Save candidate frames for human review. A model result alone cannot establish danger."""

import argparse
import asyncio
from pathlib import Path
from typing import Any

from image_loop import run_images

from openwatch import Frame, LiveStream, OpenWatch, Source, VideoFile


async def main(clip: str, live: bool, out: Path) -> None:
    source: Source = LiveStream(clip, input_args=["-re"]) if live else VideoFile(clip)

    questions: list[dict[str, Any]] = [
        {"id": "down", "text": "a person is lying or collapsed on the floor", "type": "yes_no"},
        {
            "id": "person",
            "text": "the person lying on the floor",
            "type": {"boxes": {"heatmap": False}},
        },
    ]
    filters: dict[str, dict[str, Any]] = {
        "down": {"debounce": (1.0, 2.0)},
    }

    await asyncio.to_thread(out.mkdir, parents=True, exist_ok=True)

    def save_candidate(frame: Frame, result: dict[str, Any], _model: str) -> None:
        if any(a["question"] == "down" and a["value"]["yes_no"] for a in result["answers"]):
            (out / f"candidate-{frame.index}.jpg").write_bytes(frame.data)

    async with OpenWatch() as client:
        stream = await run_images(
            client, source.frames(fps=5), questions, filters, on_frame=save_candidate
        )
        print(stream.timeline.to_text())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Alert when someone is down.")
    parser.add_argument("clip")
    parser.add_argument("--live", action="store_true", help="play the file like a live camera")
    parser.add_argument("--out", type=Path, default=Path("runs/fall_alert"))
    args = parser.parse_args()
    asyncio.run(main(args.clip, args.live, args.out))
