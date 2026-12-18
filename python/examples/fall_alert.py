"""Save candidate frames for human review. A model result alone cannot establish danger."""

import argparse
import asyncio
from pathlib import Path
from typing import Any

from image_loop import run_images

from openwatch import LiveStream, OpenWatch, Source, VideoFile
from openwatch.events import FrameAnswered


async def main(clip: str, live: bool, out: Path) -> None:
    source: Source = LiveStream(clip, input_args=["-re"]) if live else VideoFile(clip)

    watches: dict[str, dict[str, Any]] = {
        "down": {"type": "yes_no", "text": "a person is lying or collapsed on the floor"},
        "person": {"type": "box", "text": "the person lying on the floor"},
    }
    filters: dict[str, dict[str, Any]] = {
        "down": {"debounce": (1.0, 2.0)},
    }

    await asyncio.to_thread(out.mkdir, parents=True, exist_ok=True)

    def save_candidate(event: FrameAnswered) -> None:
        down = event.result.get("down")
        if down and down.value and event.frame:
            (out / f"candidate-{event.frame_index}.jpg").write_bytes(event.frame.data)

    async with OpenWatch() as client:
        stream = await run_images(
            client, source.frames(fps=5), watches, filters, on_frame=save_candidate
        )
        print(stream.timeline.to_text())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Alert when someone is down.")
    parser.add_argument("clip")
    parser.add_argument("--live", action="store_true", help="play the file like a live camera")
    parser.add_argument("--out", type=Path, default=Path("runs/fall_alert"))
    args = parser.parse_args()
    asyncio.run(main(args.clip, args.live, args.out))
