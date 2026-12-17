"""Crop OpenCV frames before sending them, then tune debounce from recorded answers."""

import argparse
import asyncio
import importlib
from pathlib import Path
from typing import Any

from image_loop import run_images

from openwatch import OpenCVSource, OpenWatch, replay
from openwatch.events import FrameAnswered

cv2 = importlib.import_module("cv2")
WATCHES: dict[str, dict[str, Any]] = {
    "door_open": {"type": "yes_no", "text": "the warehouse door is open"},
    "person_in": {"type": "moment", "text": "a person enters through the door"},
    "people_cnt": {"type": "number", "text": "how many people are visible"},
    "forklift": {"type": "box", "text": "the forklift"},
}

# 2. Filters — client-side signal smoothing (0 extra inference cost)
FILTERS: dict[str, dict[str, Any]] = {
    "door_open": {"debounce": (0.6, 1.0), "hysteresis": (0.70, 0.40), "timeout": 5.0},
    "person_in": {"throttle": 5.0, "min_conf": 0.75},
    "people_cnt": {"window": 1.5, "deadband": 0.5, "integer": True},
    "forklift": {"min_conf": 0.6},
}


# 3. Transform — bring your own cv2 / PIL / NumPy logic (runs ONLY on frames that pass max_fps)
def crop_and_resize(bgr: Any) -> Any:
    h, w = bgr.shape[:2]
    roi = bgr[int(h * 0.1) : h, 0:w]  # crop top camera timestamp overlay
    return cv2.resize(roi, (1280, 720))


async def main(source: str | int, fps: float, record: Path | None, out: Path) -> None:

    await asyncio.to_thread(out.mkdir, parents=True, exist_ok=True)

    def snapshot(event: FrameAnswered) -> None:
        entered = event.result.get("person_in")
        if entered and entered.fired and event.frame:
            (out / f"person-{event.frame_index}.jpg").write_bytes(event.frame.data)

    async with OpenWatch() as client:
        frames = OpenCVSource(source).frames(fps=fps, transform=crop_and_resize)
        stream = await run_images(
            client, frames, WATCHES, FILTERS, record=record, on_frame=snapshot
        )
        print(stream.timeline.to_text())
    if record:
        print(replay(record, options={"door_open": {"debounce": (1.0, 1.5)}}).timeline.to_text())


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", help="Camera index (0), RTSP/HLS URL, or video path")
    p.add_argument("--fps", type=float, default=5.0)
    p.add_argument("--record", type=Path, default=None)
    p.add_argument("--out", type=Path, default=Path("alerts"))
    args = p.parse_args()
    src: str | int = int(args.source) if args.source.isdigit() else args.source
    asyncio.run(main(src, args.fps, args.record, args.out))
