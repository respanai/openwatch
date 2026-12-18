"""Crop OpenCV frames before sending them, then tune debounce from recorded answers."""

import argparse
import asyncio
import importlib
from pathlib import Path
from typing import Any

from image_loop import run_images

from openwatch import Frame, OpenCVSource, OpenWatch, replay

cv2 = importlib.import_module("cv2")
QUESTIONS: list[dict[str, Any]] = [
    {"id": "door_open", "text": "the warehouse door is open", "type": "yes_no"},
    {"id": "person_in", "text": "a person enters through the door", "type": "moment"},
    {"id": "people_cnt", "text": "how many people are visible", "type": "count"},
    {"id": "forklift", "text": "the forklift", "type": {"boxes": {"heatmap": False}}},
]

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

    def snapshot(frame: Frame, result: dict[str, Any], _model: str) -> None:
        if any(a["question"] == "person_in" and a["value"]["moment"] for a in result["answers"]):
            (out / f"person-{frame.index}.jpg").write_bytes(frame.data)

    async with OpenWatch() as client:
        frames = OpenCVSource(source).frames(fps=fps, transform=crop_and_resize)
        stream = await run_images(
            client, frames, QUESTIONS, FILTERS, record=record, on_frame=snapshot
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
