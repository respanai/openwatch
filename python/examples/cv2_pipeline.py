"""End-to-end real-time OpenWatch pipeline example.

Demonstrates every layer working together without taking over your loop:

    Source (cv2 / RTSP / Webcam)
      -> max_fps gate (skips excess frames BEFORE transform & encoding; dynamically adjustable)
      -> transform hook (bring your own cv2 / PIL / NumPy preprocessing)
      -> Stream (POST /v1/streams -> WSS respan-auth.<ws_token> -> auto-reconnect)
      -> FrameSync (built-in stream.ring RingBuffer indexed by timestamp t)
      -> Watches -> Filters -> Events & stream.values -> Timeline -> Offline Replay

Run::

    export RESPAN_API_KEY="your_respan_api_key"
    python examples/cv2_pipeline.py 0                    # webcam
    python examples/cv2_pipeline.py rtsp://cam/stream1   # RTSP camera
    python examples/cv2_pipeline.py clip.mp4 --record runs/clip.jsonl
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
from pathlib import Path
from typing import Any

from openwatch import (
    CountChanged,
    EventFired,
    OpenWatch,
    StateEnded,
    StateStarted,
    replay,
)

cv2: Any = importlib.import_module("cv2")

# 1. Watches — canonical Span-03 API types (sent to POST /v1/streams)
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
    cap = cv2.VideoCapture(source)
    if not cap.isOpened():
        raise RuntimeError(f"cv2.VideoCapture failed to open {source!r}")

    async with (
        OpenWatch() as client,
        client.live.connect(
            watches=WATCHES,
            filters=FILTERS,
            fps=fps,
            max_fps=fps,  # gate BEFORE transform & encoding; adjustable at runtime
            transform=crop_and_resize,  # also accepts [step1, step2] or async callables
            ring_seconds=10.0,  # built-in FrameSync buffer (stream.ring)
            record=record,
        ) as stream,
    ):

        async def consume_events() -> None:
            async for event in stream.events():
                if isinstance(event, StateStarted) and event.name == "door_open":
                    print(
                        f"[{event.t:6.1f}s] door opened "
                        f"(conf={event.conf:.2f}, people={stream.values['people_cnt']})"
                    )
                    # Adaptive FPS: ramp up while the door is open
                    stream.max_fps = min(10.0, fps * 2.0)

                    # FrameSync: pull the exact frame at event onset from stream.ring
                    if stream.ring is not None:
                        snap = stream.ring.at(event.t)
                        if snap is not None:
                            await asyncio.to_thread(out.mkdir, parents=True, exist_ok=True)
                            await asyncio.to_thread(
                                (out / f"door_{event.t:06.1f}s.jpg").write_bytes, snap.data
                            )

                    # On-demand follow-up question against live visual memory
                    check = await stream.ask("yes_no:is the person wearing a safety vest?")
                    print(f"          safety vest: {check.answer.value}")

                elif isinstance(event, StateEnded) and event.name == "door_open":
                    print(f"[{event.t:6.1f}s] door closed (duration={event.duration:.1f}s)")
                    stream.max_fps = fps  # return to baseline FPS

                elif isinstance(event, EventFired) and event.name == "person_in":
                    print(f"[{event.t:6.1f}s] person entered (conf={event.conf:.2f})")
                    if stream.ring is not None:
                        clip = await stream.ring.clip(event.t - 2.0, event.t + 2.0, max_wait=2.5)
                        print(f"          synced clip: {len(clip)} frames around event")

                elif isinstance(event, CountChanged) and event.name == "people_cnt":
                    print(f"[{event.t:6.1f}s] people: {event.previous} -> {event.value:g}")

        consumer = asyncio.create_task(consume_events())
        try:
            while True:
                read_result: tuple[bool, Any] = await asyncio.to_thread(cap.read)
                ok, bgr = read_result
                if not ok:
                    break
                # One call handles: max_fps gate -> transform -> JPEG encode -> stream.ring -> WSS
                await stream.send(bgr)
        finally:
            cap.release()

        await stream.close()
        await consumer

        print("\n--- Timeline ---")
        print(stream.timeline.to_text())

    if record is not None:
        tuned = replay(record, options={"door_open": {"debounce": (1.0, 1.5)}})
        print("\n--- Offline Re-tuned Replay ---")
        print(tuned.timeline.to_text())


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", help="Camera index (0), RTSP/HLS URL, or video path")
    p.add_argument("--fps", type=float, default=5.0)
    p.add_argument("--record", type=Path, default=None)
    p.add_argument("--out", type=Path, default=Path("alerts"))
    args = p.parse_args()
    src: str | int = int(args.source) if args.source.isdigit() else args.source
    asyncio.run(main(src, args.fps, args.record, args.out))
