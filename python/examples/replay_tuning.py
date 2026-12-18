"""Tune a watch's hysteresis offline, from a recording, without new inference.

Record once (e.g. ``robot_success.py --record runs/robot.jsonl``), then compare
how different debounce times change the detected states:

    python examples/replay_tuning.py runs/robot.jsonl --watch inside --debounce 0.2 0.6 1.5
"""

from __future__ import annotations

import argparse

from openwatch import Recording, replay


def main(path: str, watch: str, debounces: list[float]) -> None:
    recording = Recording.load(path)
    ids = [q["id"] for q in recording.questions]
    print(f"{len(recording.frames)} recorded frames, questions {ids}")
    for debounce in debounces:
        result = replay(recording, options={watch: {"debounce": debounce}})
        segments = result.timeline.segments(watch)
        spans = ", ".join(
            f"{start:.1f}-{end if end is None else round(end, 1)}s" for start, end, _ in segments
        )
        print(f"debounce={debounce:<4} {len(segments)} state(s): {spans or '-'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tune a watch's hysteresis from a recording.")
    parser.add_argument("recording")
    parser.add_argument("--watch", required=True)
    parser.add_argument("--debounce", type=float, nargs="+", default=[0.2, 0.6, 1.0])
    args = parser.parse_args()
    main(args.recording, args.watch, args.debounce)
