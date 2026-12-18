"""Shared capture loop for the Python examples. Keep frames keyed by their input sequence."""

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

from openwatch import Frame, OpenWatch, Stream
from openwatch.client import Answer, FrameResult
from openwatch.events import FrameAnswered
from openwatch.recording import Recorder
from openwatch.watches import coerce_watches


def questions(watches: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for name, spec in watches.items():
        kind: Any = spec["type"]
        if kind == "choice":
            kind = {"choice": spec["options"]}
        elif kind == "number":
            kind = "count"
        elif kind == "box":
            kind = {"boxes": {"heatmap": False}}
        result.append({"id": name, "type": kind, "text": spec["text"]})
    return result


async def run_images(
    client: OpenWatch,
    frames: AsyncIterator[Frame],
    watches: dict[str, dict[str, Any]],
    filters: dict[str, dict[str, Any]],
    *,
    record: str | Path | None = None,
    on_frame: Callable[[FrameAnswered], None] | None = None,
    on_event: Callable[[Any], None] = print,
) -> Stream:
    pending: dict[int, tuple[Frame, float]] = {}
    recorder = Recorder(record) if record else None

    async def results(stream: Stream) -> None:
        async for raw in stream.results():
            if raw.get("error"):
                print(raw["error"])
            # The gateway can drop inputs. Never match frames by arrival order.
            seq = raw.get("client_seq", raw["seq"])
            pair = pending.pop(seq, None)
            if pair is None:
                continue
            frame, sent = pair
            answers: list[Answer] = []
            for item in raw.get("answers", []):
                name = item["question"]
                kind = watches[name]["type"]
                value = next(iter(item["value"].values()), None)
                answers.append(
                    Answer(
                        name=name,
                        type=kind,
                        value=value,
                        conf=item["confidence"],
                        fired=value if kind == "moment" else None,
                    )
                )
            event = FrameAnswered(
                t=raw["t"],
                frame_index=frame.index,
                stream_id=stream.stream_id,
                model=stream.model,
                captured_at=frame.captured_at,
                sent_at=sent,
                answered_at=time.time(),
                frame=frame,
                result=FrameResult(frame=raw["seq"], t=raw["t"], answers=answers, client_seq=seq),
            )
            if recorder:
                recorder(event)
            if on_frame:
                on_frame(event)

    async def events(stream: Stream) -> None:
        async for event in stream.events():
            on_event(event)

    try:
        if recorder:
            recorder.start(watches=coerce_watches(watches), meta={"signals": filters})
        async with (
            asyncio.TaskGroup() as tasks,
            await client.connect(questions=questions(watches), filters=filters) as stream,
        ):
            tasks.create_task(results(stream))
            tasks.create_task(events(stream))
            # Image streams use the send clock. Preserve the source cadence for fast file decoders.
            start: float | None = None
            async for frame in frames:
                if start is None:
                    start = time.monotonic() - frame.t
                delay = start + frame.t - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
                sent = time.time()
                seq = await stream.send_image(frame.data)
                if seq is not None:
                    pending[seq] = (frame, sent)
                    if len(pending) > 64:
                        del pending[next(iter(pending))]
        return stream
    finally:
        if recorder:
            recorder.close()
