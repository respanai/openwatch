"""Shared capture loop for the Python examples. Keep frames keyed by their input sequence."""

import asyncio
import time
from collections.abc import AsyncIterator, Callable
from contextlib import nullcontext
from pathlib import Path
from typing import Any

from openwatch import Frame, OpenWatch, Recorder, Stream


async def run_images(
    client: OpenWatch,
    frames: AsyncIterator[Frame],
    questions: list[dict[str, Any]],
    filters: dict[str, dict[str, Any]],
    *,
    record: str | Path | None = None,
    on_frame: Callable[[Frame, dict[str, Any], str], None] | None = None,
    on_event: Callable[[Any], None] = print,
) -> Stream:
    pending: dict[int, Frame] = {}
    output = Recorder(record, questions=questions, filters=filters) if record else nullcontext()

    async def results(stream: Stream) -> None:
        async for raw in stream.results():
            if recorder:
                recorder.write(raw)
            if raw.get("error"):
                print(raw["error"])
            # The gateway can drop inputs. Never match frames by arrival order.
            seq = raw.get("client_seq", raw["seq"])
            frame = pending.pop(seq, None)
            if frame is not None and on_frame:
                on_frame(frame, raw, stream.model)

    async def events(stream: Stream) -> None:
        async for event in stream.events():
            on_event(event)

    with output as recorder:
        async with (
            asyncio.TaskGroup() as tasks,
            await client.connect(questions=questions, filters=filters) as stream,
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
                seq = await stream.send_image(frame.data)
                if seq is not None:
                    pending[seq] = frame
                    if len(pending) > 64:
                        del pending[next(iter(pending))]
        return stream
