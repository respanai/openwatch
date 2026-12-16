"""A time-indexed buffer of recent frames.

The Span-03 server stores no frames, so the ring buffer is how on-demand
models (vision LLMs, SAM) get to see the moments *around* an event, including
frames from before it fired.
"""

from __future__ import annotations

import asyncio
import bisect
import contextlib
from collections import deque

from .base import Frame

__all__ = ["RingBuffer"]


class RingBuffer:
    """Keeps the last ``seconds`` of frames, capped at ``max_bytes``."""

    def __init__(self, seconds: float = 10.0, max_bytes: int = 64 * 1024 * 1024) -> None:
        if seconds <= 0:
            raise ValueError("seconds must be positive")
        self.seconds = seconds
        self.max_bytes = max_bytes
        self._frames: deque[Frame] = deque()
        self._bytes = 0
        self._closed = False
        self._waiters: list[tuple[float, asyncio.Future[None]]] = []

    def __len__(self) -> int:
        return len(self._frames)

    @property
    def latest(self) -> Frame | None:
        return self._frames[-1] if self._frames else None

    @property
    def span(self) -> tuple[float, float] | None:
        """``(oldest t, newest t)`` currently held."""
        if not self._frames:
            return None
        return self._frames[0].t, self._frames[-1].t

    def add(self, frame: Frame) -> None:
        if self._frames and frame.t <= self._frames[-1].t:
            return  # keep the buffer sorted by t
        self._frames.append(frame)
        self._bytes += len(frame.data)
        while self._frames and (
            frame.t - self._frames[0].t > self.seconds or self._bytes > self.max_bytes
        ):
            self._bytes -= len(self._frames.popleft().data)
        self._wake()

    def at(self, t: float) -> Frame | None:
        """The newest frame at or before ``t``."""
        i = bisect.bisect_right([f.t for f in self._frames], t)
        return self._frames[i - 1] if i else None

    def window(self, start: float, end: float) -> list[Frame]:
        """Frames with ``start <= t <= end`` that are still held."""
        return [f for f in self._frames if start <= f.t <= end]

    async def clip(self, start: float, end: float, *, max_wait: float | None = None) -> list[Frame]:
        """Frames in ``[start, end]``, waiting for frames up to ``end`` to arrive.

        Returns early when the source ends or after ``max_wait`` seconds.
        """
        if not (self._closed or self._reached(end)):
            future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            self._waiters.append((end, future))
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(future, max_wait)
        return self.window(start, end)

    def close(self) -> None:
        """Mark the source as ended; pending :meth:`clip` calls return."""
        self._closed = True
        self._wake()

    def _reached(self, t: float) -> bool:
        latest = self.latest
        return latest is not None and latest.t >= t

    def _wake(self) -> None:
        pending: list[tuple[float, asyncio.Future[None]]] = []
        for t, future in self._waiters:
            if future.done():
                continue
            if self._closed or self._reached(t):
                future.set_result(None)
            else:
                pending.append((t, future))
        self._waiters = pending
