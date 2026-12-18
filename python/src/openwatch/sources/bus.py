"""Decode a source once and fan frames out to several consumers.

Each subscription has its own rate and delivery policy:

* ``"latest"``: a one-frame slot. A newer frame replaces an unread one and the
  replacement is counted as a drop. Used for live consumers that must stay
  current.
* ``"all"``: a bounded queue. When it is full the bus waits (backpressure).
  Used for exhaustive processing of files.

With ``pace=True`` frames are released at their own ``t`` cadence, which turns
a file into a simulated live feed (``replay_realtime``).
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections import deque
from collections.abc import Callable
from typing import Literal, TypeAlias

from .base import Frame, Source

__all__ = ["DeliveryPolicy", "FrameBus", "Subscription"]

DeliveryPolicy: TypeAlias = Literal["latest", "all"]

_EPSILON = 1e-6


class Subscription:
    """One consumer's view of the bus."""

    def __init__(self, policy: DeliveryPolicy, fps: float | None, maxsize: int) -> None:
        if fps is not None and fps <= 0:
            raise ValueError("fps must be positive")
        self.policy: DeliveryPolicy = policy
        self.fps = fps
        self.dropped_total = 0
        self._maxsize = max(1, maxsize)
        self._items: deque[Frame] = deque()
        # poll() is synchronous. Events let it wake producers without a lock
        # or a detached notification task. Recheck the queue after every wake.
        self._available = asyncio.Event()
        self._space = asyncio.Event()
        self._closed = False
        self._error: BaseException | None = None
        self._dropped = 0
        self._next_t: float | None = None

    def _wants(self, frame: Frame) -> bool:
        if self.fps is None:
            return True
        if self._next_t is not None and frame.t < self._next_t - _EPSILON:
            return False
        self._next_t = frame.t + 1.0 / self.fps
        return True

    @property
    def closed(self) -> bool:
        return self._closed

    async def deliver(self, frame: Frame) -> None:
        """Called by :class:`FrameBus` for each frame."""
        if not self._wants(frame):
            return
        if self.policy == "all":
            while len(self._items) >= self._maxsize and not self._closed:
                self._space.clear()
                await self._space.wait()
        if self._closed:
            return
        if self.policy == "latest" and self._items:
            self._items.clear()
            self._dropped += 1
            self.dropped_total += 1
        self._items.append(frame)
        self._available.set()

    async def finish(self, error: BaseException | None = None) -> None:
        """Wake both readers and producers when the source ends."""
        self._closed = True
        self._error = error
        self._available.set()
        self._space.set()

    async def get(self) -> Frame | None:
        """Next frame, or None after the last frame has been drained."""
        while not self._items and not self._closed:
            self._available.clear()
            await self._available.wait()
        if self._items:
            self._space.set()
            return self._items.popleft()
        if self._error is not None:
            raise self._error
        return None

    def poll(self) -> Frame | None:
        """The newest frame already waiting, without blocking (older ones count as dropped)."""
        if not self._items:
            return None
        frame = self._items.pop()
        self._dropped += len(self._items)
        self.dropped_total += len(self._items)
        self._items.clear()
        self._space.set()
        return frame

    def take_dropped(self) -> int:
        """Frames dropped since the last call."""
        dropped, self._dropped = self._dropped, 0
        return dropped

    async def aclose(self) -> None:
        """Stop receiving frames. A producer blocked on a full ``"all"`` queue is released."""
        await self.finish()


class FrameBus:
    """Reads ``source`` at ``fps`` and delivers each frame to every subscription."""

    def __init__(self, source: Source, fps: float, *, pace: bool = False) -> None:
        if fps <= 0:
            raise ValueError("fps must be positive")
        self.source = source
        self.fps = fps
        self.pace = pace
        self.frames_in = 0
        self._subscriptions: list[Subscription] = []
        self._listeners: list[Callable[[Frame], None]] = []

    def subscribe(
        self, policy: DeliveryPolicy = "latest", *, fps: float | None = None, maxsize: int = 8
    ) -> Subscription:
        subscription = Subscription(policy, fps, maxsize)
        self._subscriptions.append(subscription)
        return subscription

    def add_listener(self, listener: Callable[[Frame], None]) -> None:
        """Call ``listener(frame)`` synchronously for every frame (e.g. a ring buffer)."""
        self._listeners.append(listener)

    async def run(self) -> None:
        """Pump frames until the source ends. Subscriptions are closed afterwards."""
        error: BaseException | None = None
        first_t: float | None = None
        wall_start = time.monotonic()
        frames = self.source.frames(self.fps)
        try:
            async for frame in frames:
                if self.pace:
                    if first_t is None:
                        first_t, wall_start = frame.t, time.monotonic()
                    delay = wall_start + (frame.t - first_t) - time.monotonic()
                    if delay > 0:
                        await asyncio.sleep(delay)
                    frame = Frame(frame.data, frame.t, frame.index, frame.content_type)
                self.frames_in += 1
                for listener in self._listeners:
                    listener(frame)
                for subscription in self._subscriptions:
                    if not subscription.closed:
                        await subscription.deliver(frame)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            error = exc
            raise
        finally:
            # Close the source now (e.g. stop ffmpeg) instead of at interpreter shutdown.
            aclose = getattr(frames, "aclose", None)
            if aclose is not None:
                with contextlib.suppress(Exception):
                    await aclose()
            for subscription in self._subscriptions:
                if not subscription.closed:
                    await subscription.finish(error)
