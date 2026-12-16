"""Events emitted by a session, and the hub that delivers them.

Every event carries ``t`` (video or capture time, when it refers to a moment in
the video) and ``at`` (wall-clock time it was emitted). Consumers either
iterate (``async for event in session.subscribe(FrameAnswered)``) or register
listeners.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, ClassVar, TypeVar

from .client import FrameResult, Where
from .sources.base import Frame

__all__ = [
    "CountChanged",
    "CustomEvent",
    "EventFired",
    "EventHub",
    "FrameAnswered",
    "HandlerFailed",
    "LeaseState",
    "SessionEnded",
    "SessionEvent",
    "SessionStateChanged",
    "SignalEvent",
    "StateEnded",
    "StateStarted",
    "Verification",
    "VerificationCompleted",
    "WeightChanged",
]

log = logging.getLogger("openwatch")

E = TypeVar("E", bound="SessionEvent")


class LeaseState(StrEnum):
    """Lifecycle of the server-side stream behind a session."""

    IDLE = "idle"
    WARMING = "warming"  # 503 engine_starting: the GPU is cold-starting
    WAITING_FOR_SLOT = "waiting_for_slot"  # 429: every stream slot is taken
    LIVE = "live"
    REOPENING = "reopening"  # replacing the stream (lost, idle-closed, weight change)
    CLOSED = "closed"


@dataclass(frozen=True, slots=True, kw_only=True)
class SessionEvent:
    kind: ClassVar[str] = "event"

    t: float | None = None
    at: float = field(default_factory=time.time)


@dataclass(frozen=True, slots=True, kw_only=True)
class SessionStateChanged(SessionEvent):
    kind: ClassVar[str] = "state"

    state: LeaseState
    previous: LeaseState
    reason: str
    stream_id: str | None = None
    model: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class FrameAnswered(SessionEvent):
    """Span-03's answers for one frame, with both clocks.

    ``frame`` is the exact image that was answered, so a UI or a snapshot can
    show answers and pixels from the same moment. ``lag`` is how far the answer
    trails the moment it describes. ``dropped`` is how many newer frames were
    skipped before this one to stay current.
    """

    kind: ClassVar[str] = "frame"

    result: FrameResult
    frame_index: int
    stream_id: str
    model: str
    captured_at: float
    sent_at: float
    answered_at: float
    dropped: int = 0
    frame: Frame | None = field(default=None, repr=False)

    @property
    def lag(self) -> float:
        return self.answered_at - self.captured_at


@dataclass(frozen=True, slots=True, kw_only=True)
class WeightChanged(SessionEvent):
    """The session moved to a new model weight (the model's running memory restarted)."""

    kind: ClassVar[str] = "weight"

    previous: str
    current: str


@dataclass(frozen=True, slots=True, kw_only=True)
class Verification:
    """A second opinion on a signal event, from a Span-03 ``ask`` or another model."""

    passed: bool
    source: str  # who verified: "span-03-v14 ask", a vision LLM, ...
    answer: Any = None
    conf: float | None = None
    detail: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class SignalEvent(SessionEvent):
    """Base class for events derived from a watch's answers over time."""

    kind: ClassVar[str] = "signal"

    t: float = 0.0  # signal events always refer to a moment in the video (never None)
    name: str
    source: str  # the model weight that produced the underlying answers
    verification: Verification | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EventFired(SignalEvent):
    """An :class:`Event` watch fired. ``t`` is when it began (its onset)."""

    kind: ClassVar[str] = "fired"

    conf: float
    where: Where | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class StateStarted(SignalEvent):
    """A state began and held long enough to count. ``t`` is when it began.

    ``id`` is stable across the state's lifecycle and matches its
    :class:`StateEnded`. ``confirmed_t`` is when the debounce completed.
    """

    kind: ClassVar[str] = "started"

    id: str
    value: Any
    previous: Any
    confirmed_t: float
    conf: float


@dataclass(frozen=True, slots=True, kw_only=True)
class StateEnded(SignalEvent):
    """A state ended. ``t`` is the end time, ``start_t`` when it began.

    ``reason`` is ``"changed"`` (another value took over), ``"stale"`` (no answers
    for longer than ``timeout``) or ``"session_ended"``.
    """

    kind: ClassVar[str] = "ended"

    id: str
    value: Any
    start_t: float
    peak_conf: float
    reason: str

    @property
    def duration(self) -> float:
        return (self.t or self.start_t) - self.start_t


@dataclass(frozen=True, slots=True, kw_only=True)
class CountChanged(SignalEvent):
    """A ``number`` watch moved to a new level (after smoothing and deadband)."""

    kind: ClassVar[str] = "level"

    value: float
    previous: float | None


@dataclass(frozen=True, slots=True, kw_only=True)
class VerificationCompleted(SessionEvent):
    """A signal event was checked. If ``required`` and it failed, the event was suppressed."""

    kind: ClassVar[str] = "verification"

    event: SignalEvent
    verification: Verification
    required: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class CustomEvent(SessionEvent):
    """An application event published with ``session.emit(name, **data)``."""

    kind: ClassVar[str] = "custom"

    name: str
    data: Mapping[str, Any] = field(default_factory=lambda: dict[str, Any]())


@dataclass(frozen=True, slots=True, kw_only=True)
class HandlerFailed(SessionEvent):
    """A handler raised. The session keeps running."""

    kind: ClassVar[str] = "handler_failed"

    handler: str
    error: BaseException
    trigger: SessionEvent


@dataclass(frozen=True, slots=True, kw_only=True)
class SessionEnded(SessionEvent):
    kind: ClassVar[str] = "ended"

    reason: str
    error: BaseException | None = None


Listener = Callable[[SessionEvent], object]


class EventHub:
    """Fans events out to listeners and async iterators."""

    def __init__(self, max_queue: int = 1024) -> None:
        self._listeners: list[Listener] = []
        self._queues: list[
            tuple[tuple[type[SessionEvent], ...], asyncio.Queue[SessionEvent | None]]
        ] = []
        self._max_queue = max_queue
        self._closed = False

    def add_listener(self, listener: Listener) -> None:
        """``listener(event)`` is called synchronously for every event. Errors are logged."""
        self._listeners.append(listener)

    def publish(self, event: SessionEvent) -> None:
        for listener in self._listeners:
            try:
                listener(event)
            except Exception:
                log.exception("event listener %r failed", listener)
        for kinds, queue in self._queues:
            if kinds and not isinstance(event, kinds):
                continue
            if queue.full():
                queue.get_nowait()  # drop the oldest; a slow reader must not stall the session
                log.warning("event queue full; dropped the oldest event")
            queue.put_nowait(event)

    async def subscribe(self, *kinds: type[E]) -> AsyncIterator[E]:
        """Yield events of the given types (all events if none) until the hub closes."""
        queue: asyncio.Queue[SessionEvent | None] = asyncio.Queue(self._max_queue)
        entry = (tuple(kinds), queue)
        self._queues.append(entry)
        try:
            while not self._closed or not queue.empty():
                event = await queue.get()
                if event is None:
                    break
                yield event  # pyright: ignore[reportReturnType]
        finally:
            self._queues.remove(entry)

    def close(self) -> None:
        self._closed = True
        for _, queue in self._queues:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(None)
