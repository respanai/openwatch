"""Push-based live streaming connection (``client.live.connect(...)``).

Provides a non-invasive streaming interface (``1. POST -> 2. WSS -> 3. Close``)
for callers that push frames from their own pipeline (WebRTC, LiveKit, ROS, OpenCV,
custom loops), with built-in :class:`~openwatch.signals.SignalSet`, client-side
``filters``, and :class:`~openwatch.timeline.Timeline`. Reuses
:class:`~openwatch.session.lease.Lease` and
:class:`~openwatch.session.transport.WebSocketTransport` underneath.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import math
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Generator, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, Self, TypeAlias, TypeVar

from ..sources.base import Frame
from ..watches import Watch, WatchesInput, WatchLike, coerce_watches
from .types import AskResult, FrameResult

if TYPE_CHECKING:
    from ..events import LeaseState, SignalEvent
    from ..recording import Recorder
    from ..session.lease import Lease
    from ..session.transport import AnsweredFrame, QueuePolicy
    from ..signals import SignalSet
    from ..sources.ring import RingBuffer
    from ..timeline import Timeline
    from .client import AsyncSpan03

__all__ = ["FrameTransform", "LiveConnection", "LiveNamespace"]

FrameTransform: TypeAlias = Callable[[Any], Any | Awaitable[Any]]
_PACING_EPS = 1e-6

_T = TypeVar("_T")
_MAX_QUEUE = 1024


def _push_bounded(queue: asyncio.Queue[_T | None], item: _T | None) -> None:
    """Enqueue ``item``, dropping the oldest buffered entry if full."""
    if queue.full():
        with contextlib.suppress(asyncio.QueueEmpty):
            queue.get_nowait()
    queue.put_nowait(item)


class LiveConnection:
    """An open ``respan-v1`` push connection managed by :attr:`AsyncSpan03.live`.

    Use as an async context manager (recommended) or call :meth:`close` explicitly::

        async with client.live.connect(watches=watches, filters=filters) as conn:
            await conn.send(frame_bytes)
            async for event in conn.events():
                print(event.t, event.name, event.kind)
    """

    def __init__(
        self,
        client: AsyncSpan03,
        watches: list[Watch],
        *,
        filters: Mapping[str, Mapping[str, Any]] | None = None,
        timeline_seconds: float | None = 3600.0,
        record: str | Path | None = None,
        on_state: Callable[[LeaseState, LeaseState, str], None] | None = None,
        model: str,
        fps: float,
        max_fps: float | None = None,
        transform: FrameTransform | Sequence[FrameTransform] | None = None,
        ring_seconds: float | None = None,
        ring_max_bytes: int = 64 * 1024 * 1024,
        width: int | None,
        height: int | None,
        ws_direct: bool,
        stream_id: str | None,
        use_ws_token: bool,
        queue_policy: QueuePolicy,
        queue_max: int,
    ) -> None:
        from ..recording import Recorder
        from ..session.lease import Lease
        from ..signals import SignalSet, signal_for
        from ..sources.ring import RingBuffer
        from ..timeline import Timeline

        filter_map: dict[str, Mapping[str, Any]] = dict(filters) if filters is not None else {}
        watch_names = {w.name for w in watches}
        unknown = sorted(set(filter_map) - watch_names)
        if unknown:
            raise ValueError(f"filters reference unknown watch names: {', '.join(unknown)}")

        self._watches = watches
        self._fps = fps
        self._max_fps: float | None = None
        self.max_fps = max_fps
        if transform is None:
            self._transforms: tuple[FrameTransform, ...] = ()
        elif callable(transform):
            self._transforms = (transform,)
        else:
            steps = tuple(transform)
            if not all(callable(fn) for fn in steps):
                raise TypeError("transform must be a callable or sequence of callables")
            self._transforms = steps
        self.ring: RingBuffer | None = (
            RingBuffer(seconds=ring_seconds, max_bytes=ring_max_bytes)
            if ring_seconds is not None
            else None
        )
        self._on_state_cb = on_state
        self._recorder: Recorder | None = Recorder(record) if record is not None else None
        self._recorder_started = False
        self.signals: SignalSet = SignalSet(
            signal_for(w, **filter_map.get(w.name, {})) for w in watches
        )
        self.timeline: Timeline = Timeline(timeline_seconds)

        self._initial_size: tuple[int, int] | None = (
            (int(width), int(height)) if width is not None and height is not None else None
        )
        self._opened = False
        self._closed = False
        self._accepting_answers = True
        self._open_lock = asyncio.Lock()
        self._queue: asyncio.Queue[FrameResult | None] = asyncio.Queue(maxsize=_MAX_QUEUE)
        self._event_queue: asyncio.Queue[SignalEvent | None] = asyncio.Queue(maxsize=_MAX_QUEUE)
        self._error: BaseException | None = None
        self._event_error: BaseException | None = None
        self._failed = False
        self._t0: float | None = None
        self._last_t: float | None = None
        self._last_paced_t: float | None = None
        self._last_paced_wall: float | None = None
        self._frame_index = 0
        self._lease: Lease = Lease(
            client,
            watches,
            model=model,
            fps=fps,
            on_state=self._on_state,
            transport="ws",
            queue_policy=queue_policy,
            queue_max=queue_max,
            on_answer=self._on_answer,
            on_error=self._on_error,
            use_ws_token=use_ws_token,
            ws_direct=ws_direct,
            stream_id=stream_id,
        )

    def _on_state(self, state: LeaseState, previous: LeaseState, reason: str) -> None:
        if state.value == "closed" and reason == "server_closed" and not self._closed:
            self._closed = True
            self._accepting_answers = False
            if self.ring is not None:
                self.ring.close()
            for event in self.signals.finish("server_closed"):
                self._emit_signal_event(event)
            if self._recorder is not None:
                from ..events import SessionEnded

                if self._recorder_started:
                    self._recorder(SessionEnded(t=self._last_t or 0.0, reason="server_closed"))
                self._recorder.close()
            _push_bounded(self._queue, None)
            _push_bounded(self._event_queue, None)
        if self._on_state_cb is not None:
            self._on_state_cb(state, previous, reason)

    def _emit_signal_event(self, event: SignalEvent) -> None:
        from ..events import EventFired
        from ..signals import EventSignal

        if isinstance(event, EventFired):
            sig = self.signals[event.name]
            if isinstance(sig, EventSignal) and not sig.admit(event.t):
                return
        self.timeline.add_event(event)
        _push_bounded(self._event_queue, event)

    def _on_answer(self, answered: AnsweredFrame) -> None:
        if not self._accepting_answers:
            return
        _push_bounded(self._queue, answered.result)
        if not len(self.signals) and self._recorder is None:
            return
        from ..events import FrameAnswered

        frame_event = FrameAnswered(
            t=answered.frame.t,
            result=answered.result,
            frame_index=answered.frame.index,
            stream_id=answered.stream_id,
            model=answered.model,
            captured_at=answered.frame.captured_at,
            sent_at=answered.sent_at,
            answered_at=answered.answered_at,
            dropped=answered.dropped,
            frame=answered.frame,
        )
        if self._recorder is not None:
            if not self._recorder_started:
                self._recorder.start(
                    watches=self._watches,
                    meta={"fps": self._fps, "model": answered.model},
                )
                self._recorder_started = True
            self._recorder(frame_event)
        if not len(self.signals):
            return
        observations, signal_events = self.signals.process(frame_event)
        for obs in observations:
            self.timeline.add_observation(obs)
        for event in signal_events:
            self._emit_signal_event(event)

    def _on_error(self, exc: BaseException) -> None:
        self._failed = True
        if self._error is None:
            self._error = exc
        if self._event_error is None:
            self._event_error = exc
        _push_bounded(self._queue, None)
        _push_bounded(self._event_queue, None)

    async def _ensure_open(self, width: int, height: int) -> None:
        if self._opened:
            return
        async with self._open_lock:
            if self._opened:
                return
            if self._closed:
                raise RuntimeError("live connection is closed")
            await self._lease.open(width, height)
            self._opened = True

    async def start(self) -> Self:
        """Open the underlying stream eagerly if ``width`` and ``height`` were provided."""
        if self._initial_size is not None:
            await self._ensure_open(self._initial_size[0], self._initial_size[1])
        return self

    @property
    def stream_id(self) -> str | None:
        return self._lease.stream_id

    @property
    def model(self) -> str:
        return self._lease.model

    @property
    def state(self) -> LeaseState:
        return self._lease.state

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def values(self) -> dict[str, Any]:
        """Current filtered value for each watch, keyed by watch name.

        * ``yes_no`` / ``choice``: debounced current value (``bool`` / ``str`` / ``None``)
        * ``number``: smoothed count level (``float`` / ``None``)
        * ``box`` / ``point``: latest confident bounding box or point (or ``None``)
        * ``moment``: onset timestamp ``t`` of the latest fire (or ``None``)
        """
        from ..signals import CountSignal, EventSignal, LocationSignal, StateSignal

        out: dict[str, Any] = {}
        for sig in self.signals:
            if isinstance(sig, (StateSignal, CountSignal)):
                out[sig.name] = sig.value
            elif isinstance(sig, LocationSignal):
                out[sig.name] = sig.point if sig.watch.type == "point" else sig.box
            elif isinstance(sig, EventSignal):
                out[sig.name] = sig.last_fired
            else:
                out[sig.name] = None
        return out

    @property
    def max_fps(self) -> float | None:
        """Optional send rate limit in frames per second (``None`` = unlimited).

        May be updated dynamically at runtime (for example, 1 fps idle -> 10 fps active).
        """
        return self._max_fps

    @max_fps.setter
    def max_fps(self, value: float | None) -> None:
        if value is not None:
            v = float(value)
            if not math.isfinite(v) or v <= 0.0:
                raise ValueError(f"max_fps must be finite and > 0, got {value!r}")
            self._max_fps = v
        else:
            self._max_fps = None

    def should_send(self, t: float | None = None) -> bool:
        """Return ``True`` if a frame at ``t`` (or now) passes the ``max_fps`` gate.

        Call before expensive preprocessing (e.g. ``cv2.resize`` / ``PIL``) to skip
        excess frames at zero cost. Does not mutate pacing state.
        """
        if self._max_fps is None:
            return True
        min_interval = 1.0 / self._max_fps - _PACING_EPS
        if t is not None:
            if self._last_paced_t is None:
                return True
            return (float(t) - self._last_paced_t) >= min_interval
        if self._last_paced_wall is None:
            return True
        return (time.monotonic() - self._last_paced_wall) >= min_interval

    def _record_explicit_timestamp(self, timestamp: float) -> float:
        if not math.isfinite(timestamp) or timestamp < 0.0:
            raise ValueError(f"frame timestamp t must be finite and >= 0, got {timestamp!r}")
        if self._last_t is not None and timestamp <= self._last_t:
            raise ValueError(
                f"frame timestamp t={timestamp:g} must strictly increase after {self._last_t:g}"
            )
        if self._t0 is None:
            self._t0 = time.monotonic() - timestamp
        self._last_t = timestamp
        return timestamp

    def _next_timestamp(self) -> float:
        now = time.monotonic()
        if self._t0 is None:
            self._t0 = now
            self._last_t = 0.0
            return 0.0
        elapsed = max(0.0, now - self._t0)
        prev = self._last_t if self._last_t is not None else -1e-3
        t = elapsed if elapsed > prev else prev + 1e-3
        self._last_t = t
        return t

    async def send(
        self,
        frame: Frame | Any,
        *,
        t: float | None = None,
        jpeg_quality: int = 85,
        bgr: bool = True,
    ) -> bool:
        """Push one frame over WebSocket.

        Execution order:
        1. ``max_fps`` pacing gate (returns ``False`` before transform or encoding).
        2. Optional ``transform`` hook(s) (returning ``None`` skips the frame -> ``False``).
        3. Automatic JPEG/PNG/WebP encoding for ``np.ndarray``, ``PIL.Image``, PyAV
           ``VideoFrame``, ``Path``, ``bytes``, or :class:`Frame`.
        4. Optional built-in FrameSync ``conn.ring.add(frame)`` when ``ring_seconds`` is set.
        5. Binary WebSocket delivery (returning ``True``).
        """
        from ..sources.encode import encode_frame_bytes

        if self._closed:
            raise RuntimeError("live connection is closed")

        explicit_t: float | None = (
            float(t) if t is not None else (frame.t if isinstance(frame, Frame) else None)
        )
        if explicit_t is not None and self._last_t is not None and explicit_t <= self._last_t:
            raise ValueError(
                f"frame timestamp t={explicit_t:g} must strictly increase after {self._last_t:g}"
            )
        if not self.should_send(explicit_t):
            return False

        current: Any = frame
        for fn in self._transforms:
            res = fn(current)
            if inspect.isawaitable(res):
                res = await res
            if res is None:
                return False
            current = res

        if isinstance(current, Frame):
            target_t = explicit_t if explicit_t is not None else current.t
            timestamp = self._record_explicit_timestamp(target_t)
            f = (
                Frame(
                    data=current.data,
                    t=timestamp,
                    index=current.index,
                    content_type=current.content_type,
                    captured_at=current.captured_at,
                )
                if timestamp != current.t
                else current
            )
        else:
            raw, content_type = encode_frame_bytes(current, jpeg_quality=jpeg_quality, bgr=bgr)
            timestamp = (
                self._record_explicit_timestamp(explicit_t)
                if explicit_t is not None
                else self._next_timestamp()
            )
            f = Frame(
                data=raw,
                t=timestamp,
                index=self._frame_index,
                content_type=content_type,
            )
            self._frame_index += 1

        self._last_paced_t = f.t
        self._last_paced_wall = time.monotonic()
        if self.ring is not None:
            self.ring.add(f)

        width, height = f.size
        try:
            await self._ensure_open(width, height)
            await self._lease.submit(f)
        except (asyncio.CancelledError, ValueError):
            raise
        except Exception as exc:
            self._failed = True
            if self._error is None:
                self._error = exc
            if self._event_error is None:
                self._event_error = exc
            _push_bounded(self._queue, None)
            _push_bounded(self._event_queue, None)
            raise
        return True

    async def ask(self, question: WatchLike) -> AskResult:
        """Ask a one-off question against the open stream's running memory."""
        if self._closed:
            raise RuntimeError("live connection is closed")
        if not self._opened:
            raise RuntimeError("send at least one frame (or pass width/height) before ask()")
        return await self._lease.ask(question)

    async def receive(self) -> FrameResult | None:
        """Wait for the next raw :class:`FrameResult`, or ``None`` once closed."""
        if (self._closed or self._failed) and self._queue.empty():
            if self._error is not None:
                err = self._error
                self._error = None
                raise err
            return None
        item = await self._queue.get()
        if item is None:
            if self._error is not None:
                err = self._error
                self._error = None
                raise err
            return None
        return item

    async def receive_event(self) -> SignalEvent | None:
        """Wait for the next filtered :class:`SignalEvent`, or ``None`` once closed."""
        if (self._closed or self._failed) and self._event_queue.empty():
            if self._event_error is not None:
                err = self._event_error
                self._event_error = None
                raise err
            return None
        item = await self._event_queue.get()
        if item is None:
            if self._event_error is not None:
                err = self._event_error
                self._event_error = None
                raise err
            return None
        return item

    async def events(self) -> AsyncIterator[SignalEvent]:
        """Iterate over filtered signal events (``StateStarted``, ``EventFired``, etc.)."""
        while True:
            event = await self.receive_event()
            if event is None:
                return
            yield event

    def __aiter__(self) -> AsyncIterator[FrameResult]:
        return self._iter_results()

    async def _iter_results(self) -> AsyncIterator[FrameResult]:
        while True:
            item = await self.receive()
            if item is None:
                return
            yield item

    async def close(self) -> None:
        """Drain in-flight frames, finalize signals, close the WebSocket and release the stream."""
        if self._closed:
            return
        self._closed = True
        try:
            if self._opened and not self._failed:
                try:
                    await self._lease.drain()
                finally:
                    await self._lease.close()
            else:
                # Always close the lease so an in-flight lazy open cannot leak a stream.
                await self._lease.close()
            async with self._open_lock:
                if self._lease.info is not None:
                    await self._lease.close()
        finally:
            self._accepting_answers = False
            if self.ring is not None:
                self.ring.close()
            for event in self.signals.finish("session_ended"):
                self._emit_signal_event(event)
            if self._recorder is not None:
                from ..events import SessionEnded

                if self._recorder_started:
                    self._recorder(SessionEnded(t=self._last_t or 0.0, reason="stopped"))
                self._recorder.close()
            _push_bounded(self._queue, None)
            _push_bounded(self._event_queue, None)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()


class _LiveConnector:
    """Awaitable and async-context-manager handle returned by ``client.live.connect(...)``."""

    def __init__(self, conn: LiveConnection) -> None:
        self._conn = conn

    def __await__(self) -> Generator[Any, None, LiveConnection]:
        return self._conn.start().__await__()

    async def __aenter__(self) -> LiveConnection:
        return await self._conn.start()

    async def __aexit__(self, *exc: object) -> None:
        await self._conn.close()


class LiveNamespace:
    """Namespace exposed as ``client.live`` (non-invasive push streaming)."""

    def __init__(self, client: AsyncSpan03) -> None:
        self._client = client

    def connect(
        self,
        watches: WatchesInput = (),
        *,
        filters: Mapping[str, Mapping[str, Any]] | None = None,
        timeline_seconds: float | None = 3600.0,
        record: str | Path | None = None,
        on_state: Callable[[LeaseState, LeaseState, str], None] | None = None,
        model: str | None = None,
        fps: float = 5.0,
        max_fps: float | None = None,
        transform: FrameTransform | Sequence[FrameTransform] | None = None,
        ring_seconds: float | None = None,
        ring_max_bytes: int = 64 * 1024 * 1024,
        width: int | None = None,
        height: int | None = None,
        ws_direct: bool = False,
        stream_id: str | None = None,
        use_ws_token: bool = False,
        queue_policy: QueuePolicy = "drop_oldest",
        queue_max: int | None = None,
    ) -> _LiveConnector:
        """Open a live ``respan-v1`` push connection with optional client-side ``filters``.

        Works both as an async context manager (``async with client.live.connect(...) as conn:``)
        and when awaited directly (``conn = await client.live.connect(...)``).

        When ``width`` and ``height`` are omitted, the stream opens lazily on the first
        :meth:`LiveConnection.send` call using that frame's dimensions.
        """
        from .client import DEFAULT_MODEL

        if (width is None) != (height is None):
            raise ValueError("pass both width and height, or omit both to infer from first frame")
        watch_list = coerce_watches(watches, allow_empty=True)
        resolved_queue_max = (
            (1 if queue_policy == "block" else 2) if queue_max is None else queue_max
        )
        conn = LiveConnection(
            self._client,
            watch_list,
            filters=filters,
            timeline_seconds=timeline_seconds,
            record=record,
            on_state=on_state,
            model=model or DEFAULT_MODEL,
            fps=fps,
            max_fps=max_fps,
            transform=transform,
            ring_seconds=ring_seconds,
            ring_max_bytes=ring_max_bytes,
            width=width,
            height=height,
            ws_direct=ws_direct,
            stream_id=stream_id,
            use_ws_token=use_ws_token,
            queue_policy=queue_policy,
            queue_max=resolved_queue_max,
        )
        return _LiveConnector(conn)
