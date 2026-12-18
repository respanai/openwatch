from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections import deque
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from ._websocket import (
    WebSocketClosed,
    WebSocketConnection,
    WebSocketConnector,
)
from .errors import OpenWatchError
from .events import SignalEvent
from .filters import FilterEngine
from .protocol import (
    DEFAULT_MODEL,
    StreamState,
    classify_close_code,
    frame_result,
    is_finite_number,
    validate_server_message,
)
from .signals import Signal
from .signals.verify import VerifierContext
from .timeline import Timeline
from .transport import (
    ACK_INTERVAL_S,
    DEFAULT_HOLD_SECONDS,
    END_DRAIN_TIMEOUT_S,
    MAX_EVENT_QUEUE,
    MAX_OUTBOUND_QUEUE,
    MAX_RESULT_QUEUE,
    WS_CONNECT_TIMEOUT_S,
    build_ws_attach_url,
    connect_and_await_ack,
)
from .vp9 import DEFAULT_MAX_BUFFER_FRAMES, ReplayBuffer, pack_frame

__all__ = ["Stream"]

if TYPE_CHECKING:
    from .api import OpenWatch


@dataclass(frozen=True, slots=True)
class _OutboundFrame:
    seq: int | None
    encoded: bytes


@dataclass(frozen=True, slots=True)
class _OutboundEnd:
    """Last command in a draining stream."""


_OutboundCmd = _OutboundFrame | _OutboundEnd


@dataclass(frozen=True, slots=True)
class _DefaultVerifierContext:
    model: str

    async def ask(self, question: Any) -> Any:
        raise OpenWatchError(
            "question verification needs a verifier_context with ask()", code="invalid_config"
        )


def validate_max_fps(value: float | None) -> float | None:
    if value is None:
        return None
    if is_finite_number(value) and value > 0:
        return float(value)
    raise OpenWatchError(f"max_fps must be finite and > 0, got {value!r}", code="invalid_config")


_T = TypeVar("_T")


class _DeliveryQueue(Generic[_T]):
    """Bound the live backlog and drain final events before surfacing terminal errors."""

    def __init__(self, capacity: int) -> None:
        self.maxsize = capacity
        self._items: deque[_T] = deque()
        self._ready = asyncio.Event()
        self._closed = False
        self._error: OpenWatchError | None = None

    def qsize(self) -> int:
        return len(self._items)

    def push(self, item: _T) -> None:
        if len(self._items) == self.maxsize:
            self._items.popleft()
        self._items.append(item)
        self._ready.set()

    def close(self, error: OpenWatchError | None, final: Iterable[_T] = ()) -> None:
        # Final events are bounded by the active signals. Keep the live backlog intact.
        self._items.extend(final)
        self._closed = True
        self._error = error
        self._ready.set()

    async def receive(self, wait_s: float | None) -> _T | None:
        try:
            async with asyncio.timeout(wait_s):
                while not self._items and not self._closed:
                    self._ready.clear()
                    await self._ready.wait()
        except TimeoutError:
            return None
        if self._items:
            return self._items.popleft()
        if self._error is not None:
            raise self._error
        return None


class Stream:
    """Async pure-Python Span-03 protocol v2 WebSocket stream.

    Features:
    * Explicit state machine (``connecting`` -> ``open`` / ``reconnecting`` -> ``closing``
      -> ``closed`` | ``failed``)
    * VP9 header validation and keyframe-first enforcement on :meth:`send_vp9`
    * Raw JPEG/PNG/WebP forwarding for edge transcoders via :meth:`send_image`
    * Keyframe-aligned :class:`ReplayBuffer` and periodic (~1 s) client acks
    * Reconnect replay without duplicating queued frames or duplicate results
    * Persistent ``hold_seconds`` reconnect deadline and fail-fast on fatal close codes
    * Bounded queues (1024) preserving terminal ``StateEnded`` events and errors
    * Integrated 8-filter :class:`FilterEngine` exposing :meth:`receive`, :meth:`events`,
      :meth:`receive_event`, :attr:`values`, and :attr:`timeline`
    """

    def __init__(
        self,
        *,
        client: OpenWatch,
        created: dict[str, Any],
        max_fps: float | None = None,
        engine: FilterEngine,
        verifier_context: VerifierContext | None = None,
        replay: ReplayBuffer,
        ws_connect: WebSocketConnector,
        ack_interval_s: float = ACK_INTERVAL_S,
        ws_connect_timeout_s: float = WS_CONNECT_TIMEOUT_S,
    ) -> None:
        self._client = client
        self._created = created
        self.stream_id: str = str(created["id"])
        self._engine = engine
        self._verifier_context = (
            verifier_context
            if verifier_context is not None
            else _DefaultVerifierContext(self.model)
        )
        self._replay = replay
        self._dropped_frames: dict[str, int] = {}
        self._ws_connect = ws_connect
        self._ack_interval_s = max(0.05, float(ack_interval_s))
        self._ws_connect_timeout_s = max(0.05, float(ws_connect_timeout_s))
        self._next_image_seq = 0
        self._started_ns = time.monotonic_ns()
        self._last_ms = -1
        self._timestamps: dict[int, int] = {}
        self._max_fps = max_fps
        self._last_paced: float | None = None
        self._state: StreamState = "open"
        self._error: OpenWatchError | None = None
        self._closed = False
        self._close_task: asyncio.Task[None] | None = None
        self._close_event = asyncio.Event()
        self._send_ready = asyncio.Event()
        self._cmd_queue: asyncio.Queue[_OutboundCmd] = asyncio.Queue(maxsize=MAX_OUTBOUND_QUEUE)
        self._result_queue = _DeliveryQueue[dict[str, Any]](MAX_RESULT_QUEUE)
        self._event_queue = _DeliveryQueue[SignalEvent](MAX_EVENT_QUEUE)
        self._worker: asyncio.Task[None]

    def _start(self, ws: WebSocketConnection) -> None:
        self._worker = asyncio.create_task(
            self._Session(self).run(ws), name=f"openwatch-v2-{self.stream_id}"
        )

    @property
    def state(self) -> StreamState:
        """Current state (``open``, ``reconnecting``, ``closing``, ``closed``, ``failed``)."""
        return self._state

    @property
    def error(self) -> OpenWatchError | None:
        """Terminal :class:`OpenWatchError` if the stream entered ``failed``, else ``None``."""
        return self._error

    @property
    def server_ack(self) -> int:
        return self._replay.server_ack

    @property
    def dropped_frames(self) -> dict[str, int]:
        """Cumulative image drops reported by ingress, grouped by reason."""
        return self._dropped_frames.copy()

    @property
    def client_ack(self) -> int:
        return self._replay.client_ack

    @property
    def values(self) -> dict[str, Any]:
        """Snapshot of current filtered values per question id."""
        return self._engine.values

    @property
    def timeline(self) -> Timeline:
        """Client-side :class:`~openwatch.timeline.Timeline` of observations and events."""
        return self._engine.timeline

    def timeline_text(self) -> str:
        """Compact human- and LLM-readable timeline summary."""
        return self._engine.timeline_text()

    def _set_state(self, state: StreamState) -> None:
        self._state = state

    def _fail(self, err: OpenWatchError) -> None:
        if self._error is None:
            self._error = err
        self._set_state("failed")
        self._closed = True
        self._close_event.set()
        self._send_ready.set()

    def _mark_closed(self) -> None:
        if self._state != "failed":
            self._set_state("closed")
        self._closed = True
        self._close_event.set()
        self._send_ready.set()

    def _require_sendable(self) -> None:
        if self._state == "failed":
            raise self._error or OpenWatchError("stream failed", code="transport")
        if self._state in ("closing", "closed") or self._closed:
            raise OpenWatchError("stream is closed", code="closed")

    def set_max_fps(self, max_fps: float | None) -> None:
        self._max_fps = validate_max_fps(max_fps)

    def should_send(self) -> bool:
        """Advisory pacing check: returns ``True`` when the next frame may be encoded/sent."""
        if self._max_fps is None or self._last_paced is None:
            return True
        return (time.monotonic() - self._last_paced) >= (1.0 / self._max_fps) - 1e-6

    async def _wait_for_capacity(self) -> None:
        # No await between taking a slot, assigning a sequence and enqueueing.
        self._require_sendable()
        while self._cmd_queue.full():
            self._send_ready.clear()
            await self._send_ready.wait()
            self._require_sendable()

    async def _take_cmd(self) -> _OutboundCmd:
        command = await self._cmd_queue.get()
        self._send_ready.set()
        return command

    def signal(self, question_id: str) -> Signal:
        """Configure a signal before sending the first frame."""
        return self._engine.signal(question_id)

    @property
    def model(self) -> str:
        return str(self._created.get("model") or DEFAULT_MODEL)

    def _elapsed_ms(self) -> int:
        return (time.monotonic_ns() - self._started_ns) // 1_000_000

    def _record_time(self, seq: int, t_ms: int) -> None:
        self._last_ms = t_ms
        self._timestamps[seq] = t_ms
        self._timestamps.pop(seq - DEFAULT_MAX_BUFFER_FRAMES, None)

    async def send_vp9(self, vp9_bytes: bytes, t_ms: int | None = None) -> int:
        """Push one raw VP9 frame (frame 0 must be a keyframe).

        Returns assigned ``seq``. Never silently drops already-encoded VP9 frames
        (which would break the VP9 reference chain); callers wanting rate limiting
        should check :meth:`should_send` before encoding.
        """
        await self._wait_for_capacity()
        if t_ms is None:
            t_ms = max(self._last_ms + 1, self._elapsed_ms())
        if type(t_ms) is not int or not self._last_ms < t_ms < 1 << 64:
            raise OpenWatchError(
                "t_ms must strictly increase and fit in uint64", code="invalid_config"
            )
        seq = self._replay.push(vp9_bytes, t_ms)
        self._record_time(seq, t_ms)
        encoded = pack_frame(seq, vp9_bytes, t_ms)
        self._last_paced = time.monotonic()
        self._cmd_queue.put_nowait(_OutboundFrame(seq=seq, encoded=encoded))
        return seq

    async def send_image(self, image_bytes: bytes) -> int | None:
        """Push one raw JPEG/PNG/WebP image frame to an image-capable gateway.

        Skips local VP9 header validation so the edge container transcodes to VP9.
        """
        if not image_bytes:
            raise OpenWatchError("image payload must not be empty", code="invalid_config")
        self._require_sendable()
        if not self.should_send():
            return None
        await self._wait_for_capacity()
        if not self.should_send():
            return None
        seq = self._next_image_seq
        self._next_image_seq += 1
        self._record_time(seq, self._elapsed_ms())
        self._last_paced = time.monotonic()
        self._cmd_queue.put_nowait(_OutboundFrame(seq=None, encoded=image_bytes))
        return seq

    async def receive(self, *, wait_s: float | None = None) -> dict[str, Any] | None:
        """Wait for the next raw ``FrameResult`` dict, or ``None`` on timeout/clean end.

        Raises the stream's terminal :class:`OpenWatchError` on failure (preserved across calls).
        """
        return await self._result_queue.receive(wait_s)

    async def results(self) -> AsyncIterator[dict[str, Any]]:
        """Yield raw ``FrameResult`` dicts until the stream ends."""
        while True:
            res = await self.receive()
            if res is None:
                return
            yield res

    async def receive_event(self, *, wait_s: float | None = None) -> SignalEvent | None:
        """Wait for the next filtered :class:`SignalEvent`, or ``None`` on timeout/end."""
        return await self._event_queue.receive(wait_s)

    async def events(self) -> AsyncIterator[SignalEvent]:
        """Yield filtered :class:`SignalEvent` objects until the stream ends."""
        while True:
            ev = await self.receive_event()
            if ev is None:
                return
            yield ev

    async def _apply_message(
        self, kind: str, message: dict[str, Any], client_before: int, server_before: int
    ) -> bool:
        """Apply a validated message and report forward progress since disconnect."""
        if kind == "ack":
            self._replay.apply_server_ack(message["seq"])
            return bool(message["seq"] > server_before)
        if kind == "dropped":
            reason = message["reason"]
            self._dropped_frames[reason] = self._dropped_frames.get(reason, 0) + message["count"]
            return False
        if kind != "result" or message["seq"] < self._replay.client_ack:
            return False

        seq = int(message["seq"])
        t = self._timestamps.get(message.get("client_seq", seq), self._elapsed_ms()) / 1000
        result = frame_result(message, t)
        try:
            events = await self._engine.process_verified(result, self._verifier_context)
        except (ValueError, TypeError, KeyError) as exc:
            raise OpenWatchError(
                f"malformed server result payload: {exc}", code="protocol_error"
            ) from exc
        # Never acknowledge results before verification succeeds.
        self._replay.record_result_received(seq)
        for event in events:
            self._event_queue.push(event)
        self._result_queue.push(result)
        return seq >= client_before

    async def close(self) -> None:
        """Gracefully send ``{"type": "end"}``, finalize states, and delete the remote stream."""
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._drain_and_delete())
        await asyncio.shield(self._close_task)

    async def _drain_and_delete(self) -> None:
        if self._state not in ("closed", "failed"):
            self._state = "closing"
        self._closed = True
        self._close_event.set()
        self._send_ready.set()
        if not self._worker.done():
            try:
                async with asyncio.timeout(END_DRAIN_TIMEOUT_S):
                    if not self._cmd_queue.full():
                        self._cmd_queue.put_nowait(_OutboundEnd())
                    await asyncio.shield(self._worker)
            except TimeoutError:
                self._fail(OpenWatchError("stream drain timed out", code="transport"))
                self._worker.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._worker
        if self._state != "failed":
            self._state = "closed"
        with contextlib.suppress(Exception):
            await self._client.delete_stream_best_effort(self.stream_id)

    async def __aenter__(self) -> Stream:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    class _Session:
        """One worker owns reattachment, replay and pending reads for a stream."""

        def __init__(self, stream: Stream) -> None:
            self.stream = stream
            self.hold = max(0.05, float(stream._created.get("hold_seconds", DEFAULT_HOLD_SECONDS)))
            self.attached = time.monotonic()
            self.deadline: float | None = None
            self.client_before = self.server_before = 0
            self.last_ack = self.image_base = 0
            self.replayed = -1
            self.unsent: _OutboundCmd | None = None

        async def _sleep_or_close(self, delay: float) -> bool:
            """Sleep up to ``delay`` seconds; returns ``True`` if closed during sleep."""
            if delay <= 0.0:
                return self.stream._closed
            try:
                await asyncio.wait_for(self.stream._close_event.wait(), timeout=delay)
                return True
            except TimeoutError:
                return self.stream._closed

        async def reconnect(self) -> WebSocketConnection | None:
            now = time.monotonic()
            if self.deadline is None or now - self.attached >= self.hold:
                self.deadline = now + self.hold
                self.client_before = self.stream._replay.client_ack
                self.server_before = self.stream._replay.server_ack
            deadline = self.deadline
            attempt = 0
            ws_url = str(self.stream._created["ws_url"])
            token = str(self.stream._created["token"])
            question_kinds = self.stream._engine.question_kinds

            while time.monotonic() < deadline and not self.stream._closed:
                attempt += 1
                backoff = min(0.2 * (1 << min(attempt - 1, 5)), 3.0)
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    break
                if await self._sleep_or_close(min(backoff, remaining)):
                    return None
                remaining = deadline - time.monotonic()
                if remaining <= 0.0 or self.stream._closed:
                    break

                url = build_ws_attach_url(
                    ws_url,
                    token,
                    self.stream._replay.client_ack,
                    self.image_base,
                    self.stream._elapsed_ms(),
                )
                try:
                    new_ws, ack_seq = await connect_and_await_ack(
                        self.stream._ws_connect,
                        url,
                        question_kinds,
                        self.stream._ws_connect_timeout_s,
                        deadline,
                    )
                except OpenWatchError as exc:
                    if exc.code == "closed":
                        return None
                    if exc.retryable:
                        continue
                    raise
                except WebSocketClosed as closed:
                    disp = classify_close_code(closed.code)
                    if disp.action == "clean_end":
                        return None
                    if not disp.retryable:
                        err_msg = closed.reason or f"WebSocket closed with code {closed.code}"
                        raise OpenWatchError(err_msg, code=disp.error_code) from closed
                    continue
                except Exception:
                    continue

                self.stream._replay.apply_server_ack(ack_seq)
                frames = self.stream._replay.frames_from(ack_seq)
                try:
                    async with asyncio.timeout(deadline - time.monotonic()):
                        for frame in frames:
                            await new_ws.send_bytes(pack_frame(frame.seq, frame.vp9, frame.t_ms))
                except BaseException as exc:
                    with contextlib.suppress(Exception):
                        await new_ws.close()
                    if not isinstance(exc, Exception):
                        raise
                    continue
                if frames:
                    self.replayed = max(self.replayed, frames[-1].seq)
                self.attached = time.monotonic()
                if ack_seq > self.server_before:
                    self.deadline = None
                return new_ws
            if self.stream._closed:
                return None
            raise OpenWatchError(
                "failed to reconnect within hold_seconds", code="transport", retryable=True
            )

        async def run(self, ws: WebSocketConnection) -> None:
            stream = self.stream
            try:
                while await self._pump(ws):
                    if stream._closed:
                        raise OpenWatchError("connection lost during drain", code="transport")
                    stream._set_state("reconnecting")
                    with contextlib.suppress(Exception):
                        await ws.close()
                    new_ws = await self.reconnect()
                    if new_ws is None:
                        break
                    ws = new_ws
                    if stream._closed:
                        break
                    stream._set_state("open")
            except OpenWatchError as exc:
                stream._fail(exc)
            except Exception as exc:
                stream._fail(OpenWatchError(f"internal stream loop error: {exc}", code="transport"))
            finally:
                with contextlib.suppress(Exception):
                    await ws.close()
                stream._mark_closed()
                stream._event_queue.close(stream._error, stream._engine.finish("stream_ended"))
                stream._result_queue.close(stream._error)

        async def _read_socket(
            self, ws: WebSocketConnection, inbox: asyncio.Queue[str | bytes | Exception]
        ) -> None:
            while True:
                try:
                    raw = await ws.recv()
                except Exception as exc:
                    await inbox.put(exc)
                    return
                await inbox.put(raw)

        async def _deliver(self, inbox: asyncio.Queue[str | bytes | Exception]) -> bool:
            while True:
                outcome = await self._read(await inbox.get())
                if outcome is not None:
                    return outcome

        async def _read(self, raw: str | bytes | Exception) -> bool | None:
            """Return True for retry, False for clean end, None for more messages."""
            stream = self.stream
            if isinstance(raw, WebSocketClosed):
                closed = raw
                disp = classify_close_code(closed.code)
                if disp.action == "clean_end":
                    return False
                if stream._closed and disp.retryable:
                    raise OpenWatchError(
                        f"WebSocket closed during drain ({closed.code})", code="transport"
                    ) from closed
                if disp.retryable:
                    return True
                detail = closed.reason or f"WebSocket closed with code {closed.code}"
                raise OpenWatchError(detail, code=disp.error_code) from closed
            if isinstance(raw, Exception):
                return True
            kind, payload = validate_server_message(raw, stream._engine.question_kinds)
            if kind == "ended":
                return False
            if await stream._apply_message(kind, payload, self.client_before, self.server_before):
                self.deadline = None
            return None

        async def _next(self) -> _OutboundCmd:
            if self.unsent is not None:
                cmd, self.unsent = self.unsent, None
                return cmd
            # Close cannot append an end marker while the queue is full.
            if self.stream._closed and self.stream._cmd_queue.empty():
                return _OutboundEnd()
            return await self.stream._take_cmd()

        async def _pump(self, ws: WebSocketConnection) -> bool:
            """Run one attachment. Retain any dequeued command that lost a race with disconnect."""
            inbox: asyncio.Queue[str | bytes | Exception] = asyncio.Queue(MAX_RESULT_QUEUE)
            reader = asyncio.create_task(self._read_socket(ws, inbox))
            delivery = asyncio.create_task(self._deliver(inbox))
            command: asyncio.Task[_OutboundCmd] | None = asyncio.create_task(self._next())
            tick = asyncio.create_task(asyncio.sleep(self.stream._ack_interval_s))
            try:
                while True:
                    pending: set[asyncio.Task[Any]] = {delivery, tick}
                    if command is not None:
                        pending.add(command)
                    done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                    if delivery in done:
                        return delivery.result()
                    if command is not None and command in done:
                        cmd = command.result()
                        command = None
                        if isinstance(cmd, _OutboundEnd):
                            try:
                                await ws.send_text(json.dumps({"type": "end"}))
                            except Exception as exc:
                                raise OpenWatchError(
                                    "failed to send end", code="transport"
                                ) from exc
                        else:
                            if cmd.seq is None or cmd.seq > self.replayed:
                                if cmd.seq is None:
                                    self.image_base += 1
                                try:
                                    await ws.send_bytes(cmd.encoded)
                                except Exception:
                                    return True
                            command = asyncio.create_task(self._next())
                    if tick in done:
                        ack = self.stream._replay.client_ack
                        if ack > self.last_ack:
                            try:
                                await ws.send_text(json.dumps({"type": "ack", "seq": ack}))
                            except Exception:
                                return True
                            self.last_ack = ack
                        tick = asyncio.create_task(asyncio.sleep(self.stream._ack_interval_s))
            finally:
                if command is not None and command.done() and not command.cancelled():
                    self.unsent = command.result()
                tasks: list[asyncio.Task[Any]] = [
                    t for t in (reader, delivery, command, tick) if t is not None
                ]
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
