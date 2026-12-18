from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections import deque
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from .client.ws import (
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
from .vp9 import DEFAULT_MAX_BUFFER_FRAMES, ReplayBuffer, encode_frame

if TYPE_CHECKING:
    from .api import OpenWatch


@dataclass(frozen=True, slots=True)
class _OutboundFrame:
    seq: int | None
    encoded: bytes


@dataclass(frozen=True, slots=True)
class _OutboundEnd:
    done: asyncio.Event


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


class Stream:
    """Async pure-Python Span-03 protocol v2 WebSocket stream.

    Features:
    * Explicit state machine (``connecting`` -> ``open`` / ``reconnecting`` -> ``closing``
      -> ``closed`` | ``failed``)
    * VP9 header validation and keyframe-first enforcement on :meth:`send_vp9`
    * Raw JPEG/PNG/WebP forwarding for edge transcoders via :meth:`send_image`
    * Keyframe-aligned :class:`ReplayBuffer` and periodic (~1 s) client acks
    * Reconnect replay without duplicating queued frames (H4) or duplicate results (P4)
    * Persistent ``hold_seconds`` reconnect deadline (P3) and fail-fast on fatal close codes (H5)
    * Bounded queues (1024) preserving terminal ``StateEnded`` events and errors (P8, P14)
    * Integrated 8-filter :class:`FilterEngine` exposing :meth:`receive`, :meth:`events`,
      :meth:`receive_event`, :attr:`values`, and :attr:`timeline`
    """

    def __init__(
        self,
        *,
        client: OpenWatch,
        ws: WebSocketConnection,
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
        self._image_base = 0
        self._started_ns = time.monotonic_ns()
        self._last_ms = -1
        self._timestamps: dict[int, int] = {}
        self._max_fps = max_fps
        self._last_paced: float | None = None
        self._state: StreamState = "open"
        self._error: OpenWatchError | None = None
        self._closed = False
        self._delete_requested = False
        self._close_event = asyncio.Event()
        self._terminal_event = asyncio.Event()
        self._results_done = False
        self._events_done = False
        self._event_queue_drained = False
        self._terminal_events: deque[SignalEvent] = deque()
        self._end_pending: asyncio.Event | None = None
        self._cmd_queue: asyncio.Queue[_OutboundCmd] = asyncio.Queue(maxsize=MAX_OUTBOUND_QUEUE)
        self._result_queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(
            maxsize=MAX_RESULT_QUEUE
        )
        self._event_queue: asyncio.Queue[SignalEvent | None] = asyncio.Queue(
            maxsize=MAX_EVENT_QUEUE
        )
        self._worker: asyncio.Task[None] = asyncio.create_task(
            self._run_ws_loop(ws),
            name=f"openwatch-v2-{self.stream_id}",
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
        self._terminal_event.set()

    def _mark_closed(self) -> None:
        if self._state != "failed":
            self._set_state("closed")
        self._closed = True
        self._close_event.set()
        self._terminal_event.set()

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

    async def _enqueue_cmd(self, cmd: _OutboundFrame) -> None:
        if not self._cmd_queue.full():
            self._cmd_queue.put_nowait(cmd)
            return
        put_task = asyncio.create_task(self._cmd_queue.put(cmd))
        term_task = asyncio.create_task(self._terminal_event.wait())
        try:
            done, _ = await asyncio.wait(
                {put_task, term_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if put_task not in done:
                put_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await put_task
                self._require_sendable()
        finally:
            if not term_task.done():
                term_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await term_task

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
        self._require_sendable()
        if t_ms is None:
            t_ms = max(self._last_ms + 1, self._elapsed_ms())
        if type(t_ms) is not int or not self._last_ms < t_ms < 1 << 64:
            raise OpenWatchError(
                "t_ms must strictly increase and fit in uint64", code="invalid_config"
            )
        seq = self._replay.push(vp9_bytes, t_ms)
        self._record_time(seq, t_ms)
        encoded = encode_frame(seq, vp9_bytes, t_ms)
        self._last_paced = time.monotonic()
        await self._enqueue_cmd(_OutboundFrame(seq=seq, encoded=encoded))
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
        seq = self._next_image_seq
        self._next_image_seq += 1
        self._record_time(seq, self._elapsed_ms())
        self._last_paced = time.monotonic()
        await self._enqueue_cmd(_OutboundFrame(seq=None, encoded=image_bytes))
        return seq

    async def receive(self, *, wait_s: float | None = None) -> dict[str, Any] | None:
        """Wait for the next raw ``FrameResult`` dict, or ``None`` on timeout/clean end.

        Raises the stream's terminal :class:`OpenWatchError` on failure (preserved across calls).
        """
        if self._results_done:
            if self._error is not None:
                raise self._error
            return None
        try:
            if wait_s is None:
                item = await self._result_queue.get()
            else:
                item = await asyncio.wait_for(self._result_queue.get(), timeout=max(0.0, wait_s))
        except TimeoutError:
            return None
        if item is None:
            self._results_done = True
            # N18: re-enqueue sentinel so all concurrent receive() waiters wake up.
            if self._result_queue.empty():
                with contextlib.suppress(asyncio.QueueFull):
                    self._result_queue.put_nowait(None)
            if self._error is not None:
                raise self._error
            return None
        return item

    async def results(self) -> AsyncIterator[dict[str, Any]]:
        """Yield raw ``FrameResult`` dicts until the stream ends."""
        while True:
            res = await self.receive()
            if res is None:
                return
            yield res

    async def receive_event(self, *, wait_s: float | None = None) -> SignalEvent | None:
        """Wait for the next filtered :class:`SignalEvent`, or ``None`` on timeout/end."""
        if self._events_done:
            return None
        if self._event_queue_drained:
            if self._terminal_events:
                return self._terminal_events.popleft()
            self._events_done = True
            return None
        try:
            if wait_s is None:
                item = await self._event_queue.get()
            else:
                item = await asyncio.wait_for(self._event_queue.get(), timeout=max(0.0, wait_s))
        except TimeoutError:
            return None
        if item is None:
            self._event_queue_drained = True
            # N18: re-enqueue sentinel so all concurrent receive_event() waiters wake up.
            if self._event_queue.empty():
                with contextlib.suppress(asyncio.QueueFull):
                    self._event_queue.put_nowait(None)
            if self._terminal_events:
                return self._terminal_events.popleft()
            self._events_done = True
            return None
        return item

    async def events(self) -> AsyncIterator[SignalEvent]:
        """Yield filtered :class:`SignalEvent` objects until the stream ends."""
        while True:
            ev = await self.receive_event()
            if ev is None:
                return
            yield ev

    def _enqueue_result(self, item: dict[str, Any] | None) -> None:
        if self._result_queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self._result_queue.get_nowait()
        self._result_queue.put_nowait(item)

    def _enqueue_event(self, ev: SignalEvent | None) -> None:
        if self._event_queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self._event_queue.get_nowait()
        self._event_queue.put_nowait(ev)

    async def _sleep_or_close(self, delay: float) -> bool:
        """Sleep up to ``delay`` seconds; returns ``True`` if closed during sleep."""
        if delay <= 0.0:
            return self._closed
        try:
            await asyncio.wait_for(self._close_event.wait(), timeout=delay)
            return True
        except TimeoutError:
            return self._closed

    async def _reconnect(
        self,
        *,
        deadline: float,
        replayed_up_to: int | None,
    ) -> tuple[WebSocketConnection | None, int | None, bool, OpenWatchError | None, int | None]:
        """Attempt reconnect + keyframe replay until ``deadline`` or fatal close code (H4/H5/P12).

        Returns ``(new_ws, new_replayed_up_to, clean_ended, fatal_err, reattach_ack_seq)``.
        """
        attempt = 0
        ws_url = str(self._created["ws_url"])
        token = str(self._created["token"])
        question_kinds = self._engine.question_kinds

        while time.monotonic() < deadline and not self._closed:
            attempt += 1
            backoff = min(0.1 * (1 << min(attempt - 1, 5)), 3.0)
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            if await self._sleep_or_close(min(backoff, remaining)):
                return None, replayed_up_to, True, None, None
            remaining = deadline - time.monotonic()
            if remaining <= 0.0 or self._closed:
                break

            url = build_ws_attach_url(
                ws_url, token, self._replay.client_ack, self._image_base, self._elapsed_ms()
            )
            try:
                new_ws, ack_seq = await connect_and_await_ack(
                    self._ws_connect, url, question_kinds, self._ws_connect_timeout_s, deadline
                )
            except OpenWatchError as exc:
                if exc.code == "closed":
                    return None, replayed_up_to, True, None, None
                return None, replayed_up_to, False, exc, None
            except WebSocketClosed as closed:
                disp = classify_close_code(closed.code)
                if disp.action == "clean_end":
                    return None, replayed_up_to, True, None, None
                if not disp.retryable:
                    err_msg = closed.reason or f"WebSocket closed with code {closed.code}"
                    return (
                        None,
                        replayed_up_to,
                        False,
                        OpenWatchError(err_msg, code=disp.error_code, status=closed.http_status),
                        None,
                    )
                continue
            except Exception:
                continue

            self._replay.apply_server_ack(ack_seq)
            frames = self._replay.frames_from(ack_seq)
            try:
                async with asyncio.timeout(deadline - time.monotonic()):
                    for frame in frames:
                        await new_ws.send_bytes(encode_frame(frame.seq, frame.vp9, frame.t_ms))
            except BaseException as exc:
                with contextlib.suppress(Exception):
                    await new_ws.close()
                if not isinstance(exc, Exception):
                    raise
                continue
            if frames:
                replayed_up_to = max(replayed_up_to or 0, frames[-1].seq)
            return new_ws, replayed_up_to, False, None, ack_seq

        if self._closed:
            return None, replayed_up_to, True, None, None
        return (
            None,
            replayed_up_to,
            False,
            OpenWatchError(
                "failed to reconnect within hold_seconds", code="transport", retryable=True
            ),
            None,
        )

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
            self._enqueue_event(event)
        self._enqueue_result(result)
        return seq >= client_before

    async def _run_ws_loop(self, initial_ws: WebSocketConnection) -> None:
        ws: WebSocketConnection = initial_ws
        last_sent_ack = 0
        ending_event: asyncio.Event | None = None
        reconnecting = False
        reconnect_deadline: float | None = None
        last_attached_at = time.monotonic()
        pre_drop_client_ack = 0
        pre_drop_server_ack = 0
        replayed_up_to: int | None = None
        hold_seconds = max(0.05, float(self._created.get("hold_seconds", DEFAULT_HOLD_SECONDS)))
        question_kinds = self._engine.question_kinds
        cmd_queue = self._cmd_queue
        unsent: list[asyncio.Task[_OutboundCmd]] = []
        ack_interval_s = self._ack_interval_s

        try:
            while True:
                if reconnecting:
                    self._set_state("reconnecting")
                    with contextlib.suppress(Exception):
                        await ws.close()
                    now = time.monotonic()
                    if reconnect_deadline is not None and (now - last_attached_at) >= hold_seconds:
                        # N4: clear stale deadline after stream stayed attached for >= hold_seconds.
                        reconnect_deadline = None
                    if reconnect_deadline is None:
                        # P3: capture first-drop deadline and pre-drop progress markers.
                        reconnect_deadline = now + hold_seconds
                        pre_drop_client_ack = self._replay.client_ack
                        pre_drop_server_ack = self._replay.server_ack
                    (
                        new_ws,
                        replayed_up_to,
                        clean_ended,
                        fatal_err,
                        reattach_ack_seq,
                    ) = await self._reconnect(
                        deadline=reconnect_deadline,
                        replayed_up_to=replayed_up_to,
                    )
                    if fatal_err is not None:
                        self._fail(fatal_err)
                        break
                    if clean_ended or new_ws is None:
                        self._mark_closed()
                        break
                    ws = new_ws
                    last_attached_at = time.monotonic()
                    self._set_state("open")
                    # P3: only reset hold deadline if server_ack actually advanced past pre-drop.
                    if reattach_ack_seq is not None and reattach_ack_seq > pre_drop_server_ack:
                        reconnect_deadline = None
                    reconnecting = False

                recv_task: asyncio.Task[str | bytes] = asyncio.create_task(ws.recv())
                cmd_task: asyncio.Task[_OutboundCmd] | None = (
                    (unsent.pop() if unsent else asyncio.create_task(cmd_queue.get()))
                    if ending_event is None
                    else None
                )
                ack_task: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(ack_interval_s))
                should_exit_outer = False

                try:
                    while True:
                        if (
                            ending_event is None
                            and self._end_pending is not None
                            and self._cmd_queue.empty()
                            and (cmd_task is None or not cmd_task.done())
                        ):
                            ending_event = self._end_pending
                            self._end_pending = None
                            try:
                                await ws.send_text(json.dumps({"type": "end"}))
                            except Exception:
                                self._fail(OpenWatchError("failed to send end", code="transport"))
                                should_exit_outer = True
                                break

                        pending: set[asyncio.Task[Any]] = {recv_task, ack_task}
                        if cmd_task is not None:
                            pending.add(cmd_task)
                        done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)

                        if recv_task in done:
                            try:
                                raw_in = recv_task.result()
                            except WebSocketClosed as closed:
                                if cmd_task is not None and cmd_task in done:
                                    maybe_cmd = cmd_task.result()
                                    if isinstance(maybe_cmd, _OutboundEnd):
                                        ending_event = maybe_cmd.done
                                disp = classify_close_code(closed.code)
                                if disp.action == "clean_end":
                                    self._mark_closed()
                                    should_exit_outer = True
                                elif ending_event is not None or self._closed:
                                    self._fail(
                                        OpenWatchError(
                                            f"WebSocket closed during drain ({closed.code})",
                                            code="transport",
                                        )
                                    )
                                    should_exit_outer = True
                                elif disp.retryable:
                                    reconnecting = True
                                else:
                                    msg = (
                                        closed.reason or f"WebSocket closed with code {closed.code}"
                                    )
                                    self._fail(
                                        OpenWatchError(
                                            msg,
                                            code=disp.error_code,
                                            status=closed.http_status,
                                        )
                                    )
                                    should_exit_outer = True
                                break
                            except Exception:
                                if ending_event is not None or self._closed:
                                    self._fail(
                                        OpenWatchError(
                                            "connection lost during drain", code="transport"
                                        )
                                    )
                                    should_exit_outer = True
                                else:
                                    reconnecting = True
                                break

                            try:
                                mtype, payload = validate_server_message(raw_in, question_kinds)
                            except OpenWatchError as proto_err:
                                self._fail(proto_err)
                                should_exit_outer = True
                                break

                            try:
                                if mtype == "ended":
                                    self._mark_closed()
                                    should_exit_outer = True
                                    break
                                if await self._apply_message(
                                    mtype, payload, pre_drop_client_ack, pre_drop_server_ack
                                ):
                                    reconnect_deadline = None
                            except OpenWatchError as exc:
                                self._fail(exc)
                                should_exit_outer = True
                                break

                            recv_task = asyncio.create_task(ws.recv())

                        if cmd_task is not None and cmd_task in done:
                            cmd = cmd_task.result()
                            cmd_task = None
                            if isinstance(cmd, _OutboundEnd):
                                ending_event = cmd.done
                                try:
                                    await ws.send_text(json.dumps({"type": "end"}))
                                except Exception:
                                    self._fail(
                                        OpenWatchError("failed to send end", code="transport")
                                    )
                                    should_exit_outer = True
                                    break
                            else:
                                # H4: skip queued frames already sent by reconnect replay.
                                if (
                                    cmd.seq is not None
                                    and replayed_up_to is not None
                                    and cmd.seq <= replayed_up_to
                                ):
                                    pass
                                else:
                                    try:
                                        if cmd.seq is None:
                                            self._image_base += 1
                                        await ws.send_bytes(cmd.encoded)
                                    except Exception:
                                        reconnecting = True
                                        break
                                cmd_task = asyncio.create_task(cmd_queue.get())

                        if ack_task in done:
                            cur_ack = self._replay.client_ack
                            if cur_ack > last_sent_ack:
                                try:
                                    await ws.send_text(json.dumps({"type": "ack", "seq": cur_ack}))
                                    last_sent_ack = cur_ack
                                except Exception:
                                    reconnecting = True
                                    break
                            ack_task = asyncio.create_task(asyncio.sleep(ack_interval_s))
                finally:
                    # A simultaneous socket failure and queue read must preserve the
                    # first unsent frame ahead of any images added during reconnect.
                    if reconnecting and cmd_task is not None and cmd_task.done():
                        unsent.append(cmd_task)
                    tasks: list[asyncio.Task[Any]] = [
                        task for task in (recv_task, cmd_task, ack_task) if task is not None
                    ]
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)

                if should_exit_outer:
                    break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._fail(OpenWatchError(f"internal stream loop error: {exc}", code="transport"))
        finally:
            with contextlib.suppress(Exception):
                await ws.close()
            if self._state not in ("closed", "failed"):
                self._mark_closed()
            # P8: store terminal StateEnded events in dedicated deque so they are never evicted.
            for ev in self._engine.finish("stream_ended"):
                self._terminal_events.append(ev)
            self._enqueue_event(None)
            self._enqueue_result(None)
            if ending_event is not None:
                ending_event.set()
            if self._end_pending is not None:
                self._end_pending.set()

    async def close(self) -> None:
        """Gracefully send ``{"type": "end"}``, finalize states, and delete the remote stream."""
        if self._delete_requested:
            return
        self._delete_requested = True
        if self._state not in ("closed", "failed"):
            self._state = "closing"
        self._closed = True
        self._close_event.set()
        self._terminal_event.set()
        done = asyncio.Event()
        if not self._worker.done():
            try:
                self._cmd_queue.put_nowait(_OutboundEnd(done=done))
            except asyncio.QueueFull:
                self._end_pending = done
            done_waiter = asyncio.create_task(done.wait())
            try:
                await asyncio.wait(
                    {done_waiter, self._worker},
                    timeout=END_DRAIN_TIMEOUT_S,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not done_waiter.done():
                    done_waiter.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await done_waiter
        if not self._worker.done():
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
