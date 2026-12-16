"""Stream transports behind :class:`~openwatch.session.lease.Lease`.

* :class:`WebSocketTransport`: full-duplex ``respan-v1`` WebSocket streaming
  (default for ``live`` and ``replay_realtime`` sessions). Packs 20-byte
  big-endian frame headers (JPEG, PNG, WebP), bounds in-flight frames to avoid
  slow-consumer closes while overlapping upload and compute, retries
  ``unavailable`` frames with identical ``client_seq``/``t``/bytes, and
  recovers disconnects via ``ping`` + ``resumed``.
* :class:`HttpTransport`: one HTTP POST per frame (default for ``exhaustive``
  frame-by-frame sessions and compatibility fallback).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Literal, Protocol, TypeAlias

from ..client import (
    AskResult,
    AsyncSpan03,
    FrameResult,
    StreamInfo,
    StreamNotFoundError,
    TransportError,
    WaitHook,
    WebSocketClosed,
    WebSocketConnection,
    encode_frame_message,
    error_from_ws_close,
)
from ..client._retry import RetryState
from ..client.errors import error_from_response
from ..client.ws import MAX_FRAME_BYTES, codec_for_content_type
from ..events import LeaseState
from ..sources import Frame
from ..watches import WatchLike, coerce_watch

__all__ = [
    "AnsweredFrame",
    "HttpTransport",
    "QueuePolicy",
    "StreamTransport",
    "TransportMode",
    "WebSocketTransport",
]

log = logging.getLogger("openwatch")

TransportMode: TypeAlias = Literal["ws", "http"]
QueuePolicy: TypeAlias = Literal["drop_oldest", "block"]


@dataclass(frozen=True, slots=True)
class AnsweredFrame:
    """One answered frame emitted by a transport."""

    frame: Frame
    result: FrameResult
    sent_at: float
    answered_at: float
    dropped: int
    stream_id: str
    model: str


AnswerCallback: TypeAlias = Callable[[AnsweredFrame], None]
StateHintCallback: TypeAlias = Callable[[LeaseState, str], None]
ReopenCallback: TypeAlias = Callable[[str], Awaitable[StreamInfo]]
ErrorCallback: TypeAlias = Callable[[BaseException], None]


class StreamTransport(Protocol):
    """Data-plane transport for an open Span-03 stream."""

    async def attach(self, info: StreamInfo) -> None: ...

    async def submit(self, frame: Frame, *, client_dropped: int = 0) -> None: ...

    async def ask(self, question: WatchLike) -> AskResult: ...

    async def drain(self) -> None: ...

    async def detach(self) -> None: ...

    def take_pending_drops(self) -> int: ...


class HttpTransport:
    """Sequential HTTP transport (``POST .../frames`` and ``POST .../ask``)."""

    def __init__(
        self,
        client: AsyncSpan03,
        *,
        on_answer: AnswerCallback,
        on_wait: WaitHook,
        on_reopen_needed: ReopenCallback,
    ) -> None:
        self._client = client
        self._on_answer = on_answer
        self._on_wait = on_wait
        self._on_reopen_needed = on_reopen_needed
        self._info: StreamInfo | None = None
        self._lock = asyncio.Lock()

    async def attach(self, info: StreamInfo) -> None:
        self._info = info

    async def submit(self, frame: Frame, *, client_dropped: int = 0) -> None:
        async with self._lock:
            if self._info is None:
                raise RuntimeError("transport is not attached to a stream")
            sent_at = time.time()
            try:
                result = await self._send_one(frame)
            except StreamNotFoundError:
                self._info = await self._on_reopen_needed("stream_lost")
                sent_at = time.time()
                result = await self._send_one(frame)
            answered_at = time.time()
            self._on_answer(
                AnsweredFrame(
                    frame=frame,
                    result=result,
                    sent_at=sent_at,
                    answered_at=answered_at,
                    dropped=client_dropped,
                    stream_id=self._info.stream_id,
                    model=self._info.model or "",
                )
            )

    async def _send_one(self, frame: Frame) -> FrameResult:
        assert self._info is not None
        return await self._client.send_frame(
            self._info.stream_id,
            frame.t,
            frame.data,
            content_type=frame.content_type,
            on_wait=self._on_wait,
        )

    async def ask(self, question: WatchLike) -> AskResult:
        async with self._lock:
            if self._info is None:
                raise RuntimeError("the session has no open stream yet")
            return await self._client.ask(self._info.stream_id, question, on_wait=self._on_wait)

    async def drain(self) -> None:
        return None

    async def detach(self) -> None:
        self._info = None

    def take_pending_drops(self) -> int:
        return 0


@dataclass(slots=True)
class _InFlight:
    client_seq: int
    frame: Frame
    sent_at: float
    client_dropped: int
    retries: int = 0
    context_only: bool = False


CloseAction: TypeAlias = Literal["normal", "idle", "reopen", "wait", "reconnect", "fatal"]

CLOSE_POLICY: dict[int, CloseAction] = {
    1000: "normal",
    1001: "reconnect",
    1006: "reconnect",
    1008: "fatal",
    1009: "fatal",
    1011: "reconnect",
    4001: "fatal",
    4004: "reopen",
    4008: "idle",
    4009: "reconnect",
    4010: "reconnect",
    4011: "reopen",
    4012: "reconnect",
    4029: "wait",
    4503: "wait",
}


def _close_action(code: int) -> CloseAction:
    return CLOSE_POLICY.get(code, "fatal")


def _validate_frame(frame: Frame) -> None:
    if not math.isfinite(frame.t) or frame.t < 0:
        raise ValueError(f"frame timestamp t={frame.t!r} must be finite and >= 0")
    if not frame.data:
        raise ValueError("frame image payload must not be empty")
    if len(frame.data) > MAX_FRAME_BYTES:
        raise ValueError(f"frame image payload exceeds {MAX_FRAME_BYTES} bytes")
    codec_for_content_type(frame.content_type)


class WebSocketTransport:
    """Full-duplex ``respan-v1`` WebSocket transport for an open stream.

    Uses 20-byte big-endian binary frame headers, bounds outstanding frames
    (``max_in_flight``) so ``FrameBus("latest")`` drops stale frames locally in
    live mode without uploading wasted bytes, handles ``error.is_fatal`` and
    exact ``unavailable`` retries, and recovers disconnects via ``ping`` /
    ``resumed``.
    """

    def __init__(
        self,
        client: AsyncSpan03,
        *,
        queue_policy: QueuePolicy,
        queue_max: int,
        on_answer: AnswerCallback,
        on_state_hint: StateHintCallback,
        on_reopen_needed: ReopenCallback,
        on_error: ErrorCallback | None = None,
        use_token: bool = False,
    ) -> None:
        self._client = client
        self._queue_policy: QueuePolicy = queue_policy
        self._max_in_flight = max(1, queue_max)
        self._on_answer = on_answer
        self._on_state_hint = on_state_hint
        self._on_reopen_needed = on_reopen_needed
        self._on_error = on_error
        self._use_token = use_token

        self._info: StreamInfo | None = None
        self._ws: WebSocketConnection | None = None
        self._reader: asyncio.Task[None] | None = None
        self._send_lock = asyncio.Lock()
        self._cond = asyncio.Condition()
        self._connected = asyncio.Event()

        self._next_seq = 0  # respan-v1 client_seq is 0-based
        self._inflight: dict[int, _InFlight] = {}
        self._reserved = 0
        self._history: list[_InFlight] = []  # recent frames for state_lost replay (exhaustive)
        self._last_delivered_t: float | None = None
        self._pending_drops = 0
        self._asks: dict[str, asyncio.Future[AskResult]] = {}
        self._pongs: dict[int, asyncio.Future[int]] = {}
        self._ask_id = 0
        self._closing = False
        self._server_closed = False
        self._idle = False
        self._generation = 0
        self._detach_event = asyncio.Event()
        self._consecutive_failures = 0
        self._wait_retry = RetryState(client.retry, idempotent=True, retry_busy=True)
        self._probe_timeout = 15.0
        self._fatal: BaseException | None = None

    async def _sleep_interruptible(self, seconds: float) -> bool:
        """Sleep for ``seconds`` unless detached; return False if detached."""
        if seconds <= 0:
            return not self._closing
        sleep_task: asyncio.Task[Any] = asyncio.ensure_future(
            self._client._sleep(seconds)  # pyright: ignore[reportPrivateUsage]
        )
        detach_task: asyncio.Task[Any] = asyncio.ensure_future(self._detach_event.wait())
        try:
            done, pending = await asyncio.wait(
                {sleep_task, detach_task}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            if sleep_task in done and not self._closing:
                sleep_task.result()
        finally:
            if not sleep_task.done():
                sleep_task.cancel()
            if not detach_task.done():
                detach_task.cancel()
        return not self._closing

    async def _connect_or_detach(
        self, info: StreamInfo, gen: int, *, is_reconnect: bool = False
    ) -> WebSocketConnection:
        if self._closing or self._generation != gen:
            raise RuntimeError("transport detached during attach")
        connect_task: asyncio.Task[WebSocketConnection] = asyncio.ensure_future(
            self._connect(info, is_reconnect=is_reconnect)
        )
        detach_task: asyncio.Task[Any] = asyncio.ensure_future(self._detach_event.wait())
        try:
            done, pending = await asyncio.wait(
                {connect_task, detach_task}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            if detach_task in done or self._closing or self._generation != gen:
                if connect_task in done and not connect_task.cancelled():
                    with contextlib.suppress(Exception):
                        ws = connect_task.result()
                        await ws.close(1000, "client_request")
                raise RuntimeError("transport detached during attach")
            return connect_task.result()
        finally:
            if not connect_task.done():
                connect_task.cancel()
            if not detach_task.done():
                detach_task.cancel()

    def _emit_wait_hint(self, code: int) -> None:
        if code == 4503:
            self._on_state_hint(LeaseState.WARMING, "engine_starting")
        else:
            self._on_state_hint(LeaseState.WAITING_FOR_SLOT, "stream_limit")

    async def attach(self, info: StreamInfo) -> None:
        gen = self._generation
        self._info = info
        self._closing = False
        self._server_closed = False
        self._idle = False
        self._detach_event.clear()
        self._fatal = None
        self._next_seq = 0
        self._inflight.clear()
        self._reserved = 0
        self._history.clear()
        self._last_delivered_t = None
        self._pending_drops = 0
        self._consecutive_failures = 0
        self._wait_retry = RetryState(self._client.retry, idempotent=True, retry_busy=True)

        connect_retry = RetryState(self._client.retry, idempotent=True, retry_busy=True)
        while True:
            try:
                ws = await self._connect_or_detach(info, gen)
            except WebSocketClosed as exc:
                err = error_from_ws_close(exc.code, exc.reason)
                if (
                    _close_action(exc.code) == "wait"
                    and not self._closing
                    and self._generation == gen
                ):
                    wait = connect_retry.on_error(err)
                    self._emit_wait_hint(exc.code)
                    if not await self._sleep_interruptible(wait.seconds):
                        raise RuntimeError("transport detached during attach") from exc
                    if self._generation != gen:
                        raise RuntimeError("transport detached during attach") from exc
                    continue
                raise err from exc
            break

        self._ws = ws
        self._connected.set()
        self._reader = asyncio.create_task(self._read_loop(), name=f"openwatch-ws:{info.stream_id}")

    async def _resume_from_idle(self) -> None:
        async with self._send_lock:
            if not self._idle or self._closing or self._server_closed:
                return
            gen = self._generation
            new_info = await self._on_reopen_needed("idle_timeout")
            if self._closing or self._generation != gen:
                return
            ws = await self._connect_or_detach(new_info, gen)
            if self._closing or self._generation != gen:
                with contextlib.suppress(Exception):
                    await ws.close(1000, "client_request")
                return
            self._info = new_info
            self._ws = ws
            self._next_seq = 0
            self._inflight.clear()
            self._history.clear()
            self._idle = False
            self._consecutive_failures = 0
            self._connected.set()
            self._on_state_hint(LeaseState.LIVE, "idle_resumed")
            self._reader = asyncio.create_task(
                self._read_loop(), name=f"openwatch-ws:{new_info.stream_id}"
            )
            async with self._cond:
                self._cond.notify_all()

    async def _connect(
        self, info: StreamInfo, *, is_reconnect: bool = False
    ) -> WebSocketConnection:
        token: str | None = info.ws_token
        ws_url: str | None = info.ws_url
        # Per Span-03 API contract (Pages 3 & 5), ws_token is single-use: on every
        # reconnect to a held stream, renew via POST /v1/streams/{id}/ws-token.
        needs_mint = (is_reconnect and (self._use_token or info.ws_token is not None)) or (
            not is_reconnect and self._use_token and token is None
        )
        if needs_mint:
            tok = await self._client.create_stream_token(info.stream_id)
            token = tok.token
            ws_url = tok.ws_url or ws_url
            info.ws_token = token
            if tok.ws_url:
                info.ws_url = tok.ws_url
        return await self._client.connect_stream_ws(
            info.stream_id,
            model=info.model,
            token=token,
            ws_url=ws_url,
        )

    async def ping(self) -> int:
        """Send an application-level ``ping`` and wait for the matching ``pong``."""
        if self._fatal is not None:
            raise self._fatal
        await self._connected.wait()
        if self._fatal is not None:
            raise self._fatal
        ts_ms = int(time.time() * 1000)
        while ts_ms in self._pongs:
            ts_ms += 1
        fut: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        self._pongs[ts_ms] = fut
        async with self._send_lock:
            ws = self._ws
            if ws is None or self._closing:
                self._pongs.pop(ts_ms, None)
                raise RuntimeError("the session has no open stream yet")
            await ws.send_text(json.dumps({"type": "ping", "ts_ms": ts_ms}, separators=(",", ":")))
        return await fut

    async def submit(self, frame: Frame, *, client_dropped: int = 0) -> None:
        _validate_frame(frame)
        while True:
            if self._fatal is not None:
                raise self._fatal
            await self._connected.wait()
            if self._fatal is not None:
                raise self._fatal
            if self._closing or self._server_closed:
                raise RuntimeError("live connection is closed")
            if self._idle:
                await self._resume_from_idle()
                continue

            # Bound in-flight frames in both modes:
            # - block: preserves strict in-order retry semantics with bounded memory.
            # - drop_oldest: drops stale frames locally without hitting 4009 slow-consumer closes.
            reserved = False
            async with self._cond:
                await self._cond.wait_for(
                    lambda: (
                        len(self._inflight) + self._reserved < self._max_in_flight
                        or self._closing
                        or self._server_closed
                        or self._fatal is not None
                    )
                )
                if self._fatal is not None:
                    raise self._fatal
                if self._closing or self._server_closed:
                    raise RuntimeError("live connection is closed")
                self._reserved += 1
                reserved = True

            retry_after_reconnect = False
            try:
                async with self._send_lock:
                    if self._fatal is not None:
                        raise self._fatal
                    if self._closing or self._server_closed:
                        raise RuntimeError("live connection is closed")
                    if self._idle:
                        retry_after_reconnect = True
                    elif self._ws is None:
                        # Transport dropped before acquiring _send_lock; wait for reconnect.
                        retry_after_reconnect = True
                    else:
                        seq = self._next_seq
                        payload = encode_frame_message(seq, frame.t, frame.data, frame.content_type)
                        self._next_seq += 1
                        sent_at = time.time()
                        entry = _InFlight(
                            client_seq=seq,
                            frame=frame,
                            sent_at=sent_at,
                            client_dropped=client_dropped,
                        )
                        self._inflight[seq] = entry
                        self._reserved -= 1
                        reserved = False
                        if self._queue_policy == "block":
                            self._history.append(entry)
                            if len(self._history) > 64:
                                self._history.pop(0)
                        try:
                            await self._ws.send_bytes(payload)
                        except (WebSocketClosed, OSError):
                            # Reader loop detects the close and reconnects/resends or drops.
                            return
                        return
            finally:
                if reserved:
                    async with self._cond:
                        self._reserved -= 1
                        self._cond.notify_all()
            if not retry_after_reconnect:
                return

    async def ask(self, question: WatchLike) -> AskResult:
        if self._fatal is not None:
            raise self._fatal
        await self._connected.wait()
        if self._fatal is not None:
            raise self._fatal
        if self._closing:
            raise RuntimeError("the session has no open stream yet")
        self._ask_id += 1
        req_id = f"q{self._ask_id}"
        loop = asyncio.get_running_loop()
        future: asyncio.Future[AskResult] = loop.create_future()
        self._asks[req_id] = future
        msg = json.dumps(
            {"type": "ask", "id": req_id, "question": coerce_watch(question).as_question()},
            separators=(",", ":"),
        )
        async with self._send_lock:
            ws = self._ws
            if ws is None or self._closing:
                self._asks.pop(req_id, None)
                raise RuntimeError("the session has no open stream yet")
            await ws.send_text(msg)
        return await future

    async def drain(self) -> None:
        async with self._cond:
            await self._cond.wait_for(
                lambda: not self._inflight or self._closing or self._fatal is not None
            )
        if self._fatal is not None:
            raise self._fatal

    async def detach(self) -> None:
        self._closing = True
        self._generation += 1
        self._detach_event.set()
        self._connected.set()
        async with self._cond:
            self._cond.notify_all()
        ws = self._ws
        self._ws = None
        if ws is not None:
            with contextlib.suppress(Exception):
                await ws.send_text(json.dumps({"type": "close"}, separators=(",", ":")))
            with contextlib.suppress(Exception):
                await ws.close(1000, "client_request")
        if self._reader is not None:
            self._reader.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reader
            self._reader = None
        for fut in self._asks.values():
            if not fut.done():
                fut.set_exception(RuntimeError("stream closed"))
        self._asks.clear()
        for pong_fut in self._pongs.values():
            if not pong_fut.done():
                pong_fut.set_exception(RuntimeError("stream closed"))
        self._pongs.clear()
        self._info = None

    def take_pending_drops(self) -> int:
        drops = self._pending_drops
        self._pending_drops = 0
        return drops

    # Reader & reconnect loop --------------------------------------------------

    async def _read_loop(self) -> None:
        try:
            while not self._closing:
                ws = self._ws
                if ws is None:
                    break
                try:
                    raw = await ws.recv()
                except WebSocketClosed as closed:
                    if self._closing:
                        return
                    await self._handle_close(closed)
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if self._closing:
                        return
                    await self._handle_close(WebSocketClosed(1006, str(exc)))
                    continue
                text = raw if isinstance(raw, str) else raw.decode("utf-8")
                await self._handle_message(json.loads(text))
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            await self._fail(exc)

    async def _handle_message(self, msg: dict[str, Any]) -> None:
        kind = msg.get("type")
        if kind in ("frame_result", "answers"):
            raw_seq = msg.get("client_seq")
            if raw_seq is None:
                raw_seq = msg.get("seq")
            seq = int(raw_seq) if raw_seq is not None else -1
            entry = self._inflight.pop(seq, None)
            result = FrameResult.model_validate(msg)
            self._consecutive_failures = 0
            self._wait_retry = RetryState(self._client.retry, idempotent=True, retry_busy=True)
            answered_at = time.time()
            if entry is not None and entry.context_only:
                async with self._cond:
                    self._cond.notify_all()
                return
            server_drops = self._pending_drops
            self._pending_drops = 0
            if entry is not None and self._info is not None:
                if self._last_delivered_t is None or entry.frame.t > self._last_delivered_t:
                    self._last_delivered_t = entry.frame.t
                self._on_answer(
                    AnsweredFrame(
                        frame=entry.frame,
                        result=result,
                        sent_at=entry.sent_at,
                        answered_at=answered_at,
                        dropped=entry.client_dropped + server_drops,
                        stream_id=self._info.stream_id,
                        model=self._info.model or "",
                    )
                )
            async with self._cond:
                self._cond.notify_all()
            return

        if kind == "pong":
            ts_ms = int(msg.get("ts_ms", 0))
            fut = self._pongs.pop(ts_ms, None)
            if fut is not None and not fut.done():
                fut.set_result(ts_ms)
            return

        if kind == "ready":
            model = msg.get("model")
            if isinstance(model, str) and self._info is not None and not self._info.model:
                self._info.model = model
            return

        if kind == "resumed":
            # Reconnect handler inspects resumed directly; ignore any asynchronous duplicate.
            return

        if kind == "backpressure":
            limit = msg.get("max_in_flight")
            if isinstance(limit, int) and limit >= 1:
                self._max_in_flight = min(self._max_in_flight, limit)
            return

        if kind == "stream_closed":
            self._server_closed = True
            return

        if kind == "dropped":
            raw_seqs: list[Any] = list(msg.get("seqs") or [])
            for s in raw_seqs:
                entry = self._inflight.pop(int(s), None)
                self._pending_drops += 1 + (entry.client_dropped if entry else 0)
            if self._queue_policy == "block" and raw_seqs:
                await self._fail(
                    TransportError(f"server dropped frame(s) seqs={raw_seqs} in block mode")
                )
                return
            async with self._cond:
                self._cond.notify_all()
            return

        if kind == "ask_result":
            req_id = str(msg.get("id", ""))
            ask_fut = self._asks.pop(req_id, None)
            if ask_fut is not None and not ask_fut.done():
                ask_fut.set_result(AskResult.model_validate(msg))
            return

        if kind == "state":
            state = msg.get("state")
            if state == "engine_starting":
                self._on_state_hint(LeaseState.WARMING, "engine_starting")
            elif state in ("too_many_streams", "stream_limit", "model_busy"):
                self._on_state_hint(LeaseState.WAITING_FOR_SLOT, str(state))
            return

        if kind == "error":
            await self._handle_error_message(msg)

    async def _handle_error_message(self, msg: dict[str, Any]) -> None:
        code = str(msg.get("code") or "")
        is_fatal = bool(msg.get("is_fatal", False))
        err = error_from_response(400, {"error": msg})

        req_id = msg.get("id")
        if req_id is not None:
            fut = self._asks.pop(str(req_id), None)
            if fut is not None and not fut.done():
                fut.set_exception(err)
            return

        raw_seq = msg.get("client_seq")
        if raw_seq is None:
            raw_seq = msg.get("seq")
        seq = int(raw_seq) if raw_seq is not None else None

        # respan-v1: `unavailable` with is_fatal=false -> pause new sends and retry exact frame.
        if code == "unavailable" and not is_fatal and seq is not None and seq in self._inflight:
            entry = self._inflight[seq]
            entry.retries += 1
            if entry.retries <= self._client.retry.max_retries:
                self._connected.clear()
                self._on_state_hint(LeaseState.WARMING, "unavailable")
                delay = self._client.retry.backoff(entry.retries)
                if not await self._sleep_interruptible(delay):
                    self._connected.set()
                    return
                if not self._closing:
                    async with self._send_lock:
                        if self._ws is not None and seq in self._inflight:
                            payload = encode_frame_message(
                                entry.client_seq,
                                entry.frame.t,
                                entry.frame.data,
                                entry.frame.content_type,
                            )
                            with contextlib.suppress(WebSocketClosed, OSError):
                                # Reader loop will detect the closed socket and recover.
                                await self._ws.send_bytes(payload)
                    self._on_state_hint(LeaseState.LIVE, "retried")
                self._connected.set()
                return
            await self._fail(err)
            return

        if is_fatal:
            if code in ("state_lost", "stream_closed"):
                close_code = 4010 if code == "state_lost" else 4004
                await self._handle_close(WebSocketClosed(close_code, code))
                return
            await self._fail(err)
            return

        if seq is not None:
            entry = self._inflight.pop(seq, None)
            if self._queue_policy == "block":
                await self._fail(err)
                return
            self._pending_drops += 1 + (entry.client_dropped if entry else 0)
            log.warning("frame client_seq=%s rejected by server: %s", seq, err)
            async with self._cond:
                self._cond.notify_all()
            return

        await self._fail(err)

    async def _probe_resume(self, ws: WebSocketConnection) -> dict[str, Any] | None:
        """Read the server's ``resumed`` event on reconnect before sending more frames (Page 5).

        Wait for the server's immediate ``resumed`` event; if a legacy/direct gateway does
        not emit an unsolicited event, fall back to a ``ping``/``pong`` probe.
        """
        ts_ms = int(time.time() * 1000)

        async def _read_first() -> dict[str, Any] | None:
            while True:
                raw = await ws.recv()
                msg: dict[str, Any] = json.loads(
                    raw if isinstance(raw, str) else raw.decode("utf-8")
                )
                kind = msg.get("type")
                if kind == "resumed":
                    return msg
                if kind == "ready":
                    return msg if msg.get("resumed") else None
                if kind == "pong" and int(msg.get("ts_ms", -1)) == ts_ms:
                    return None

        try:
            # First check if the server immediately pushes `resumed` on reattach.
            return await asyncio.wait_for(_read_first(), timeout=min(self._probe_timeout, 0.25))
        except TimeoutError:
            pass

        async def _probe_ping() -> dict[str, Any] | None:
            await ws.send_text(json.dumps({"type": "ping", "ts_ms": ts_ms}, separators=(",", ":")))
            while True:
                raw = await ws.recv()
                msg: dict[str, Any] = json.loads(
                    raw if isinstance(raw, str) else raw.decode("utf-8")
                )
                kind = msg.get("type")
                if kind == "resumed":
                    return msg
                if kind == "ready":
                    return msg if msg.get("resumed") else None
                if kind == "pong" and int(msg.get("ts_ms", -1)) == ts_ms:
                    return None

        try:
            return await asyncio.wait_for(_probe_ping(), timeout=self._probe_timeout)
        except TimeoutError as exc:
            raise WebSocketClosed(1006, "resume probe timed out") from exc

    async def _handle_close(self, closed: WebSocketClosed) -> None:
        gen = self._generation
        self._connected.clear()
        old_ws = self._ws
        self._ws = None
        if old_ws is not None:
            with contextlib.suppress(Exception):
                await old_ws.close(1000, "")
        disconnect_err = TransportError(
            f"WebSocket closed ({closed.code}) while waiting for response"
        )
        for fut in self._asks.values():
            if not fut.done():
                fut.set_exception(disconnect_err)
        self._asks.clear()
        for pong_fut in self._pongs.values():
            if not pong_fut.done():
                pong_fut.set_exception(disconnect_err)
        self._pongs.clear()

        if self._closing or self._generation != gen:
            return

        action = "normal" if self._server_closed else _close_action(closed.code)

        # Clean server-initiated close: do not reconnect or open a new billed stream.
        if action == "normal":
            if self._queue_policy == "block" and self._inflight:
                raise TransportError(
                    f"server closed stream cleanly ({closed.code}) with "
                    f"{len(self._inflight)} frame(s) still in flight"
                )
            self._closing = True
            self._server_closed = True
            self._on_state_hint(LeaseState.CLOSED, "server_closed")
            self._connected.set()
            async with self._cond:
                self._cond.notify_all()
            return

        # Idle timeout (4008) with no frames in flight: stay dormant without opening a new
        # billed stream, and lazily reopen on the next submit()/ask().
        if action == "idle" and not self._inflight:
            self._idle = True
            self._info = None
            self._consecutive_failures = 0
            self._on_state_hint(LeaseState.REOPENING, "idle_timeout")
            self._connected.set()
            async with self._cond:
                self._cond.notify_all()
            return

        if action in ("reopen", "idle"):
            self._consecutive_failures += 1
            if self._consecutive_failures > self._client.retry.max_retries:
                raise error_from_ws_close(closed.code, closed.reason)
            reason = (
                "idle_timeout"
                if closed.code == 4008
                else "max_duration"
                if closed.code == 4011
                else "stream_lost"
            )
            new_info = await self._on_reopen_needed(reason)
            if self._closing or self._generation != gen:
                return
            self._info = new_info
            try:
                ws = await self._connect_or_detach(new_info, gen)
            except WebSocketClosed as exc:
                await self._handle_close(exc)
                return
            async with self._send_lock:
                if self._closing or self._generation != gen:
                    with contextlib.suppress(Exception):
                        await ws.close(1000, "client_request")
                    return
                self._ws = ws
                pending = sorted(self._inflight.values(), key=lambda e: e.client_seq)
                self._inflight.clear()
                self._history.clear()
                self._next_seq = 0
                if self._queue_policy == "block":
                    for entry in pending:
                        seq = self._next_seq
                        self._next_seq += 1
                        entry.client_seq = seq
                        self._inflight[seq] = entry
                    for entry in pending:
                        try:
                            await ws.send_bytes(
                                encode_frame_message(
                                    entry.client_seq,
                                    entry.frame.t,
                                    entry.frame.data,
                                    entry.frame.content_type,
                                )
                            )
                        except (WebSocketClosed, OSError):
                            break
                else:
                    for entry in pending:
                        self._pending_drops += 1 + entry.client_dropped
            self._connected.set()
            async with self._cond:
                self._cond.notify_all()
            return

        err = error_from_ws_close(closed.code, closed.reason)
        if action == "wait":
            wait = self._wait_retry.on_error(err)
            self._emit_wait_hint(closed.code)
            delay = wait.seconds
        elif action == "reconnect":
            self._consecutive_failures += 1
            if self._consecutive_failures > self._client.retry.max_retries:
                raise err
            self._on_state_hint(LeaseState.REOPENING, "ws_disconnected")
            delay = self._client.retry.backoff(self._consecutive_failures)
        else:
            # Fatal / unknown protocol close codes (4001, 1002, 1003, 1007, 1008, 1009, ...).
            raise err

        while not self._closing and self._generation == gen:
            if not await self._sleep_interruptible(delay):
                return
            if self._closing or self._generation != gen:
                return
            assert self._info is not None
            ws_attempt: WebSocketConnection | None = None
            try:
                ws_attempt = await self._connect_or_detach(self._info, gen, is_reconnect=True)
                resumed = await self._probe_resume(ws_attempt)
            except WebSocketClosed as exc:
                if ws_attempt is not None:
                    with contextlib.suppress(Exception):
                        await ws_attempt.close(1000, "")
                if self._closing or self._generation != gen:
                    return
                retry_action = _close_action(exc.code)
                if retry_action in ("normal", "reopen", "idle"):
                    await self._handle_close(exc)
                    return
                close_err = error_from_ws_close(exc.code, exc.reason)
                if retry_action == "wait":
                    wait = self._wait_retry.on_error(close_err)
                    self._emit_wait_hint(exc.code)
                    delay = wait.seconds
                    continue
                if retry_action == "reconnect":
                    self._consecutive_failures += 1
                    if self._consecutive_failures > self._client.retry.max_retries:
                        raise close_err from exc
                    delay = self._client.retry.backoff(self._consecutive_failures)
                    continue
                raise close_err from exc
            except Exception as exc:
                if ws_attempt is not None:
                    with contextlib.suppress(Exception):
                        await ws_attempt.close(1000, "")
                if self._closing or self._generation != gen:
                    return
                self._consecutive_failures += 1
                if self._consecutive_failures > self._client.retry.max_retries:
                    raise exc
                delay = self._client.retry.backoff(self._consecutive_failures)
                continue

            await self._replay_after_reconnect(ws_attempt, resumed, gen)
            if self._closing or self._generation != gen:
                return
            self._on_state_hint(LeaseState.LIVE, "reconnected")
            self._connected.set()
            async with self._cond:
                self._cond.notify_all()
            return

    async def _replay_after_reconnect(
        self, ws: WebSocketConnection, resumed: dict[str, Any] | None, gen: int
    ) -> None:
        last_t = resumed.get("last_t") if resumed is not None else None
        raw_resume_seq = resumed.get("resume_from_seq") if resumed is not None else None
        # Contract Page 5: `resume_from_seq` is 1-based; the next 0-based server index is
        # `resume_from_seq - 1` (e.g. after frame 0, resume_from_seq=2 -> next index=1).
        next_server_index = max(0, int(raw_resume_seq) - 1) if raw_resume_seq is not None else None
        state_lost = bool(resumed.get("state_lost", False)) if resumed is not None else False
        lost_undelivered: list[_InFlight] = []
        async with self._send_lock:
            if self._closing or self._generation != gen:
                with contextlib.suppress(Exception):
                    await ws.close(1000, "client_request")
                return
            self._ws = ws
            if last_t is not None or (next_server_index is not None and not state_lost):
                cutoff = float(last_t) if last_t is not None else None
                for s, entry in list(self._inflight.items()):
                    already_processed = (cutoff is not None and entry.frame.t <= cutoff) or (
                        cutoff is None
                        and next_server_index is not None
                        and entry.client_seq < next_server_index
                    )
                    if already_processed:
                        self._inflight.pop(s, None)
                        if not entry.context_only:
                            lost_undelivered.append(entry)
            if lost_undelivered:
                if self._queue_policy == "block":
                    times = ", ".join(f"{e.frame.t:g}" for e in lost_undelivered)
                    raise TransportError(
                        f"connection dropped before results for processed frame(s) t=[{times}] "
                        "were delivered"
                    )
                for entry in lost_undelivered:
                    self._pending_drops += 1 + entry.client_dropped
            if state_lost and self._queue_policy == "block":
                cutoff = float(last_t) if last_t is not None else None
                for entry in self._history:
                    needs_replay = (
                        cutoff is None
                        and (next_server_index is None or entry.client_seq >= next_server_index)
                    ) or (cutoff is not None and entry.frame.t > cutoff)
                    if needs_replay and entry.client_seq not in self._inflight:
                        already_delivered = (
                            self._last_delivered_t is not None
                            and entry.frame.t <= self._last_delivered_t
                        )
                        self._inflight[entry.client_seq] = _InFlight(
                            client_seq=entry.client_seq,
                            frame=entry.frame,
                            sent_at=entry.sent_at,
                            client_dropped=0 if already_delivered else entry.client_dropped,
                            context_only=already_delivered,
                        )

            remaining = sorted(self._inflight.items())
            if self._queue_policy == "block":
                for seq, entry in remaining:
                    try:
                        await ws.send_bytes(
                            encode_frame_message(
                                seq,
                                entry.frame.t,
                                entry.frame.data,
                                entry.frame.content_type,
                            )
                        )
                    except (WebSocketClosed, OSError):
                        break
            else:
                for seq, entry in remaining:
                    self._inflight.pop(seq, None)
                    self._pending_drops += 1 + entry.client_dropped

    async def _fail(self, exc: BaseException) -> None:
        self._fatal = exc
        self._connected.set()
        if self._on_error is not None:
            self._on_error(exc)
        for fut in self._asks.values():
            if not fut.done():
                fut.set_exception(exc)
        self._asks.clear()
        for pong_fut in self._pongs.values():
            if not pong_fut.done():
                pong_fut.set_exception(exc)
        self._pongs.clear()
        async with self._cond:
            self._cond.notify_all()
