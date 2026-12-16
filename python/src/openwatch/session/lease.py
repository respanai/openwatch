"""The stream lease: one server-side stream, its state machine, transport and weight."""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable, Sequence

from ..client import (
    AskResult,
    AsyncSpan03,
    BadRequestError,
    FrameResult,
    StreamInfo,
    StreamNotFoundError,
    Wait,
    same_weight,
)
from ..events import LeaseState
from ..sources import Frame
from ..watches import Watch, WatchLike
from .transport import (
    AnswerCallback,
    AnsweredFrame,
    ErrorCallback,
    HttpTransport,
    QueuePolicy,
    StreamTransport,
    TransportMode,
    WebSocketTransport,
)

__all__ = ["Lease"]

log = logging.getLogger("openwatch")

StateHook = Callable[[LeaseState, LeaseState, str], None]  # (state, previous, reason)

_WAIT_STATES = {
    "engine_starting": LeaseState.WARMING,
    "no_free_slot": LeaseState.WAITING_FOR_SLOT,
    "model_busy": LeaseState.WAITING_FOR_SLOT,
}


class Lease:
    """Owns one server stream: opens it, drives its transport, asks, reopens and closes.

    Supports both :class:`WebSocketTransport` (default for ``live`` and
    ``replay_realtime`` sessions) and :class:`HttpTransport` (default for
    ``exhaustive`` frame-by-frame sessions). If the server drops the stream
    (idle-close after 120 s, restart), it transparently reopens on the same
    weight.
    """

    def __init__(
        self,
        client: AsyncSpan03,
        watches: Sequence[Watch],
        *,
        model: str,
        fps: float,
        on_state: StateHook,
        transport: TransportMode = "http",
        queue_policy: QueuePolicy = "block",
        queue_max: int = 4,
        on_answer: AnswerCallback | None = None,
        on_error: ErrorCallback | None = None,
        use_ws_token: bool = False,
        ws_direct: bool = False,
        stream_id: str | None = None,
    ) -> None:
        self.client = client
        self.watches = list(watches)
        self.requested_model = model
        self.fps = fps
        self.transport_mode: TransportMode = transport
        self.ws_direct = ws_direct
        self._preferred_stream_id = stream_id
        self.info: StreamInfo | None = None
        self.state = LeaseState.IDLE
        self.reopens = 0
        self._size: tuple[int, int] | None = None
        self._on_state = on_state
        self._on_answer = on_answer
        self._on_error = on_error
        self._lock = asyncio.Lock()
        self._reopen_lock = asyncio.Lock()
        self._closing = False
        self._last_result: FrameResult | None = None
        self._transport: StreamTransport = self._build_transport(
            transport, queue_policy=queue_policy, queue_max=queue_max, use_ws_token=use_ws_token
        )

    def _build_transport(
        self,
        mode: TransportMode,
        *,
        queue_policy: QueuePolicy,
        queue_max: int,
        use_ws_token: bool,
    ) -> StreamTransport:
        def dispatch_answer(answered: AnsweredFrame) -> None:
            self._last_result = answered.result
            self._set(LeaseState.LIVE, "frame")
            if self._on_answer is not None:
                self._on_answer(answered)

        if mode == "ws":
            return WebSocketTransport(
                self.client,
                queue_policy=queue_policy,
                queue_max=queue_max,
                on_answer=dispatch_answer,
                on_state_hint=self._set,
                on_reopen_needed=self._reopen_stream_for_transport,
                on_error=self._on_error,
                use_token=use_ws_token,
            )
        return HttpTransport(
            self.client,
            on_answer=dispatch_answer,
            on_wait=self._on_wait,
            on_reopen_needed=self._reopen_stream_for_transport,
        )

    # State ------------------------------------------------------------------

    @property
    def stream_id(self) -> str | None:
        return self.info.stream_id if self.info else None

    @property
    def model(self) -> str:
        """Weight the stream runs on, as the server names it (e.g. ``span-03-v14``)."""
        return (self.info.model if self.info else None) or self.requested_model

    def _set(self, state: LeaseState, reason: str) -> None:
        previous = self.state
        if state != previous:
            self.state = state
            self._on_state(state, previous, reason)

    def _on_wait(self, wait: Wait) -> None:
        state = _WAIT_STATES.get(wait.reason)
        if state is not None:
            self._set(state, wait.reason)

    # Stream lifecycle ---------------------------------------------------------

    async def _release_info(self, info: StreamInfo, *, suppress_all: bool = False) -> None:
        try:
            if self.ws_direct and self.transport_mode == "ws":
                await self.client.release_stream(info.stream_id)
            else:
                await self.client.close_stream(info.stream_id)
        except StreamNotFoundError:
            return
        except Exception:
            if not suppress_all:
                raise

    async def open(self, width: int, height: int) -> StreamInfo:
        async with self._lock:
            if self._closing:
                raise RuntimeError("lease is closed")
            self._size = (width, height)
            info = await self._create(self.requested_model)
            if self._closing:
                await self._release_info(info, suppress_all=True)
                self._set(LeaseState.CLOSED, "closed")
                raise RuntimeError("lease is closed")
            self.info = info
            try:
                await self._transport.attach(info)
                if self._closing:
                    await self._transport.detach()
                    raise RuntimeError("lease is closed")
            except BaseException:
                self.info = None
                await self._release_info(info, suppress_all=True)
                self._set(LeaseState.CLOSED, "open_failed")
                raise
            self._set(LeaseState.LIVE, "opened")
            return info

    async def _create(self, model: str) -> StreamInfo:
        assert self._size is not None
        width, height = self._size
        if self.ws_direct and self.transport_mode == "ws":
            return self._open_direct_info(model, width, height)
        try:
            return await self.client.create_stream(
                self.watches,
                width=width,
                height=height,
                model=model,
                fps=self.fps,
                on_wait=self._on_wait,
            )
        except StreamNotFoundError as exc:
            if (
                self.transport_mode == "ws"
                and not self.watches
                and exc.code in ("not_found", "model_not_found", "")
            ):
                self.ws_direct = True
                return self._open_direct_info(model, width, height)
            if self.transport_mode == "ws" and self.watches:
                raise StreamNotFoundError(
                    "gateway does not support creating streams with dynamic watches "
                    f"(HTTP 404 {exc.code or 'not_found'}); pass ws_direct=True only for "
                    "preconfigured server models without dynamic watches",
                    status=exc.status,
                    code=exc.code,
                    body=exc.body,
                ) from exc
            raise

    def _open_direct_info(self, model: str, width: int, height: int) -> StreamInfo:
        stream_id = self._preferred_stream_id or f"ap_{uuid.uuid4().hex[:24]}"
        self._preferred_stream_id = None  # only reuse on initial open; reopens get fresh IDs
        return StreamInfo(
            stream_id=stream_id,
            model=model,
            width=width,
            height=height,
            fps=self.fps,
        )

    async def _reopen_stream_for_transport(self, reason: str) -> StreamInfo:
        """Create a replacement REST stream without detaching the calling transport."""
        if self._closing:
            raise RuntimeError("lease is closing")
        async with self._lock:
            if self._closing:
                raise RuntimeError("lease is closing")
            return await self._replace_rest_stream(reason, None)

    async def reopen(self, reason: str, *, model: str | None = None) -> StreamInfo:
        """Replace the stream and reattach its transport. Keeps weight unless ``model`` is given."""
        async with self._reopen_lock:
            if self._closing:
                raise RuntimeError("lease is closed")
            # Drain and detach OUTSIDE self._lock so an in-progress WS 4004 reopen cannot deadlock.
            await self._transport.drain()
            await self._transport.detach()
            async with self._lock:
                if self._closing:
                    raise RuntimeError("lease is closed")
                info = await self._replace_rest_stream(reason, model)
                try:
                    await self._transport.attach(info)
                except BaseException:
                    self.info = None
                    await self._release_info(info, suppress_all=True)
                    self._set(LeaseState.CLOSED, "reopen_failed")
                    raise
                self._set(LeaseState.LIVE, reason)
                return info

    async def _replace_rest_stream(self, reason: str, model: str | None) -> StreamInfo:
        old = self.info
        self._set(LeaseState.REOPENING, reason)
        if old is not None and reason not in ("stream_lost", "idle_timeout", "max_duration"):
            await self._release_info(old)
        target = model or self.model
        try:
            info = await self._create(target)
        except BadRequestError as exc:
            if model is not None or target == self.requested_model or "model" not in str(exc):
                raise
            log.warning(
                "weight %s is no longer served; reopening on %s", target, self.requested_model
            )
            info = await self._create(self.requested_model)
        self.info = info
        self.reopens += 1
        return info

    async def drain(self) -> None:
        """Wait for all in-flight frames on the transport to be answered or dropped."""
        await self._transport.drain()

    def take_pending_drops(self) -> int:
        """Return and clear any trailing server/transport drops not yet attached to a frame."""
        return self._transport.take_pending_drops()

    async def close(self) -> None:
        self._closing = True
        # Detach OUTSIDE self._lock so a reader blocked on reopen unblocks immediately.
        await self._transport.detach()
        async with self._lock:
            info = self.info
            self.info = None
            if info is not None and self.state != LeaseState.CLOSED:
                await self._release_info(info)
            self._set(LeaseState.CLOSED, "closed")

    # Requests -------------------------------------------------------------------

    async def submit(self, frame: Frame, *, client_dropped: int = 0) -> None:
        """Submit a frame to the active transport (answers arrive via ``on_answer``)."""
        if self.info is None:
            raise RuntimeError("lease is not open")
        await self._transport.submit(frame, client_dropped=client_dropped)

    async def send(self, frame: Frame) -> FrameResult:
        """Send one frame and wait for its result (convenience for direct Lease callers)."""
        await self.submit(frame)
        await self.drain()
        assert self._last_result is not None
        return self._last_result

    async def ask(self, question: WatchLike) -> AskResult:
        if self.info is None:
            raise RuntimeError("the session has no open stream yet")
        return await self._transport.ask(question)

    async def newer_weight(self) -> str | None:
        """The weight ``span-03`` now points at, if it differs from this stream's."""
        health = await self.client.health()
        models = await self.client.models()
        latest = health.model
        if latest and not same_weight(latest, models.weight_of(self.model)):
            return latest
        return None
