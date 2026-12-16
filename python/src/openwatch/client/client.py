"""HTTP & WebSocket clients for the Span-03 API (``/v1/streams`` contract).

:class:`AsyncSpan03` (aliased as :class:`OpenWatch`) and :class:`Span03`
(aliased as :class:`SyncOpenWatch`) expose one method per endpoint:

- Live streaming: ``POST /v1/streams`` -> WebSocket ``["respan-v1", "respan-auth." + ws_token]``
  -> ``POST /v1/streams/{id}/ws-token`` on reconnect -> ``DELETE /v1/streams/{id}``
- Recorded video jobs: ``POST /v1/streams`` (``source="video"``) ->
  ``PUT /v1/streams/{id}/video`` -> poll ``GET /v1/streams/{id}?frames_cursor=...`` ->
  ``GET /v1/streams/{id}/frames/{index}`` / ``DELETE /v1/streams/{id}``
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Self

import httpx

from .._version import __version__
from ..watches import WatchesInput, WatchLike, coerce_watch, coerce_watches
from ._retry import RetryPolicy, RetryState, Wait, WaitHook
from .errors import AuthenticationError, Span03Error, error_from_response
from .types import (
    AskResult,
    CloseResult,
    FrameResult,
    Health,
    ModelList,
    StreamInfo,
    StreamToken,
    VideoAnalysis,
    VideoStreamDone,
    VideoStreamHeader,
)
from .ws import (
    WebSocketConnection,
    WebSocketConnector,
    default_ws_connect,
    encode_respan_params,
    ws_subprotocols,
    ws_url_for,
)

if TYPE_CHECKING:
    from .live import LiveNamespace

__all__ = [
    "DEFAULT_BASE_URL",
    "DEFAULT_MODEL",
    "MAX_VIDEO_UPLOAD_BYTES",
    "AsyncSpan03",
    "OpenWatch",
    "Span03",
    "SyncOpenWatch",
    "sniff_image_type",
]

DEFAULT_BASE_URL = "https://gateway.respan.ai"
DEFAULT_MODEL = "span-03"
DEFAULT_TIMEOUT = 120.0
MAX_VIDEO_UPLOAD_BYTES = 100 * 1024 * 1024  # 100 MiB contract limit

ImageType = Literal["image/jpeg", "image/png", "image/webp"]

_VIDEO_MIME: dict[str, str] = {
    ".mp4": "video/mp4",
    ".m4v": "video/mp4",
    ".mov": "video/quicktime",
    ".webm": "video/webm",
    ".mkv": "video/x-matroska",
    ".avi": "video/x-msvideo",
}


def sniff_image_type(data: bytes) -> ImageType:
    """Content type of an encoded frame. ``respan-v1`` accepts JPEG, PNG and WebP."""
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    raise ValueError("frame must be JPEG, PNG or WebP bytes")


def _api_key(explicit: str | None) -> str:
    key = (
        explicit
        or os.environ.get("RESPAN_API_KEY")
        or os.environ.get("OPENWATCH_API_KEY")
        or os.environ.get("SPAN03_API_KEY")
    )
    if not key:
        raise AuthenticationError(
            "no API key: pass api_key= or set RESPAN_API_KEY "
            "(fallback: OPENWATCH_API_KEY / SPAN03_API_KEY)"
        )
    if key.startswith("op://"):
        raise AuthenticationError("API key is a 1Password reference; run under `op run`")
    return key.strip()


def resolve_base_url(explicit: str | None) -> str:
    """Select the API root when a client is created, preserving any proxy path."""
    url = (explicit or "").strip() or os.environ.get("OPENWATCH_BASE_URL", "").strip()
    return (url or DEFAULT_BASE_URL).rstrip("/")


def _format_t(t: float) -> str:
    """Frame time without float noise: ``0.30000000000000004`` -> ``0.3``."""
    return repr(round(float(t), 6))


def _parse_close_result(stream_id: str, data: Any) -> CloseResult:
    if not data:
        return CloseResult(stream_id=stream_id, frames=0, closed=True)
    return CloseResult.model_validate(data)


def _decode(response: httpx.Response) -> Any:
    if response.status_code < 400:
        return response.json() if response.content else {}
    try:
        body: Any = response.json()
    except ValueError:
        body = response.text
    raise error_from_response(response.status_code, body, response.headers)


def _read_video_bytes(
    video: str | Path | bytes,
    *,
    content_type: str | None,
    filename: str | None,
) -> tuple[bytes, str]:
    if isinstance(video, bytes):
        data = video
        fname = filename or "video.mp4"
    elif isinstance(video, str) and "://" in video and not video.startswith("file://"):
        raise ValueError(
            "Span-03 recorded video jobs accept raw file bytes via PUT /v1/streams/{id}/video; "
            "download the URL locally and pass a file Path or bytes"
        )
    else:
        path_str = video.removeprefix("file://") if isinstance(video, str) else str(video)
        path = Path(path_str)
        data = path.read_bytes()
        fname = filename or path.name or "video.mp4"
    if not data:
        raise ValueError("video file payload must not be empty")
    if len(data) > MAX_VIDEO_UPLOAD_BYTES:
        raise ValueError(f"video file exceeds {MAX_VIDEO_UPLOAD_BYTES} bytes (100 MiB limit)")
    mime = content_type or _VIDEO_MIME.get(Path(fname).suffix.lower(), "video/mp4")
    return data, mime


def _job_frame_results(info: StreamInfo) -> tuple[list[FrameResult], int | None]:
    """Extract ``FrameResult`` rows from a polled ``GET /v1/streams/{id}`` video job page."""
    out: list[FrameResult] = []
    last_index: int | None = None
    if not isinstance(info.frames, list):
        return out, last_index
    for row in info.frames:
        idx = row.get("index")
        if isinstance(idx, int):
            last_index = idx
        if row.get("status") == "ok" and isinstance(row.get("response"), dict):
            out.append(FrameResult.model_validate(row["response"]))
    return out, last_index


def _job_error(info: StreamInfo) -> Span03Error:
    err_obj = info.error if isinstance(info.error, dict) else {}
    message = str(err_obj.get("message") or info.close_reason or f"video job {info.status}")
    code = err_obj.get("code")
    return Span03Error(
        message,
        code=str(code) if isinstance(code, str) else info.status,
        body={"error": err_obj, "status": info.status, "close_reason": info.close_reason},
    )


@dataclass(frozen=True, slots=True)
class _Call:
    method: str
    path: str
    json: Any = None
    params: Mapping[str, str] | None = None
    content: bytes | None = None
    headers: Mapping[str, str] = field(default_factory=lambda: dict[str, str]())
    idempotent: bool = False
    retry_busy: bool = False


def _create_stream_call(
    watches: WatchesInput,
    *,
    model: str,
    fps: float,
    width: int,
    height: int,
    source: str | None = None,
    idempotency_key: str | None = None,
    respan_params: Mapping[str, Any] | None = None,
    extra: Mapping[str, Any],
) -> _Call:
    watch_list = coerce_watches(watches, allow_empty=True)
    body: dict[str, Any] = {
        "model": model,
        "fps": fps,
        "width": int(width),
        "height": int(height),
    }
    if source is not None:
        body["source"] = source
    if watch_list:
        body["watches"] = [w.to_api() for w in watch_list]
    if respan_params and "respan_params" not in extra:
        body["respan_params"] = dict(respan_params)
    body.update(extra)
    headers: dict[str, str] = {}
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key
    return _Call(
        "POST",
        "/v1/streams",
        json=body,
        headers=headers,
        idempotent=bool(idempotency_key),
        retry_busy=True,
    )


def _frame_call(stream_id: str, t: float, image: bytes, content_type: str | None) -> _Call:
    return _Call(
        "POST",
        f"/v1/streams/{stream_id}/frames",
        params={"t": _format_t(t)},
        content=image,
        headers={"Content-Type": content_type or sniff_image_type(image)},
    )


def _ask_call(stream_id: str, question: WatchLike) -> _Call:
    body = coerce_watch(question).as_question()
    return _Call("POST", f"/v1/streams/{stream_id}/ask", json=body, idempotent=True)


def _ask_video_call(video_id: str, t: float, question: WatchLike) -> _Call:
    body = {"t": round(float(t), 6), **coerce_watch(question).as_question()}
    return _Call("POST", f"/v1/streams/{video_id}/ask", json=body, idempotent=True)


class _Base:
    def __init__(
        self,
        api_key: str | None,
        base_url: str | None,
        retry: RetryPolicy | None,
        on_wait: WaitHook | None,
        respan_params: Mapping[str, Any] | None = None,
    ) -> None:
        self.base_url = resolve_base_url(base_url)
        self.retry = retry or RetryPolicy()
        self.on_wait = on_wait
        self._respan_params: dict[str, Any] | None = (
            dict(respan_params) if respan_params is not None else None
        )
        self._headers = {
            "Authorization": f"Bearer {_api_key(api_key)}",
            "User-Agent": f"openwatch/{__version__}",
        }
        if respan_params:
            self._headers["X-Data-Respan-Params"] = encode_respan_params(respan_params)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(base_url={self.base_url!r})"

    def _report(self, wait: Wait, hook: WaitHook | None) -> None:
        for callback in (self.on_wait, hook):
            if callback is not None:
                callback(wait)

    def _state(self, call: _Call) -> RetryState:
        return RetryState(self.retry, idempotent=call.idempotent, retry_busy=call.retry_busy)


class AsyncSpan03(_Base):
    """Async OpenWatch / Span-03 client.

    Reads ``RESPAN_API_KEY`` (fallback: ``OPENWATCH_API_KEY`` / ``SPAN03_API_KEY``)
    and ``OPENWATCH_BASE_URL`` when arguments are omitted.
    """

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        retry: RetryPolicy | None = None,
        on_wait: WaitHook | None = None,
        respan_params: Mapping[str, Any] | None = None,
        http_client: httpx.AsyncClient | None = None,
        ws_connector: WebSocketConnector | None = None,
    ) -> None:
        super().__init__(api_key, base_url, retry, on_wait, respan_params)
        self._owns_http = http_client is None
        self._http = http_client or httpx.AsyncClient(base_url=self.base_url, timeout=timeout)
        self._ws_connector: WebSocketConnector = ws_connector or default_ws_connect
        self._sleep: Callable[[float], Awaitable[None]] = asyncio.sleep

    async def _send(self, call: _Call, on_wait: WaitHook | None = None) -> Any:
        state = self._state(call)
        while True:
            try:
                response = await self._http.request(
                    call.method,
                    call.path,
                    json=call.json,
                    params=call.params,
                    content=call.content,
                    headers={**self._headers, **call.headers},
                )
                return _decode(response)
            except httpx.TransportError as exc:
                wait = state.on_transport_error(exc, f"{call.method} {call.path}")
            except Span03Error as exc:
                wait = state.on_error(exc)
            self._report(wait, on_wait)
            await self._sleep(wait.seconds)

    async def _send_bytes(self, call: _Call, on_wait: WaitHook | None = None) -> bytes:
        state = self._state(call)
        while True:
            try:
                response = await self._http.request(
                    call.method,
                    call.path,
                    params=call.params,
                    headers={**self._headers, **call.headers},
                )
                if response.status_code < 400:
                    return response.content
                _decode(response)
                raise Span03Error(f"HTTP {response.status_code}", status=response.status_code)
            except httpx.TransportError as exc:
                wait = state.on_transport_error(exc, f"{call.method} {call.path}")
            except Span03Error as exc:
                wait = state.on_error(exc)
            self._report(wait, on_wait)
            await self._sleep(wait.seconds)

    # Service ------------------------------------------------------------------

    @property
    def live(self) -> LiveNamespace:
        """Push-based live streaming (``async with client.live.connect(...) as conn:``)."""
        from .live import LiveNamespace

        return LiveNamespace(self)

    async def health(self) -> Health:
        """Engine state. ``/health`` answers 200 even while the GPU is starting."""
        return Health.model_validate(await self._send(_Call("GET", "/health", idempotent=True)))

    async def models(self) -> ModelList:
        """Served weights, their aliases, allowed fps and limits."""
        data = await self._send(_Call("GET", "/v1/models", idempotent=True))
        return ModelList.model_validate(data)

    async def wait_until_ready(self, max_wait: float | None = None, poll: float = 10.0) -> Health:
        """Poll ``/health`` until the engine is ready (this also wakes a cold GPU)."""
        deadline = time.monotonic() + (
            self.retry.cold_start_timeout if max_wait is None else max_wait
        )
        while True:
            health = await self.health()
            if health.ready or time.monotonic() >= deadline:
                return health
            self._report(Wait("engine_starting", poll), None)
            await self._sleep(poll)

    # Live & Video Streams (/v1/streams) ---------------------------------------

    async def create_stream(
        self,
        watches: WatchesInput = (),
        *,
        width: int = 1280,
        height: int = 720,
        model: str = DEFAULT_MODEL,
        fps: float = 5.0,
        source: str | None = None,
        idempotency_key: str | None = None,
        on_wait: WaitHook | None = None,
        **extra: Any,
    ) -> StreamInfo:
        """Create a live stream or video job via ``POST /v1/streams`` (HTTP 201)."""
        call = _create_stream_call(
            watches,
            model=model,
            fps=fps,
            width=width,
            height=height,
            source=source,
            idempotency_key=idempotency_key,
            respan_params=self._respan_params,
            extra=extra,
        )
        return StreamInfo.model_validate(await self._send(call, on_wait))

    async def send_frame(
        self,
        stream_id: str,
        t: float,
        image: bytes,
        *,
        content_type: str | None = None,
        on_wait: WaitHook | None = None,
    ) -> FrameResult:
        """Send one JPEG/PNG/WebP frame over HTTP (prefer ``client.live.connect`` for live)."""
        call = _frame_call(stream_id, t, image, content_type)
        return FrameResult.model_validate(await self._send(call, on_wait))

    async def ask(
        self, stream_id: str, question: WatchLike, *, on_wait: WaitHook | None = None
    ) -> AskResult:
        """Ask a one-off question against the stream's running memory."""
        return AskResult.model_validate(await self._send(_ask_call(stream_id, question), on_wait))

    async def get_stream(
        self,
        stream_id: str,
        *,
        frames_cursor: int | None = None,
        frames_limit: int | None = None,
    ) -> StreamInfo:
        """Read stream or video job status and a page of results (``GET /v1/streams/{id}``)."""
        params: dict[str, str] = {}
        if frames_cursor is not None:
            params["frames_cursor"] = str(int(frames_cursor))
        if frames_limit is not None:
            params["frames_limit"] = str(int(frames_limit))
        call = _Call("GET", f"/v1/streams/{stream_id}", params=params or None, idempotent=True)
        return StreamInfo.model_validate(await self._send(call))

    async def get_stream_frame(self, stream_id: str, index: int) -> bytes:
        """Fetch the sampled JPEG bytes for frame ``index`` (``GET /v1/streams/{id}/frames``)."""
        call = _Call("GET", f"/v1/streams/{stream_id}/frames/{int(index)}", idempotent=True)
        return await self._send_bytes(call)

    async def close_stream(self, stream_id: str) -> CloseResult:
        """Release a live stream or cancel a video job (``DELETE /v1/streams/{id}`` -> HTTP 204)."""
        call = _Call("DELETE", f"/v1/streams/{stream_id}", idempotent=True)
        return _parse_close_result(stream_id, await self._send(call))

    async def release_stream(self, stream_id: str) -> None:
        """Release an active or held stream (``DELETE /v1/streams/{id}``)."""
        call = _Call("DELETE", f"/v1/streams/{stream_id}", idempotent=True)
        await self._send(call)

    async def create_stream_token(
        self, stream_id: str, *, on_wait: WaitHook | None = None
    ) -> StreamToken:
        """Renew a single-use WebSocket token (``POST /v1/streams/{id}/ws-token``)."""
        call = _Call("POST", f"/v1/streams/{stream_id}/ws-token", idempotent=True)
        return StreamToken.model_validate(await self._send(call, on_wait))

    async def connect_stream_ws(
        self,
        stream_id: str,
        *,
        model: str | None = None,
        token: str | None = None,
        ws_url: str | None = None,
    ) -> WebSocketConnection:
        """Open a ``respan-v1`` WebSocket using subprotocol ``["respan-v1", "respan-auth." + tok]``.

        Per the Span-03 API contract, ``ws_token`` is never placed in URLs or logs.
        """
        url = ws_url or ws_url_for(self.base_url, stream_id, model=model)
        subprotocols = ws_subprotocols(token)
        headers = (
            {k: v for k, v in self._headers.items() if k.lower() != "authorization"}
            if token
            else dict(self._headers)
        )
        return await self._ws_connector(url, headers, subprotocols)

    # Recorded video jobs (POST /v1/streams -> PUT /video -> poll GET) ---------

    async def create_video_job(
        self,
        watches: WatchesInput = (),
        *,
        model: str = DEFAULT_MODEL,
        fps: float = 5.0,
        width: int = 1280,
        height: int = 720,
        allow_video_lookahead: bool = False,
        idempotency_key: str | None = None,
        on_wait: WaitHook | None = None,
        **extra: Any,
    ) -> StreamInfo:
        """Step 1: create an async recorded-video job (``POST /v1/streams``, ``source="video"``)."""
        job_extra = dict(extra)
        if allow_video_lookahead:
            job_extra["allow_video_lookahead"] = True
        return await self.create_stream(
            watches,
            model=model,
            fps=fps,
            width=width,
            height=height,
            source="video",
            idempotency_key=idempotency_key,
            on_wait=on_wait,
            **job_extra,
        )

    async def upload_video(
        self,
        stream_id: str,
        video: str | Path | bytes,
        *,
        content_type: str | None = None,
        filename: str | None = None,
        on_wait: WaitHook | None = None,
    ) -> dict[str, Any]:
        """Step 2: upload raw video bytes to ``PUT /v1/streams/{id}/video`` (HTTP 202)."""
        data, mime = await asyncio.to_thread(
            _read_video_bytes, video, content_type=content_type, filename=filename
        )
        call = _Call(
            "PUT",
            f"/v1/streams/{stream_id}/video",
            content=data,
            headers={"Content-Type": mime},
            idempotent=True,
        )
        res: dict[str, Any] = await self._send(call, on_wait)
        return res

    async def stream_video(
        self,
        video: str | Path | bytes,
        watches: WatchesInput = (),
        *,
        model: str = DEFAULT_MODEL,
        fps: float = 5.0,
        width: int = 1280,
        height: int = 720,
        allow_video_lookahead: bool = False,
        idempotency_key: str | None = None,
        frames_limit: int = 500,
        poll_interval: float = 0.5,
        content_type: str | None = None,
        filename: str | None = None,
        on_wait: WaitHook | None = None,
        **extra: Any,
    ) -> AsyncIterator[VideoStreamHeader | FrameResult | VideoStreamDone]:
        """Run a recorded video job (create -> upload -> paginated poll), yielding frames."""
        job = await self.create_video_job(
            watches,
            model=model,
            fps=fps,
            width=width,
            height=height,
            allow_video_lookahead=allow_video_lookahead,
            idempotency_key=idempotency_key,
            on_wait=on_wait,
            **extra,
        )
        await self.upload_video(
            job.stream_id,
            video,
            content_type=content_type,
            filename=filename,
            on_wait=on_wait,
        )
        yield VideoStreamHeader(
            video_id=job.stream_id,
            model=job.model,
            fps=job.fps or fps,
            width=job.width,
            height=job.height,
        )

        cursor = 0
        total_frames = 0
        while True:
            page = await self.get_stream(
                job.stream_id, frames_cursor=cursor, frames_limit=frames_limit
            )
            page_frames, last_idx = _job_frame_results(page)
            for item in page_frames:
                total_frames += 1
                yield item

            if page.next_frames_cursor is not None:
                cursor = page.next_frames_cursor
                continue

            if last_idx is not None:
                cursor = last_idx + 1

            status = page.status or "done"
            if status == "done":
                yield VideoStreamDone(video_id=job.stream_id, frames=total_frames)
                return
            if status in ("failed", "cancelled"):
                raise _job_error(page)
            await self._sleep(poll_interval)

    async def analyze_video(
        self,
        video: str | Path | bytes,
        watches: WatchesInput = (),
        *,
        model: str = DEFAULT_MODEL,
        fps: float = 5.0,
        width: int = 1280,
        height: int = 720,
        allow_video_lookahead: bool = False,
        idempotency_key: str | None = None,
        frames_limit: int = 500,
        poll_interval: float = 0.5,
        content_type: str | None = None,
        filename: str | None = None,
        on_wait: WaitHook | None = None,
        **extra: Any,
    ) -> VideoAnalysis:
        """Analyse a recorded video via the ``/v1/streams`` job API and return all frame results."""
        header: VideoStreamHeader | None = None
        frames: list[FrameResult] = []
        usage: dict[str, Any] = {}
        video_id = ""
        async for item in self.stream_video(
            video,
            watches,
            model=model,
            fps=fps,
            width=width,
            height=height,
            allow_video_lookahead=allow_video_lookahead,
            idempotency_key=idempotency_key,
            frames_limit=frames_limit,
            poll_interval=poll_interval,
            content_type=content_type,
            filename=filename,
            on_wait=on_wait,
            **extra,
        ):
            if isinstance(item, VideoStreamHeader):
                header = item
                video_id = item.video_id
            elif isinstance(item, FrameResult):
                frames.append(item)
            else:
                video_id = video_id or item.video_id
                usage = item.usage
        return VideoAnalysis(
            video_id=video_id,
            model=header.model if header else None,
            fps=header.fps if header else fps,
            width=header.width if header else None,
            height=header.height if header else None,
            duration=header.duration if header else None,
            frames=frames,
            usage=usage,
        )

    async def ask_video(
        self,
        video_id: str,
        t: float,
        question: WatchLike,
        *,
        on_wait: WaitHook | None = None,
    ) -> AskResult:
        """Ask a follow-up question about an analysed video at timestamp ``t``."""
        call = _ask_video_call(video_id, t, question)
        return AskResult.model_validate(await self._send(call, on_wait))

    # Lifecycle ----------------------------------------------------------------

    async def aclose(self) -> None:
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()


class Span03(_Base):
    """Synchronous OpenWatch / Span-03 client with the same HTTP methods as :class:`AsyncSpan03`."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        retry: RetryPolicy | None = None,
        on_wait: WaitHook | None = None,
        respan_params: Mapping[str, Any] | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        super().__init__(api_key, base_url, retry, on_wait, respan_params)
        self._owns_http = http_client is None
        self._http = http_client or httpx.Client(base_url=self.base_url, timeout=timeout)
        self._sleep: Callable[[float], None] = time.sleep

    def _send(self, call: _Call, on_wait: WaitHook | None = None) -> Any:
        state = self._state(call)
        while True:
            try:
                response = self._http.request(
                    call.method,
                    call.path,
                    json=call.json,
                    params=call.params,
                    content=call.content,
                    headers={**self._headers, **call.headers},
                )
                return _decode(response)
            except httpx.TransportError as exc:
                wait = state.on_transport_error(exc, f"{call.method} {call.path}")
            except Span03Error as exc:
                wait = state.on_error(exc)
            self._report(wait, on_wait)
            self._sleep(wait.seconds)

    def _send_bytes(self, call: _Call, on_wait: WaitHook | None = None) -> bytes:
        state = self._state(call)
        while True:
            try:
                response = self._http.request(
                    call.method,
                    call.path,
                    params=call.params,
                    headers={**self._headers, **call.headers},
                )
                if response.status_code < 400:
                    return response.content
                _decode(response)
                raise Span03Error(f"HTTP {response.status_code}", status=response.status_code)
            except httpx.TransportError as exc:
                wait = state.on_transport_error(exc, f"{call.method} {call.path}")
            except Span03Error as exc:
                wait = state.on_error(exc)
            self._report(wait, on_wait)
            self._sleep(wait.seconds)

    def health(self) -> Health:
        return Health.model_validate(self._send(_Call("GET", "/health", idempotent=True)))

    def models(self) -> ModelList:
        return ModelList.model_validate(self._send(_Call("GET", "/v1/models", idempotent=True)))

    def wait_until_ready(self, max_wait: float | None = None, poll: float = 10.0) -> Health:
        deadline = time.monotonic() + (
            self.retry.cold_start_timeout if max_wait is None else max_wait
        )
        while True:
            health = self.health()
            if health.ready or time.monotonic() >= deadline:
                return health
            self._report(Wait("engine_starting", poll), None)
            self._sleep(poll)

    def create_stream(
        self,
        watches: WatchesInput = (),
        *,
        width: int = 1280,
        height: int = 720,
        model: str = DEFAULT_MODEL,
        fps: float = 5.0,
        source: str | None = None,
        idempotency_key: str | None = None,
        on_wait: WaitHook | None = None,
        **extra: Any,
    ) -> StreamInfo:
        call = _create_stream_call(
            watches,
            model=model,
            fps=fps,
            width=width,
            height=height,
            source=source,
            idempotency_key=idempotency_key,
            respan_params=self._respan_params,
            extra=extra,
        )
        return StreamInfo.model_validate(self._send(call, on_wait))

    def send_frame(
        self,
        stream_id: str,
        t: float,
        image: bytes,
        *,
        content_type: str | None = None,
        on_wait: WaitHook | None = None,
    ) -> FrameResult:
        call = _frame_call(stream_id, t, image, content_type)
        return FrameResult.model_validate(self._send(call, on_wait))

    def ask(
        self, stream_id: str, question: WatchLike, *, on_wait: WaitHook | None = None
    ) -> AskResult:
        return AskResult.model_validate(self._send(_ask_call(stream_id, question), on_wait))

    def get_stream(
        self,
        stream_id: str,
        *,
        frames_cursor: int | None = None,
        frames_limit: int | None = None,
    ) -> StreamInfo:
        params: dict[str, str] = {}
        if frames_cursor is not None:
            params["frames_cursor"] = str(int(frames_cursor))
        if frames_limit is not None:
            params["frames_limit"] = str(int(frames_limit))
        call = _Call("GET", f"/v1/streams/{stream_id}", params=params or None, idempotent=True)
        return StreamInfo.model_validate(self._send(call))

    def get_stream_frame(self, stream_id: str, index: int) -> bytes:
        call = _Call("GET", f"/v1/streams/{stream_id}/frames/{int(index)}", idempotent=True)
        return self._send_bytes(call)

    def close_stream(self, stream_id: str) -> CloseResult:
        call = _Call("DELETE", f"/v1/streams/{stream_id}", idempotent=True)
        return _parse_close_result(stream_id, self._send(call))

    def create_stream_token(
        self, stream_id: str, *, on_wait: WaitHook | None = None
    ) -> StreamToken:
        call = _Call("POST", f"/v1/streams/{stream_id}/ws-token", idempotent=True)
        return StreamToken.model_validate(self._send(call, on_wait))

    def create_video_job(
        self,
        watches: WatchesInput = (),
        *,
        model: str = DEFAULT_MODEL,
        fps: float = 5.0,
        width: int = 1280,
        height: int = 720,
        allow_video_lookahead: bool = False,
        idempotency_key: str | None = None,
        on_wait: WaitHook | None = None,
        **extra: Any,
    ) -> StreamInfo:
        job_extra = dict(extra)
        if allow_video_lookahead:
            job_extra["allow_video_lookahead"] = True
        return self.create_stream(
            watches,
            model=model,
            fps=fps,
            width=width,
            height=height,
            source="video",
            idempotency_key=idempotency_key,
            on_wait=on_wait,
            **job_extra,
        )

    def upload_video(
        self,
        stream_id: str,
        video: str | Path | bytes,
        *,
        content_type: str | None = None,
        filename: str | None = None,
        on_wait: WaitHook | None = None,
    ) -> dict[str, Any]:
        data, mime = _read_video_bytes(video, content_type=content_type, filename=filename)
        call = _Call(
            "PUT",
            f"/v1/streams/{stream_id}/video",
            content=data,
            headers={"Content-Type": mime},
            idempotent=True,
        )
        res: dict[str, Any] = self._send(call, on_wait)
        return res

    def analyze_video(
        self,
        video: str | Path | bytes,
        watches: WatchesInput = (),
        *,
        model: str = DEFAULT_MODEL,
        fps: float = 5.0,
        width: int = 1280,
        height: int = 720,
        allow_video_lookahead: bool = False,
        idempotency_key: str | None = None,
        frames_limit: int = 500,
        poll_interval: float = 0.5,
        content_type: str | None = None,
        filename: str | None = None,
        on_wait: WaitHook | None = None,
        **extra: Any,
    ) -> VideoAnalysis:
        """Analyse a recorded video via the ``/v1/streams`` job API and return all frame results."""
        job = self.create_video_job(
            watches,
            model=model,
            fps=fps,
            width=width,
            height=height,
            allow_video_lookahead=allow_video_lookahead,
            idempotency_key=idempotency_key,
            on_wait=on_wait,
            **extra,
        )
        self.upload_video(
            job.stream_id,
            video,
            content_type=content_type,
            filename=filename,
            on_wait=on_wait,
        )
        cursor = 0
        frames: list[FrameResult] = []
        while True:
            page = self.get_stream(job.stream_id, frames_cursor=cursor, frames_limit=frames_limit)
            page_frames, last_idx = _job_frame_results(page)
            frames.extend(page_frames)
            if page.next_frames_cursor is not None:
                cursor = page.next_frames_cursor
                continue
            if last_idx is not None:
                cursor = last_idx + 1
            status = page.status or "done"
            if status == "done":
                return VideoAnalysis(
                    video_id=job.stream_id,
                    model=job.model,
                    fps=job.fps or fps,
                    width=job.width,
                    height=job.height,
                    frames=frames,
                )
            if status in ("failed", "cancelled"):
                raise _job_error(page)
            self._sleep(poll_interval)

    def ask_video(
        self,
        video_id: str,
        t: float,
        question: WatchLike,
        *,
        on_wait: WaitHook | None = None,
    ) -> AskResult:
        call = _ask_video_call(video_id, t, question)
        return AskResult.model_validate(self._send(call, on_wait))

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


OpenWatch = AsyncSpan03
SyncOpenWatch = Span03
