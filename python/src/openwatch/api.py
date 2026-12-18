from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from collections.abc import Mapping, Sequence
from typing import Any, cast
from urllib.parse import quote

import httpx

from ._websocket import (
    WebSocketClosed,
    WebSocketConnection,
    WebSocketConnector,
    default_ws_connect,
)
from .errors import OpenWatchError
from .filters import FilterEngine
from .protocol import (
    DEFAULT_MODEL,
    build_stream_config,
    classify_close_code,
    classify_http_error,
    parse_retry_after,
)
from .signals.verify import VerifierContext
from .stream import Stream, validate_max_fps
from .transport import (
    ACK_INTERVAL_S,
    END_DRAIN_TIMEOUT_S,
    HTTP_REQUEST_TIMEOUT_S,
    HTTP_RETRY_STATUSES,
    POST_CREATE_RETRY_STATUSES,
    WS_CONNECT_TIMEOUT_S,
    build_ws_attach_url,
    connect_and_await_ack,
)
from .vp9 import DEFAULT_MAX_BUFFER_BYTES, DEFAULT_MAX_BUFFER_FRAMES, ReplayBuffer

__all__ = ["OpenWatch"]

DEFAULT_BASE_URL = "https://gateway.respan.ai"


def resolve_base_url(explicit: str | None) -> str:
    """Select the API root when a client is created, preserving any proxy path."""
    url = (explicit or "").strip() or os.environ.get("OPENWATCH_BASE_URL", "").strip()
    return (url or DEFAULT_BASE_URL).rstrip("/")


class OpenWatch:
    """Async pure-Python Span-03 protocol v2 HTTP + WebSocket client (``/v1/streams``)."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str | None = None,
        timeout: float = HTTP_REQUEST_TIMEOUT_S,
        ws_connect_timeout_s: float = WS_CONNECT_TIMEOUT_S,
        max_http_retries: int = 3,
        http_client: httpx.AsyncClient | None = None,
        ws_connect: WebSocketConnector | None = None,
    ) -> None:
        self._api_key = (
            api_key
            if api_key is not None
            else next(
                (
                    value.strip()
                    for name in ("RESPAN_API_KEY", "OPENWATCH_API_KEY", "SPAN03_API_KEY")
                    if (value := os.getenv(name, "")).strip()
                ),
                "",
            )
        ).strip()
        if self._api_key.startswith("op://"):
            raise OpenWatchError("resolve the API key before connecting", code="invalid_config")
        if not self._api_key and not (
            (base_url or "").strip() or os.getenv("OPENWATCH_BASE_URL", "").strip()
        ):
            raise OpenWatchError(
                "set RESPAN_API_KEY or configure an authenticating proxy", code="invalid_config"
            )
        base = resolve_base_url(base_url)
        if not base.startswith(("http://", "https://")):
            raise OpenWatchError(
                f"base_url must start with http:// or https://, got {base!r}",
                code="invalid_config",
            )
        self.base_url = base
        self._timeout = float(timeout)
        self._ws_connect_timeout_s = max(0.05, float(ws_connect_timeout_s))
        self._max_http_retries = max(0, int(max_http_retries))
        self._owns_http = http_client is None
        self._http = (
            http_client if http_client is not None else httpx.AsyncClient(timeout=self._timeout)
        )
        self._ws_connect: WebSocketConnector = ws_connect or default_ws_connect
        self._closed = False

    def _require_open(self) -> None:
        if self._closed:
            raise OpenWatchError("OpenWatch is closed", code="closed")

    def _headers(self) -> dict[str, str]:
        if self._api_key:
            return {"Authorization": f"Bearer {self._api_key}"}
        return {}

    async def _request_with_retry(
        self,
        method: str,
        url: str,
        *,
        json_body: Mapping[str, Any] | None = None,
        extra_headers: Mapping[str, str] | None = None,
        ignore_404: bool = False,
        retry_statuses: frozenset[int] | None = None,
        retry_transport_errors: bool = True,
        allow_retry: bool = True,
        request_timeout_s: float | None = None,
    ) -> httpx.Response:
        """Execute an HTTP request with retry/backoff on allowed retryable statuses."""
        attempts = (self._max_http_retries + 1) if allow_retry else 1
        allowed_statuses = retry_statuses if retry_statuses is not None else HTTP_RETRY_STATUSES
        headers = self._headers()
        if extra_headers:
            headers.update(extra_headers)
        req_timeout = (
            request_timeout_s if request_timeout_s is not None else httpx.USE_CLIENT_DEFAULT
        )
        last_err: OpenWatchError | None = None
        for attempt in range(attempts):
            try:
                resp = await self._http.request(
                    method,
                    url,
                    json=dict(json_body) if json_body is not None else None,
                    headers=headers,
                    timeout=req_timeout,
                )
            except httpx.HTTPError as exc:
                last_err = OpenWatchError(str(exc), code="transport", retryable=True)
                if allow_retry and retry_transport_errors and attempt + 1 < attempts:
                    await asyncio.sleep(min(0.1 * (2**attempt), 2.0))
                    continue
                raise last_err from exc

            if resp.status_code < 400 or (ignore_404 and resp.status_code == 404):
                return resp

            retry_after = parse_retry_after(resp.headers)
            err = classify_http_error(resp.status_code, resp.text, retry_after=retry_after)
            if allow_retry and resp.status_code in allowed_statuses and attempt + 1 < attempts:
                delay = (
                    min(retry_after, 5.0)
                    if retry_after is not None
                    else min(0.1 * (2**attempt), 2.0)
                )
                await asyncio.sleep(delay)
                continue
            raise err
        assert last_err is not None
        raise last_err

    async def create_stream(
        self,
        config: Mapping[str, Any] | None = None,
        *,
        questions: Sequence[Mapping[str, Any]] | None = None,
        model: str = DEFAULT_MODEL,
        res: int = 640,
        answers_per_s: Mapping[str, int] | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """``POST /v1/streams`` — create a v2 stream and obtain its WebSocket URL and token."""
        self._require_open()
        payload = build_stream_config(
            config,
            questions=questions,
            model=model,
            res=res,
            answers_per_s=answers_per_s,
            metadata=metadata,
        )
        return await self._post_stream(payload)

    async def _post_stream(self, payload: dict[str, Any]) -> dict[str, Any]:
        # attach UUID4 Idempotency-Key and only retry HTTP 429/503 (never 500/502/504/timeout).
        resp = await self._request_with_retry(
            "POST",
            f"{self.base_url}/v1/streams",
            json_body=payload,
            extra_headers={"Idempotency-Key": str(uuid.uuid4())},
            retry_statuses=POST_CREATE_RETRY_STATUSES,
            retry_transport_errors=False,
        )
        try:
            data = resp.json()
        except ValueError as exc:
            raise OpenWatchError(f"invalid create_stream JSON: {exc}", code="transport") from exc
        if not isinstance(data, dict):
            raise OpenWatchError("invalid create_stream response payload", code="transport")
        return dict(cast("dict[str, Any]", data))

    def _stream_url(self, stream_id: str) -> str:
        if stream_id in ("", ".", ".."):
            raise OpenWatchError("invalid stream id", code="invalid_config")
        return f"{self.base_url}/v1/streams/{quote(stream_id, safe='')}"

    async def get_stream(self, stream_id: str) -> dict[str, Any]:
        """``GET /v1/streams/{id}`` — inspect stream status, seq counters, and delay."""
        self._require_open()
        resp = await self._request_with_retry("GET", self._stream_url(stream_id))
        try:
            data = resp.json()
        except ValueError as exc:
            raise OpenWatchError(f"invalid get_stream JSON: {exc}", code="transport") from exc
        if not isinstance(data, dict):
            raise OpenWatchError("invalid get_stream response payload", code="transport")
        return dict(cast("dict[str, Any]", data))

    async def delete_stream(self, stream_id: str) -> None:
        """``DELETE /v1/streams/{id}`` — end the stream (404 is treated as already deleted)."""
        self._require_open()
        await self._request_with_retry(
            "DELETE",
            self._stream_url(stream_id),
            ignore_404=True,
        )

    async def delete_stream_best_effort(self, stream_id: str) -> None:
        """Single best-effort DELETE with short timeout (<= 5s, no retries), even after aclose()."""
        short_timeout = min(self._timeout, END_DRAIN_TIMEOUT_S)
        if not self._closed:
            await self._request_with_retry(
                "DELETE",
                self._stream_url(stream_id),
                ignore_404=True,
                allow_retry=False,
                request_timeout_s=short_timeout,
            )
            return
        async with httpx.AsyncClient(timeout=short_timeout) as fallback:
            resp = await fallback.delete(
                self._stream_url(stream_id),
                headers=self._headers(),
            )
            if resp.status_code >= 400 and resp.status_code != 404:
                raise classify_http_error(resp.status_code, resp.text)

    async def connect(
        self,
        config: Mapping[str, Any] | None = None,
        *,
        questions: Sequence[Mapping[str, Any]] | None = None,
        filters: Mapping[str, Mapping[str, Any]] | None = None,
        model: str = DEFAULT_MODEL,
        res: int = 640,
        answers_per_s: Mapping[str, int] | None = None,
        metadata: Mapping[str, Any] | None = None,
        verifier_context: VerifierContext | None = None,
        max_fps: float | None = None,
        max_buffer_bytes: int = DEFAULT_MAX_BUFFER_BYTES,
        max_buffer_frames: int = DEFAULT_MAX_BUFFER_FRAMES,
        ack_interval_s: float = ACK_INTERVAL_S,
        ws_connect_timeout_s: float | None = None,
    ) -> Stream:
        """Create a stream and wait for its initial WebSocket acknowledgement."""
        self._require_open()
        payload = build_stream_config(
            config,
            questions=questions,
            model=model,
            res=res,
            answers_per_s=answers_per_s,
            metadata=metadata,
        )
        engine = FilterEngine(payload["questions"], filters)
        max_fps = validate_max_fps(max_fps)
        replay = ReplayBuffer(max_bytes=max_buffer_bytes, max_frames=max_buffer_frames)
        ack_interval_s = max(0.05, float(ack_interval_s))
        connect_timeout = (
            max(0.05, float(ws_connect_timeout_s))
            if ws_connect_timeout_s is not None
            else self._ws_connect_timeout_s
        )
        created = await self._post_stream(payload)
        stream_id = str(created["id"])
        ws: WebSocketConnection | None = None
        stream: Stream | None = None
        try:
            attach_url = build_ws_attach_url(str(created["ws_url"]), str(created["token"]), 0)
            ws, initial_ack_seq = await connect_and_await_ack(
                self._ws_connect, attach_url, engine.question_kinds, connect_timeout
            )
            replay.apply_server_ack(initial_ack_seq)
            created.setdefault("model", payload["model"])
            stream = Stream(
                client=self,
                created=created,
                max_fps=max_fps,
                engine=engine,
                verifier_context=verifier_context,
                replay=replay,
                ws_connect=self._ws_connect,
                ack_interval_s=ack_interval_s,
                ws_connect_timeout_s=connect_timeout,
            )
            stream._start(ws)  # pyright: ignore[reportPrivateUsage]  # Client owns attachment.
            return stream
        except WebSocketClosed as closed:
            disp = classify_close_code(closed.code)
            msg = closed.reason or f"WebSocket closed with code {closed.code}"
            raise OpenWatchError(
                msg,
                code=disp.error_code,
                status=closed.http_status,
                retryable=disp.retryable,
            ) from closed
        except OpenWatchError:
            raise
        except Exception as exc:
            raise OpenWatchError(
                f"WebSocket connect failed: {exc}",
                code="transport",
                retryable=True,
            ) from exc
        finally:
            # Until the Stream takes ownership, cancellation and setup errors
            # must release both the local socket and the server-side stream.
            if stream is None:
                if ws is not None:
                    with contextlib.suppress(Exception):
                        await ws.close()
                with contextlib.suppress(Exception):
                    await self.delete_stream_best_effort(stream_id)

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> OpenWatch:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
