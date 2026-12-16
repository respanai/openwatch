"""In-process fake of the Span-03 API (HTTP + ``respan-v1`` WebSocket + recorded video jobs).

Matches the verified Span-03 API contract (``STAGING 7f149a84ef``):
* Unified ``/v1/streams`` routes (``POST /v1/streams``, ``GET /v1/streams/{id}``,
  ``DELETE /v1/streams/{id}``, ``POST /v1/streams/{id}/ws-token``,
  ``PUT /v1/streams/{id}/video``, ``GET /v1/streams/{id}/frames/{index}``)
* ``respan-v1`` WebSocket with ``["respan-v1", "respan-auth." + ws_token]`` subprotocol auth
  (single-use ``ws_token``), 20-byte big-endian frame header, ``frame_result``, ``ping``/``pong``,
  1-based ``resumed.resume_from_seq``, ``error.is_fatal``, ``unavailable`` exact retries
* Async recorded video job lifecycle (``POST`` 201 -> ``PUT /video`` 202 -> cursor-paginated
  ``GET`` poll -> ``GET /frames/{index}``)
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import itertools
import json
import re
import time
from collections import deque
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx

from openwatch.client.ws import (
    WS_AUTH_SUBPROTOCOL_PREFIX,
    WS_SUBPROTOCOL,
    WebSocketClosed,
    decode_frame_message,
)

API_KEY = "s3k_test_key"


def jpeg(width: int = 1280, height: int = 720) -> bytes:
    """A minimal JPEG: valid SOI/SOF0/EOI markers (enough for size sniffing), no image data."""
    sof = b"\x08" + height.to_bytes(2, "big") + width.to_bytes(2, "big") + b"\x03" + b"\x00" * 9
    return b"\xff\xd8\xff\xc0" + (len(sof) + 2).to_bytes(2, "big") + sof + b"\xff\xd9"


JPEG = jpeg()
PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16

Script = Callable[[dict[str, Any], int, float], dict[str, Any]]


def _error(status: int, code: str, message: str, **extra: Any) -> httpx.Response:
    return httpx.Response(status, json={"error": {"code": code, "message": message, **extra}})


def _parse_multipart(content: bytes, content_type: str) -> dict[str, bytes]:
    match = re.search(r"boundary=([^\s;]+)", content_type)
    if not match:
        return {}
    boundary = match.group(1).strip('"').encode("utf-8")
    parts: dict[str, bytes] = {}
    for chunk in content.split(b"--" + boundary):
        if not chunk or chunk in (b"--", b"--\r\n", b"\r\n"):
            continue
        sep = chunk.find(b"\r\n\r\n")
        if sep < 0:
            continue
        header_text = chunk[:sep].decode("utf-8", "replace")
        body = chunk[sep + 4 :]
        if body.endswith(b"\r\n"):
            body = body[:-2]
        name_match = re.search(r'name="([^"]+)"', header_text)
        if name_match:
            parts[name_match.group(1)] = body
    return parts


class FakeWebSocketConnection:
    """In-process ``respan-v1`` WebSocket server connection backed by :class:`FakeSpan03`."""

    def __init__(self, fake: FakeSpan03, stream_id: str, *, resumed: bool = False) -> None:
        self._fake = fake
        self._stream_id = stream_id
        self._out: asyncio.Queue[str | WebSocketClosed] = asyncio.Queue()
        self._work: deque[tuple[str, Any]] = deque()
        self._work_event = asyncio.Event()
        self._closed = False
        self._close_code = 1000
        self._close_reason = ""
        self._frames_on_conn = 0
        self._worker = asyncio.create_task(self._run_worker())

        stream = fake.streams[stream_id]
        # Per respan-v1 spec: fresh streams emit nothing on open; resumed streams queue `resumed`.
        if resumed:
            self._emit(
                {
                    "type": "resumed",
                    "resume_from_seq": stream["frames"] + 1,  # 1-based next model step
                    "last_t": stream["last_t"],
                    "state_lost": False,
                }
            )

    def _emit(self, payload: dict[str, Any]) -> None:
        if not self._closed:
            self._out.put_nowait(json.dumps(payload, separators=(",", ":")))

    def _server_close(self, code: int, reason: str = "") -> None:
        if not self._closed:
            self._closed = True
            self._close_code = code
            self._close_reason = reason
            self._out.put_nowait(WebSocketClosed(code, reason))
            self._work_event.set()

    async def send_text(self, data: str) -> None:
        if self._closed:
            raise WebSocketClosed(self._close_code, self._close_reason)
        msg: dict[str, Any] = json.loads(data)
        self._fake.ws_messages_in.append(msg)
        kind = msg.get("type")
        if kind == "ping":
            self._emit({"type": "pong", "ts_ms": int(msg["ts_ms"])})
            return
        if kind == "ask":
            self._work.append(("ask", msg))
            self._work_event.set()
            return
        if kind == "close":
            self._server_close(1000, "client_request")
            return

    async def send_bytes(self, data: bytes) -> None:
        if self._closed:
            raise WebSocketClosed(self._close_code, self._close_reason)
        header, image = decode_frame_message(data)
        self._fake.ws_messages_in.append({**header, "type": "frame", "mime": header["type"]})
        self._work.append(("frame", (header, image)))
        self._work_event.set()

    async def recv(self) -> str | bytes:
        item = await self._out.get()
        if isinstance(item, WebSocketClosed):
            raise item
        return item

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self._server_close(code, reason)
        self._worker.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await self._worker

    async def _run_worker(self) -> None:
        try:
            while not self._closed:
                if not self._work:
                    self._work_event.clear()
                    await self._work_event.wait()
                    continue
                kind, payload = self._work.popleft()
                stream = self._fake.streams.get(self._stream_id)
                if stream is None:
                    self._server_close(4004, "unknown_stream")
                    return
                if kind == "frame":
                    header, image = payload
                    client_seq = int(header["client_seq"])
                    t = float(header["t"])
                    if self._fake.frame_delay:
                        await asyncio.sleep(self._fake.frame_delay)
                        if self._closed:
                            return
                    if self._fake.ws_unavailable_count > 0:
                        self._fake.ws_unavailable_count -= 1
                        self._emit(
                            {
                                "type": "error",
                                "request_id": None,
                                "client_seq": client_seq,
                                "code": "unavailable",
                                "message": "Worker unavailable. Retry this frame.",
                                "is_fatal": False,
                            }
                        )
                        continue
                    if stream["last_t"] is not None and t <= stream["last_t"]:
                        self._emit(
                            {
                                "type": "error",
                                "request_id": None,
                                "client_seq": client_seq,
                                "code": "non_monotonic_time",
                                "message": f"frame time {t} is not after {stream['last_t']}",
                                "is_fatal": False,
                            }
                        )
                        continue
                    is_valid = image.startswith((b"\xff\xd8", b"\x89PNG")) or (
                        len(image) >= 12 and image[:4] == b"RIFF" and image[8:12] == b"WEBP"
                    )
                    if not is_valid:
                        self._emit(
                            {
                                "type": "error",
                                "request_id": None,
                                "client_seq": client_seq,
                                "code": "bad_request",
                                "message": "could not decode the image (JPEG, PNG or WebP)",
                                "is_fatal": False,
                            }
                        )
                        continue
                    index = stream["frames"]
                    stream["frames"] += 1
                    stream["last_t"] = t
                    self._frames_on_conn += 1
                    watches = stream["watches"]
                    if watches:
                        answers = [
                            {"name": w["name"], **self._fake.answer(w, index, t)} for w in watches
                        ]
                    else:
                        # Staging mock-shelf dummy shape when connected directly without watches.
                        answers = [
                            {
                                "name": "example-app@gpu-mock-01",
                                "type": "yes_no",
                                "conf": 1.0,
                                "t": t,
                                "value": True,
                                "probs": {"yes": 1.0, "no": 0.0},
                            }
                        ]
                    self._emit(
                        {
                            "type": "frame_result",
                            "client_seq": client_seq,
                            "frame": index,
                            "t": t,
                            "answers": answers,
                            "latency_ms": 12.0,
                            "usage": {"u": f"f1.{self._stream_id}.{index}"},
                            "timing": {"server_ms": 12.0, "batch": 1},
                        }
                    )
                    if (
                        self._fake.drop_stream_after is not None
                        and stream["frames"] >= self._fake.drop_stream_after
                    ):
                        self._fake.drop_stream_after = None
                        self._fake.streams.pop(self._stream_id, None)
                        self._server_close(4004, "stream_lost")
                        return
                    if (
                        self._fake.ws_drop_after is not None
                        and self._frames_on_conn >= self._fake.ws_drop_after
                    ):
                        self._fake.ws_drop_after = None
                        self._server_close(1006, "network_drop")
                        return
                    if (
                        self._fake.ws_close_after is not None
                        and self._frames_on_conn >= self._fake.ws_close_after
                    ):
                        code = self._fake.ws_close_code or 4503
                        reason = self._fake.ws_close_reason
                        self._fake.ws_close_after = None
                        self._fake.ws_close_code = None
                        self._server_close(code, reason)
                        return
                elif kind == "ask":
                    req_id = str(payload["id"])
                    question = payload["question"]
                    if self._fake.ask_delay:
                        await asyncio.sleep(self._fake.ask_delay)
                        if self._closed:
                            return
                    if stream["frames"] == 0:
                        self._emit(
                            {
                                "type": "error",
                                "request_id": None,
                                "client_seq": None,
                                "id": req_id,
                                "code": "no_frames_yet",
                                "message": "ask needs at least one answered frame",
                                "is_fatal": False,
                            }
                        )
                        continue
                    answer = self._fake.answer(question, stream["frames"] - 1, stream["last_t"])
                    self._emit(
                        {
                            "type": "ask_result",
                            "id": req_id,
                            "frame": stream["frames"] - 1,
                            "t": stream["last_t"],
                            "answer": answer,
                            "usage": {"u": "a1"},
                            "timing": {"server_ms": 30.0},
                        }
                    )
        except asyncio.CancelledError:
            return


@dataclass
class FakeSpan03:
    """Scriptable fake. ``script(watch, frame_index, t)`` overrides answer fields."""

    script: Script = field(default=lambda watch, i, t: {})
    weight: str = "v14"
    weights: set[str] = field(default_factory=lambda: {"v13", "v14"})
    cold_starts: int = 0
    busy: int = 0
    model_busy: int = 0
    frame_delay: float = 0.0
    ask_delay: float = 0.0
    allowed_fps: frozenset[float] = frozenset({5.0, 6.0, 8.0, 10.0})
    drop_stream_after: int | None = None
    ws_drop_after: int | None = None
    ws_close_after: int | None = None
    ws_close_code: int | None = None
    ws_close_reason: str = ""
    ws_fail_connect_code: int | None = None
    ws_fail_connect_reason: str = ""
    ws_unavailable_count: int = 0
    ws_direct_only: bool = False
    video_frames: int = 5
    video_page_size: int | None = None
    video_poll_steps: int = 1
    video_error_after: int | None = None
    streams: dict[str, dict[str, Any]] = field(default_factory=dict)
    tokens: dict[str, str] = field(default_factory=dict)
    videos: dict[str, dict[str, Any]] = field(default_factory=dict)
    calls: list[str] = field(default_factory=list)
    open_bodies: list[dict[str, Any]] = field(default_factory=list)
    idempotency_keys: list[str | None] = field(default_factory=list)
    ws_connections: int = 0
    ws_messages_in: list[dict[str, Any]] = field(default_factory=list)
    ws_headers_in: list[dict[str, str]] = field(default_factory=list)
    ws_subprotocols_in: list[list[str]] = field(default_factory=list)
    ws_urls_in: list[str] = field(default_factory=list)
    _ids: itertools.count[int] = field(default_factory=lambda: itertools.count(1))

    # Transports -------------------------------------------------------------

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def sync_client(self) -> httpx.Client:
        return httpx.Client(base_url="https://fake.span03", transport=self.transport())

    def async_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url="https://fake.span03", transport=httpx.MockTransport(self.handle_async)
        )

    async def ws_connect(
        self, url: str, headers: Mapping[str, str], subprotocols: Sequence[str]
    ) -> FakeWebSocketConnection:
        parsed = urlparse(url)
        self.calls.append(f"WS {parsed.path}")
        self.ws_headers_in.append(dict(headers))
        self.ws_subprotocols_in.append(list(subprotocols))
        self.ws_urls_in.append(url)
        if WS_SUBPROTOCOL not in subprotocols:
            raise WebSocketClosed(1002, f"missing subprotocol {WS_SUBPROTOCOL}")
        parts = parsed.path.strip("/").split("/")
        if len(parts) != 4 or parts[0] != "v1" or parts[1] != "streams" or parts[3] != "ws":
            raise WebSocketClosed(4004, "unknown_stream")
        stream_id = parts[2]
        qs = parse_qs(parsed.query)
        model = (qs.get("model") or [None])[0]
        # Per Span-03 API contract (Page 3), ws_token is passed via subprotocol
        # `respan-auth.<ws_token>` and is single-use. Never accept ws_token in query string.
        subproto_token: str | None = None
        for proto in subprotocols:
            if proto.startswith(WS_AUTH_SUBPROTOCOL_PREFIX):
                subproto_token = proto[len(WS_AUTH_SUBPROTOCOL_PREFIX) :]
                break
        auth_header = headers.get("Authorization") or headers.get("authorization")
        token_authed = subproto_token is not None and self.tokens.get(subproto_token) == stream_id
        authed = token_authed or auth_header == f"Bearer {API_KEY}"
        if not authed:
            raise WebSocketClosed(4001, "unauthorized")
        if token_authed and subproto_token is not None:
            # Enforce single-use ws_token semantics (contract Page 3).
            del self.tokens[subproto_token]
        if self.ws_fail_connect_code is not None:
            code = self.ws_fail_connect_code
            reason = self.ws_fail_connect_reason
            self.ws_fail_connect_code = None
            raise WebSocketClosed(code, reason)

        # Validate optional X-Data-Respan-Params header if sent.
        raw_params = headers.get("X-Data-Respan-Params")
        if raw_params:
            json.loads(base64.b64decode(raw_params).decode("utf-8"))

        stream = self.streams.get(stream_id)
        if stream is None:
            # Direct respan-v1 connect opens a fresh managed stream when `model` is provided.
            if model and not stream_id.startswith("st_fake_"):
                self.streams[stream_id] = {
                    "stream_id": stream_id,
                    "source": "live",
                    "status": "active",
                    "model": model,
                    "width": 1280,
                    "height": 720,
                    "fps": 5.0,
                    "watches": [],
                    "frames": 0,
                    "last_t": None,
                    "ws_attached_once": False,
                    "idle_timeout_secs": 30.0,
                    "memory_window_secs": 60.0,
                    "max_duration_secs": 1800.0,
                }
                stream = self.streams[stream_id]
            else:
                raise WebSocketClosed(4004, f"unknown stream {stream_id}")

        resumed = bool(stream.get("ws_attached_once"))
        stream["ws_attached_once"] = True
        self.ws_connections += 1
        return FakeWebSocketConnection(self, stream_id, resumed=resumed)

    async def handle_async(self, request: httpx.Request) -> httpx.Response:
        if self.frame_delay and request.url.path.endswith("/frames"):
            await asyncio.sleep(self.frame_delay)
        if self.ask_delay and request.url.path.endswith("/ask"):
            await asyncio.sleep(self.ask_delay)
        return self.handle(request, delay=False)

    # Routing ------------------------------------------------------------------

    def handle(self, request: httpx.Request, *, delay: bool = True) -> httpx.Response:
        path = request.url.path
        self.calls.append(f"{request.method} {path}")
        if path == "/health":
            return self._health()
        if request.headers.get("authorization") != f"Bearer {API_KEY}":
            return _error(401, "unauthorized", "missing or wrong API key")
        if self.cold_starts > 0:
            self.cold_starts -= 1
            return _error(503, "engine_starting", "cold start", retry_after=15)
        if path == "/v1/models":
            return self._models()
        parts = path.strip("/").split("/")
        if parts[:2] == ["v1", "watch_videos"]:
            if len(parts) == 4 and parts[3] == "ask" and request.method == "POST":
                return self._ask_video(parts[2], json.loads(request.content))
            return _error(404, "not_found", path)
        if parts[:2] != ["v1", "streams"]:
            return _error(404, "not_found", path)
        if len(parts) == 2 and request.method == "POST":
            if self.ws_direct_only:
                return _error(404, "not_found", path)
            body = json.loads(request.content)
            self.open_bodies.append(body)
            self.idempotency_keys.append(request.headers.get("idempotency-key"))
            return self._open(body)
        if len(parts) == 3 and request.method == "DELETE":
            # Span-03 contract: DELETE /v1/streams/{id} is idempotent HTTP 204.
            self.streams.pop(parts[2], None)
            return httpx.Response(204)
        stream_id = parts[2]
        stream = self.streams.get(stream_id)
        if stream is None:
            return _error(404, "unknown_stream", f"unknown stream {stream_id}")
        if len(parts) == 3 and request.method == "GET":
            if stream.get("source") == "video":
                return self._poll_video_job(stream, request)
            return httpx.Response(200, json=stream)
        if len(parts) == 4 and parts[3] == "ws-token" and request.method == "POST":
            token = f"wt_fake_{next(self._ids)}"
            self.tokens[token] = stream_id
            return httpx.Response(
                200,
                json={
                    "ws_token": token,
                    "ws_url": f"wss://fake.span03/v1/streams/{stream_id}/ws",
                    "ws_token_expires_at": "2026-12-15T12:00:00Z",
                },
            )
        if len(parts) == 4 and parts[3] == "video" and request.method == "PUT":
            return self._upload_video(stream_id, stream, request)
        if len(parts) == 5 and parts[3] == "frames" and request.method == "GET":
            idx = int(parts[4])
            video_frames: list[dict[str, Any]] = stream.get("video_frames") or []
            if idx < 0 or (video_frames and idx >= len(video_frames)):
                return _error(404, "not_found", f"frame {idx} not found")
            return httpx.Response(200, content=JPEG, headers={"Content-Type": "image/jpeg"})
        if len(parts) == 4 and parts[3] == "frames" and request.method == "POST":
            if delay and self.frame_delay:
                time.sleep(self.frame_delay)
            return self._frame(stream_id, stream, request)
        if len(parts) == 4 and parts[3] == "ask" and request.method == "POST":
            if stream.get("source") == "video":
                return self._ask_video(stream_id, json.loads(request.content))
            return self._ask(stream, json.loads(request.content))
        return _error(404, "not_found", path)

    # Endpoints ----------------------------------------------------------------

    def _health(self) -> httpx.Response:
        ready = self.cold_starts == 0
        return httpx.Response(
            200,
            json={
                "ok": ready,
                "state": "ready" if ready else "starting",
                "model": self.weight,
                "streams": len(self.streams),
                "slots_used": 4 * len(self.streams),
                "slots": 8,
                "pointer_date": "2026-12-09T00:34:39+0000",
            },
        )

    def _models(self) -> httpx.Response:
        allowed = [5.0, 6.0, 8.0, 10.0]
        models = [{"name": "span-03", "weight": self.weight, "fps_allowed": allowed}]
        models += [
            {"name": f"span-03-{w}", "weight": w, "fps_allowed": allowed}
            for w in sorted(self.weights)
        ]
        models += [{"name": "v12-6000", "weight": None, "fps_allowed": None}]
        return httpx.Response(
            200, json={"latest": self.weight, "generation": "span-03", "models": models}
        )

    def _open(self, body: dict[str, Any]) -> httpx.Response:
        if self.busy > 0:
            self.busy -= 1
            return _error(429, "too_many_streams", "8 of 8 stream slots are in use", retry_after=30)
        if self.model_busy > 0:
            self.model_busy -= 1
            return _error(409, "model_busy", "the model is busy", retry_after=5)
        source = body.get("source", "live")
        model = body.get("model", "span-03")
        weight = self.weight if model == "span-03" else model.removeprefix("span-03-")
        if weight not in self.weights:
            return _error(400, "bad_request", f"unknown model {model!r}; see GET /v1/models")
        fps = float(body.get("fps", 5.0))
        if fps not in self.allowed_fps:
            return _error(400, "bad_request", f"model {weight} was trained at 5, 6, 8, 10 fps")
        watches: list[dict[str, Any]] = body.get("watches") or []
        names = [w["name"] for w in watches]
        if len(set(names)) != len(names):
            return _error(400, "bad_request", "watch names must be unique")

        if source == "video":
            stream_id = f"vid_fake_{next(self._ids)}"
            resolved_model = f"span-03-{weight}"
            record: dict[str, Any] = {
                "stream_id": stream_id,
                "source": "video",
                "status": "uploading",
                "model": resolved_model,
                "width": int(body.get("width", 1280)),
                "height": int(body.get("height", 720)),
                "fps": fps,
                "watches": watches,
                "frames": 0,
                "last_t": None,
                "video_frames": [],
                "probe": None,
                "polls": 0,
                "bytes_len": None,
            }
            self.streams[stream_id] = record
            self.videos[stream_id] = record
            return httpx.Response(
                201,
                json={
                    "stream_id": stream_id,
                    "source": "video",
                    "status": "uploading",
                    "model": resolved_model,
                    "fps": fps,
                },
            )

        width = int(body.get("width", 1280))
        height = int(body.get("height", 720))
        stream_id = f"st_fake_{next(self._ids)}"
        ws_token = f"wt_fake_{next(self._ids)}"
        self.tokens[ws_token] = stream_id
        ws_url = f"wss://fake.span03/v1/streams/{stream_id}/ws"
        self.streams[stream_id] = {
            "stream_id": stream_id,
            "source": "live",
            "status": "active",
            "model": f"span-03-{weight}",
            "width": width,
            "height": height // 32 * 32,
            "fps": fps,
            "watches": watches,
            "frames": 0,
            "last_t": None,
            "ws_attached_once": False,
            "memory_window_secs": 60.0,
            "idle_timeout_secs": 30.0,
            "max_duration_secs": 1800.0,
            "ws_url": ws_url,
            "ws_token": ws_token,
            "ws_token_expires_at": "2026-12-15T12:00:00Z",
        }
        return httpx.Response(
            201,
            json={
                "stream_id": stream_id,
                "source": "live",
                "status": "active",
                "model": f"span-03-{weight}",
                "width": width,
                "height": height // 32 * 32,
                "fps": fps,
                "model_width": 1184,
                "model_height": 672,
                "memory_window_secs": 60.0,
                "idle_timeout_secs": 30.0,
                "max_duration_secs": 1800.0,
                "ws_url": ws_url,
                "ws_token": ws_token,
                "ws_token_expires_at": "2026-12-15T12:00:00Z",
            },
        )

    def _upload_video(
        self, stream_id: str, stream: dict[str, Any], request: httpx.Request
    ) -> httpx.Response:
        if stream.get("source") != "video":
            return _error(400, "bad_request", "not a video stream")
        ctype = request.headers.get("content-type", "")
        if ctype.startswith("multipart/form-data"):
            parts = _parse_multipart(request.content, ctype)
            video_bytes = parts.get("file", b"")
        else:
            video_bytes = request.content
        if not video_bytes:
            return _error(400, "bad_request", "empty video upload")

        fps = float(stream["fps"])
        watches: list[dict[str, Any]] = stream["watches"]
        count = self.video_frames
        frames: list[dict[str, Any]] = []
        for idx in range(count):
            t = round(idx / fps, 6)
            answers = [{"name": w["name"], **self.answer(w, idx, t)} for w in watches]
            frames.append(
                {
                    "index": idx,
                    "t": t,
                    "status": "ok",
                    "response": {
                        "frame": idx,
                        "t": t,
                        "answers": answers,
                        "usage": {"u": f"v1.{stream_id}.{idx}"},
                        "timing": {"server_ms": 15.0},
                    },
                    "error": None,
                }
            )
        stream["status"] = "queued"
        stream["bytes_len"] = len(video_bytes)
        stream["video_frames"] = frames
        stream["probe"] = {
            "duration_secs": round(count / fps, 6),
            "width": 1280,
            "height": 720,
            "native_fps": 30.0,
            "codec": "h264",
            "frame_count": count,
        }
        return httpx.Response(
            202,
            json={
                "stream_id": stream_id,
                "status": "queued",
                "size_bytes": len(video_bytes),
            },
        )

    def _poll_video_job(self, stream: dict[str, Any], request: httpx.Request) -> httpx.Response:
        stream["polls"] = int(stream.get("polls", 0)) + 1
        polls: int = stream["polls"]
        all_frames: list[dict[str, Any]] = stream.get("video_frames") or []
        cursor = int(request.url.params.get("frames_cursor", "0"))
        limit = int(request.url.params.get("frames_limit", "100"))
        if self.video_page_size is not None:
            limit = min(limit, self.video_page_size)

        if self.video_error_after is not None and cursor >= self.video_error_after:
            stream["status"] = "failed"
            return httpx.Response(
                200,
                json={
                    "stream_id": stream["stream_id"],
                    "source": "video",
                    "status": "failed",
                    "model": stream["model"],
                    "fps": stream["fps"],
                    "probe": stream.get("probe"),
                    "progress": {
                        "total_frames": len(all_frames),
                        "completed_frames": cursor,
                        "failed_frames": 1,
                    },
                    "frames": [],
                    "next_frames_cursor": None,
                    "error": {"code": "decode_failed", "message": "corrupt video stream"},
                },
            )

        if self.video_error_after is not None:
            available = all_frames[: self.video_error_after]
            page = available[cursor : cursor + limit]
            next_cursor: int | None = cursor + len(page)
            status = "running" if cursor < self.video_error_after else "failed"
            if len(page) == 0:
                status = "failed"
                next_cursor = None
            return httpx.Response(
                200,
                json={
                    "stream_id": stream["stream_id"],
                    "source": "video",
                    "status": status,
                    "model": stream["model"],
                    "fps": stream["fps"],
                    "probe": stream.get("probe"),
                    "progress": {
                        "total_frames": len(all_frames),
                        "completed_frames": cursor + len(page),
                        "failed_frames": 1 if status == "failed" else 0,
                    },
                    "frames": page,
                    "next_frames_cursor": next_cursor,
                    "error": (
                        {"code": "decode_failed", "message": "corrupt video stream"}
                        if status == "failed"
                        else None
                    ),
                },
            )

        ready_count = len(all_frames)
        if polls < self.video_poll_steps:
            ready_count = max(0, (len(all_frames) * polls) // self.video_poll_steps)
            status = "running"
        else:
            status = "done"
        stream["status"] = status
        available = all_frames[:ready_count]
        page = available[cursor : cursor + limit]
        has_more = cursor + len(page) < ready_count
        next_cursor = cursor + len(page) if has_more else None
        return httpx.Response(
            200,
            json={
                "stream_id": stream["stream_id"],
                "source": "video",
                "status": status,
                "model": stream["model"],
                "fps": stream["fps"],
                "probe": stream.get("probe"),
                "progress": {
                    "total_frames": len(all_frames),
                    "completed_frames": ready_count,
                    "failed_frames": 0,
                },
                "frames": page,
                "next_frames_cursor": next_cursor,
                "error": None,
            },
        )

    def _ask_video(self, video_id: str, body: dict[str, Any]) -> httpx.Response:
        video = self.videos.get(video_id)
        if video is None:
            return _error(404, "unknown_stream", f"unknown video {video_id}")
        t = float(body.get("t", 0.0))
        frames: list[dict[str, Any]] = video.get("video_frames") or []
        idx = max(0, min(len(frames) - 1, round(t * video["fps"]))) if frames else 0
        answer = self.answer(body, idx, t)
        return httpx.Response(
            200,
            json={
                "frame": idx,
                "t": t,
                "answer": answer,
                "usage": {"u": "av1"},
                "timing": {"server_ms": 25.0},
            },
        )

    def answer(self, watch: dict[str, Any], index: int, t: float) -> dict[str, Any]:
        kind = watch["type"]
        base: dict[str, Any] = {"type": kind, "t": t, "where": None, "conf": 0.6}
        if kind == "moment":
            base |= {"fired": False, "value": False, "instances": [], "t": round(t - 0.05, 6)}
        elif kind == "yes_no":
            base |= {"value": False, "probs": {"yes": 0.4, "no": 0.6}}
        elif kind == "choice":
            base |= {"value": watch["options"][0]}
        elif kind == "number":
            base |= {"value": 1.2}
        elif kind == "point":
            base |= {"where": {"point": [0.5, 0.5]}, "value": [0.5, 0.5]}
        elif kind == "box":
            base |= {
                "where": {"point": [0.5, 0.5], "box": [0.4, 0.4, 0.6, 0.6]},
                "value": [0.4, 0.4, 0.6, 0.6],
            }
        base |= self.script(watch, index, t)
        if kind == "moment":
            base["value"] = base["fired"]
        return base

    def _frame(
        self, stream_id: str, stream: dict[str, Any], request: httpx.Request
    ) -> httpx.Response:
        if "t" not in request.url.params:
            return _error(400, "bad_request", "query parameter t (seconds, increasing) is required")
        t = float(request.url.params["t"])
        if stream["last_t"] is not None and t <= stream["last_t"]:
            return _error(
                409, "time_not_increasing", f"frame time {t} is not after {stream['last_t']}"
            )
        if not request.content.startswith((b"\xff\xd8", b"\x89PNG")):
            return _error(400, "bad_request", "could not decode the image (JPEG or PNG)")
        index = stream["frames"]
        stream["frames"] += 1
        stream["last_t"] = t
        answers = [{"name": w["name"], **self.answer(w, index, t)} for w in stream["watches"]]
        if self.drop_stream_after is not None and stream["frames"] >= self.drop_stream_after:
            self.drop_stream_after = None
            del self.streams[stream_id]
        return httpx.Response(
            200,
            json={
                "frame": index,
                "t": t,
                "answers": answers,
                "usage": {"u": f"f1.{stream_id}.{index}"},
                "timing": {"server_ms": 12.0},
            },
        )

    def _ask(self, stream: dict[str, Any], body: dict[str, Any]) -> httpx.Response:
        if stream["frames"] == 0:
            return _error(409, "no_frames_yet", "ask needs at least one answered frame")
        if body.get("type") == "choice" and len(body.get("options") or []) < 2:
            return _error(400, "bad_request", "options must be 2 to 32 non-empty strings")
        answer = self.answer(body, stream["frames"] - 1, stream["last_t"])
        return httpx.Response(
            200,
            json={
                "frame": stream["frames"] - 1,
                "t": stream["last_t"],
                "answer": answer,
                "usage": {"u": "a1"},
                "timing": {"server_ms": 30.0},
            },
        )
