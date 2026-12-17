"""WebSocket framing, URL building, and connection protocol for Span-03 (``respan-v1``)."""

from __future__ import annotations

import base64
import json
import math
import struct
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Literal, Protocol
from urllib.parse import quote, urlencode

__all__ = [
    "FRAME_HEADER_SIZE",
    "FRAME_VERSION",
    "MAX_FRAME_BYTES",
    "WS_AUTH_SUBPROTOCOL_PREFIX",
    "WS_SUBPROTOCOL",
    "Codec",
    "WebSocketClosed",
    "WebSocketConnection",
    "WebSocketConnector",
    "codec_for_content_type",
    "content_type_for_codec",
    "decode_frame_message",
    "default_ws_connect",
    "encode_frame_message",
    "encode_respan_params",
    "ws_subprotocols",
    "ws_url_for",
]

WS_SUBPROTOCOL = "respan-v1"
WS_AUTH_SUBPROTOCOL_PREFIX = "respan-auth."
FRAME_VERSION = 1
FRAME_HEADER = struct.Struct(">BBHdQ")
FRAME_HEADER_SIZE = FRAME_HEADER.size  # 20 bytes
MAX_FRAME_BYTES = 16 * 1024 * 1024  # 16 MiB excluding header

Codec = Literal[1, 2, 3]  # 1=JPEG, 2=PNG, 3=WebP

_CONTENT_TYPE_TO_CODEC: dict[str, Codec] = {
    "image/jpeg": 1,
    "image/png": 2,
    "image/webp": 3,
}
_CODEC_TO_CONTENT_TYPE: dict[int, str] = {
    1: "image/jpeg",
    2: "image/png",
    3: "image/webp",
}


class WebSocketClosed(Exception):
    """Raised by :meth:`WebSocketConnection.recv` once the socket closes."""

    def __init__(
        self,
        code: int = 1000,
        reason: str = "",
        *,
        http_status: int | None = None,
    ) -> None:
        super().__init__(reason or f"WebSocket closed ({code})")
        self.code = code
        self.reason = reason
        self.http_status = http_status


class WebSocketConnection(Protocol):
    """Minimal async WebSocket interface implemented by real clients and in-process fakes."""

    async def send_bytes(self, data: bytes) -> None: ...

    async def send_text(self, data: str) -> None: ...

    async def recv(self) -> str | bytes: ...

    async def close(self, code: int = 1000, reason: str = "") -> None: ...


WebSocketConnector = Callable[
    [str, Mapping[str, str], Sequence[str]], Awaitable[WebSocketConnection]
]


def codec_for_content_type(content_type: str) -> Codec:
    """Map an image MIME type to the ``respan-v1`` binary frame codec ID."""
    codec = _CONTENT_TYPE_TO_CODEC.get(content_type.lower())
    if codec is None:
        raise ValueError(f"unsupported frame content type {content_type!r}; use JPEG, PNG or WebP")
    return codec


def content_type_for_codec(codec: int) -> str:
    """Map a ``respan-v1`` binary frame codec ID back to its MIME type."""
    ctype = _CODEC_TO_CONTENT_TYPE.get(codec)
    if ctype is None:
        raise ValueError(f"unknown frame codec {codec!r}; expected 1 (JPEG), 2 (PNG) or 3 (WebP)")
    return ctype


def encode_respan_params(params: Mapping[str, Any]) -> str:
    """Encode ``X-Data-Respan-Params`` as standard Base64 of UTF-8 JSON."""
    raw = json.dumps(dict(params), separators=(",", ":")).encode("utf-8")
    return base64.b64encode(raw).decode("ascii")


def ws_subprotocols(token: str | None = None) -> list[str]:
    """Return WebSocket subprotocols for ``respan-v1`` (+ ``respan-auth.<ws_token>`` when set)."""
    if token:
        return [WS_SUBPROTOCOL, f"{WS_AUTH_SUBPROTOCOL_PREFIX}{token}"]
    return [WS_SUBPROTOCOL]


def ws_url_for(
    base_url: str,
    stream_id: str,
    *,
    model: str | None = None,
) -> str:
    """Convert an HTTP(S) base URL to the ``respan-v1`` WebSocket URL for a stream.

    Note: per the Span-03 API contract, ``ws_token`` is never placed in URLs; pass it
    via the ``respan-auth.<ws_token>`` WebSocket subprotocol (:func:`ws_subprotocols`).
    """
    root = base_url.rstrip("/")
    if root.startswith("https://"):
        ws_root = "wss://" + root.removeprefix("https://")
    elif root.startswith("http://"):
        ws_root = "ws://" + root.removeprefix("http://")
    elif root.startswith(("wss://", "ws://")):
        ws_root = root
    else:
        raise ValueError(f"cannot derive WebSocket URL from {base_url!r}")
    url = f"{ws_root}/v1/streams/{quote(stream_id, safe='')}/ws"
    if model:
        url = f"{url}?{urlencode({'model': model})}"
    return url


def encode_frame_message(
    client_seq: int,
    t: float,
    image: bytes,
    content_type: str = "image/jpeg",
    *,
    flags: int = 0,
) -> bytes:
    """Pack a ``respan-v1`` binary frame: 20-byte big-endian ``>BBHdQ`` header + image bytes."""
    if client_seq < 0:
        raise ValueError(f"client_seq must be >= 0, got {client_seq}")
    if not math.isfinite(t) or t < 0:
        raise ValueError(f"frame time t must be finite and >= 0, got {t}")
    if not image:
        raise ValueError("frame image payload must not be empty")
    if len(image) > MAX_FRAME_BYTES:
        raise ValueError(f"frame image payload exceeds {MAX_FRAME_BYTES} bytes")
    codec = codec_for_content_type(content_type)
    header = FRAME_HEADER.pack(FRAME_VERSION, codec, flags & 0xFFFF, float(t), int(client_seq))
    return header + image


def decode_frame_message(payload: bytes) -> tuple[dict[str, Any], bytes]:
    """Unpack a ``respan-v1`` 20-byte binary frame into ``(header_dict, image_bytes)``."""
    if len(payload) < FRAME_HEADER_SIZE:
        raise ValueError(f"binary frame shorter than {FRAME_HEADER_SIZE}-byte header")
    version, codec, flags, t, client_seq = FRAME_HEADER.unpack(payload[:FRAME_HEADER_SIZE])
    if version != FRAME_VERSION:
        raise ValueError(f"unsupported frame header version {version}; expected {FRAME_VERSION}")
    image = payload[FRAME_HEADER_SIZE:]
    if not image:
        raise ValueError("binary frame has empty image payload")
    header: dict[str, Any] = {
        "version": version,
        "codec": codec,
        "type": content_type_for_codec(codec),
        "flags": flags,
        "t": t,
        "client_seq": client_seq,
    }
    return header, image


def _ws_closed_from_exc(exc: Exception) -> WebSocketClosed:
    """Translate library-specific WebSocket errors into :class:`WebSocketClosed`."""
    if isinstance(exc, WebSocketClosed):
        return exc
    rcvd = getattr(exc, "rcvd", None)
    if rcvd is not None:
        return WebSocketClosed(int(rcvd.code), str(rcvd.reason))
    code = getattr(exc, "code", None)
    if isinstance(code, int):
        return WebSocketClosed(code, str(getattr(exc, "reason", "")))
    return WebSocketClosed(1006, str(exc))


def _ws_closed_from_handshake_exc(exc: Exception) -> WebSocketClosed | None:
    """Translate HTTP upgrade rejections (``InvalidStatus`` / ``WSServerHandshakeError``)."""
    status: int | None = None
    headers: Any = None
    response = getattr(exc, "response", None)
    resp_status = getattr(response, "status_code", None) if response is not None else None
    exc_status = getattr(exc, "status", None)
    if isinstance(resp_status, int):
        status = resp_status
        headers = getattr(response, "headers", None)
    elif isinstance(exc_status, int):
        status = exc_status
        headers = getattr(exc, "headers", None)
    if status is None:
        return None
    retry_after = ""
    if headers is not None:
        raw_ra = headers.get("retry-after") or headers.get("Retry-After")
        if raw_ra:
            retry_after = f" retry_after={raw_ra}"
    reason = f"HTTP {status}{retry_after}"
    if status == 401:
        return WebSocketClosed(4001, reason, http_status=status)
    if status == 402:
        return WebSocketClosed(4402, reason, http_status=status)
    if status == 404:
        return WebSocketClosed(4004, reason, http_status=status)
    if status == 409:
        return WebSocketClosed(4009, reason, http_status=status)
    if status == 429:
        return WebSocketClosed(4029, reason, http_status=status)
    if status == 503:
        return WebSocketClosed(4503, reason, http_status=status)
    if status in (400, 403):
        return WebSocketClosed(1008, reason, http_status=status)
    if status >= 500:
        return WebSocketClosed(1011, reason, http_status=status)
    return WebSocketClosed(1008, reason, http_status=status)


class _AiohttpWebSocketAdapter:
    """Wraps an ``aiohttp.ClientWebSocketResponse`` + session as a :class:`WebSocketConnection`."""

    def __init__(self, session: Any, ws: Any) -> None:
        self._session = session
        self._ws = ws

    async def send_bytes(self, data: bytes) -> None:
        try:
            await self._ws.send_bytes(data)
        except Exception as exc:
            raise _ws_closed_from_exc(exc) from exc

    async def send_text(self, data: str) -> None:
        try:
            await self._ws.send_str(data)
        except Exception as exc:
            raise _ws_closed_from_exc(exc) from exc

    async def recv(self) -> str | bytes:
        import aiohttp

        try:
            msg = await self._ws.receive()
        except Exception as exc:
            raise _ws_closed_from_exc(exc) from exc
        if msg.type == aiohttp.WSMsgType.TEXT:
            return str(msg.data)
        if msg.type == aiohttp.WSMsgType.BINARY:
            return bytes(msg.data)
        if msg.type in (
            aiohttp.WSMsgType.CLOSE,
            aiohttp.WSMsgType.CLOSING,
            aiohttp.WSMsgType.CLOSED,
        ):
            code = self._ws.close_code or (msg.data if isinstance(msg.data, int) else 1006)
            reason = str(msg.extra) if getattr(msg, "extra", None) else ""
            raise WebSocketClosed(int(code), reason)
        if msg.type == aiohttp.WSMsgType.ERROR:
            raise WebSocketClosed(1006, str(self._ws.exception() or "websocket error"))
        raise WebSocketClosed(1006, f"unexpected message type {msg.type!r}")

    async def close(self, code: int = 1000, reason: str = "") -> None:
        try:
            await self._ws.close(code=code, message=reason.encode("utf-8"))
        finally:
            await self._session.close()


class _WebsocketsAdapter:
    """Wraps a ``websockets`` asyncio client connection as a :class:`WebSocketConnection`."""

    def __init__(self, ws: Any) -> None:
        self._ws = ws

    async def send_bytes(self, data: bytes) -> None:
        try:
            await self._ws.send(data)
        except Exception as exc:
            raise _ws_closed_from_exc(exc) from exc

    async def send_text(self, data: str) -> None:
        try:
            await self._ws.send(data)
        except Exception as exc:
            raise _ws_closed_from_exc(exc) from exc

    async def recv(self) -> str | bytes:
        try:
            msg = await self._ws.recv()
        except Exception as exc:
            raise _ws_closed_from_exc(exc) from exc
        if isinstance(msg, bytes | bytearray):
            return bytes(msg)
        return str(msg)

    async def close(self, code: int = 1000, reason: str = "") -> None:
        await self._ws.close(code=code, reason=reason)


async def default_ws_connect(
    url: str, headers: Mapping[str, str], subprotocols: Sequence[str]
) -> WebSocketConnection:
    """Connect using ``websockets`` if installed, else ``aiohttp``."""
    try:
        ws_client: Any = __import__("websockets.asyncio.client", fromlist=["connect"])
    except ImportError:
        ws_client = None

    if ws_client is not None:
        try:
            conn: Any = await ws_client.connect(
                url,
                additional_headers=dict(headers),
                subprotocols=list(subprotocols) or None,
                compression=None,
                ping_interval=15.0,
            )
        except Exception as exc:
            closed = _ws_closed_from_handshake_exc(exc)
            if closed is not None:
                raise closed from exc
            raise
        if subprotocols and getattr(conn, "subprotocol", None) not in subprotocols:
            await conn.close(1002, "missing_subprotocol")
            raise WebSocketClosed(1002, f"server did not select subprotocol {subprotocols[0]!r}")
        return _WebsocketsAdapter(conn)

    try:
        import aiohttp
    except ImportError as exc:
        raise ImportError(
            "WebSocket streaming requires either 'websockets' or 'aiohttp' to be installed"
        ) from exc

    session = aiohttp.ClientSession()
    try:
        ws = await session.ws_connect(
            url,
            headers=dict(headers),
            protocols=list(subprotocols),
            compress=0,
            heartbeat=15.0,
        )
    except Exception as exc:
        await session.close()
        closed = _ws_closed_from_handshake_exc(exc)
        if closed is not None:
            raise closed from exc
        raise
    return _AiohttpWebSocketAdapter(session, ws)
