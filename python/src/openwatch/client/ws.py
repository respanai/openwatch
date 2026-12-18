"""WebSocket connector and handshake errors."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any, Protocol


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
