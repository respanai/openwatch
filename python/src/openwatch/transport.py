from __future__ import annotations

import asyncio
import contextlib
import math
import time
from collections.abc import Mapping
from urllib.parse import unquote, urlencode, urlsplit, urlunsplit

from ._websocket import (
    WebSocketConnection,
    WebSocketConnector,
)
from .errors import OpenWatchError
from .protocol import HTTP_RETRY_STATUSES as HTTP_RETRY_STATUSES
from .protocol import validate_server_message

# Canonical timeouts and limits per spec/protocol/state_machine.json
HTTP_REQUEST_TIMEOUT_S = 30.0
WS_CONNECT_TIMEOUT_S = 15.0
END_DRAIN_TIMEOUT_S = 5.0
ACK_INTERVAL_S = 1.0
DEFAULT_HOLD_SECONDS = 60.0

MAX_RESULT_QUEUE = 1024
MAX_EVENT_QUEUE = 1024
MAX_OUTBOUND_QUEUE = 1024

POST_CREATE_RETRY_STATUSES: frozenset[int] = frozenset({429, 503})


def build_ws_attach_url(
    ws_url: str, token: str, ack: int, image_base: int = 0, image_elapsed_ms: int = 0
) -> str:
    parts = urlsplit(ws_url)
    if parts.scheme not in ("ws", "wss"):
        raise OpenWatchError("invalid ws_url: expected ws:// or wss://", code="invalid_config")
    # Routing values may be opaque bytes. Decode only the names we replace.
    reserved = ("token", "ack", "image_base", "image_elapsed_ms")
    routing = [
        part
        for part in parts.query.split("&")
        if part and unquote(part.partition("=")[0]) not in reserved
    ]
    session = [("token", token), ("ack", str(ack))]
    if image_base:
        session.extend(
            [("image_base", str(image_base)), ("image_elapsed_ms", str(image_elapsed_ms))]
        )
    query = "&".join([*routing, urlencode(session)])
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))


async def connect_and_await_ack(
    connector: WebSocketConnector,
    url: str,
    kinds: Mapping[str, str],
    timeout_s: float,
    deadline: float = math.inf,
) -> tuple[WebSocketConnection, int]:
    """Return an acknowledged socket, closing it on any failed or cancelled attach."""
    async with asyncio.timeout(min(timeout_s, deadline - time.monotonic())):
        ws = await connector(url)
    try:
        async with asyncio.timeout(min(timeout_s, deadline - time.monotonic())):
            while True:
                kind, message = validate_server_message(await ws.recv(), kinds)
                if kind in ("ignored", "dropped"):
                    continue
                if kind == "ended":
                    raise OpenWatchError("stream ended before initial ack", code="closed")
                if kind != "ack":
                    raise OpenWatchError(
                        f"expected initial ack, got {kind!r}", code="protocol_error"
                    )
                return ws, int(message["seq"])
    except BaseException:
        with contextlib.suppress(Exception):
            async with asyncio.timeout(2):
                await ws.close()
        raise


class ReconnectController:
    """Short attachments without ACK progress share their original hold window."""

    def __init__(self, hold: float) -> None:
        self._hold = max(0.05, hold)
        self._attached: float | None = time.monotonic()
        self._deadline: float | None = None
        self._dropped_at: float | None = None
        self._client = self._server = 0

    def begin(self, client: int, server: int) -> float:
        if self._dropped_at is None:
            self._dropped_at = time.monotonic()
        if self._deadline is None or (
            self._attached is not None and self._dropped_at - self._attached >= self._hold
        ):
            self._deadline = self._dropped_at + self._hold
            self._delay = 0.2
            self._client, self._server = client, server
        self._attached = None
        return self._deadline

    def next_delay(self) -> float:
        delay = self._delay
        self._delay = min(2 * delay, 3.0)
        return delay

    def attached(self, server: int) -> None:
        self._attached = time.monotonic()
        self._dropped_at = None
        self.progress(self._client, server)

    def progress(self, client: int, server: int) -> None:
        if client > self._client or server > self._server:
            self._deadline = None
