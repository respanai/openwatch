from __future__ import annotations

import asyncio
import contextlib
import math
import time
from collections.abc import Mapping
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from .client.ws import (
    WebSocketConnection,
    WebSocketConnector,
)
from .errors import OpenWatchError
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
EVENT_QUEUE_CAPACITY = MAX_EVENT_QUEUE

HTTP_RETRY_STATUSES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
POST_CREATE_RETRY_STATUSES: frozenset[int] = frozenset({429, 503})


def build_ws_attach_url(
    ws_url: str, token: str, ack: int, image_base: int = 0, image_elapsed_ms: int = 0
) -> str:
    parts = urlsplit(ws_url)
    if parts.scheme not in ("ws", "wss"):
        raise OpenWatchError(f"invalid ws_url {ws_url!r}", code="invalid_config")
    # PY2: replace any existing token/ack query params rather than duplicating them.
    existing = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if k not in ("token", "ack", "image_base", "image_elapsed_ms")
    ]
    query = [*existing, ("token", token), ("ack", str(ack))]
    if image_base:
        query.extend([("image_base", str(image_base)), ("image_elapsed_ms", str(image_elapsed_ms))])
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


async def connect_and_await_ack(
    connector: WebSocketConnector,
    url: str,
    kinds: Mapping[str, str],
    timeout_s: float,
    deadline: float = math.inf,
) -> tuple[WebSocketConnection, int]:
    """Return an acknowledged socket, closing it on any failed or cancelled attach."""
    async with asyncio.timeout(min(timeout_s, deadline - time.monotonic())):
        ws = await connector(url, {}, [])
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
            await ws.close()
        raise
