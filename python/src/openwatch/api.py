"""OpenWatch client names and configuration for the Respan streaming SDK."""

import os

import httpx
from respan.span03._websocket import WebSocketConnector
from respan.span03.api import DEFAULT_BASE_URL as DEFAULT_BASE_URL
from respan.span03.api import AsyncSpan, Span
from respan.span03.api import resolve_base_url as _resolve
from respan.span03.stream import Stream as Stream
from respan.span03.transport import HTTP_REQUEST_TIMEOUT_S, WS_CONNECT_TIMEOUT_S

__all__ = ["AsyncOpenWatch", "OpenWatch"]


def _override(explicit: str | None) -> str:
    return (explicit or "").strip() or os.getenv("OPENWATCH_BASE_URL", "").strip()


def resolve_base_url(explicit: str | None) -> str:
    return _resolve(_override(explicit))


class AsyncOpenWatch(AsyncSpan):
    """Respan async client with OpenWatch's environment variable precedence."""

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
        key = (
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
        super().__init__(
            key,
            base_url=_override(base_url) or None,
            timeout=timeout,
            ws_connect_timeout_s=ws_connect_timeout_s,
            max_http_retries=max_http_retries,
            http_client=http_client,
            ws_connect=ws_connect,
        )


class OpenWatch(Span, AsyncOpenWatch):
    """Add Respan's synchronous watch implementation to AsyncOpenWatch."""
