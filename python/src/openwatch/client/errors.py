"""Typed errors for the Span-03 API.

Every non-2xx response becomes a :class:`Span03Error` subclass. The API's own
error code (``"unknown_stream"``, ``"time_not_increasing"``, ...) is kept on
:attr:`Span03Error.code`.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

__all__ = [
    "AuthenticationError",
    "BadRequestError",
    "ConflictError",
    "EngineStartingError",
    "ForbiddenError",
    "ModelBusyError",
    "NoFramesYetError",
    "ServerError",
    "Span03Error",
    "StreamNotFoundError",
    "TimeNotIncreasingError",
    "TooManyStreamsError",
    "TransportError",
    "error_from_response",
    "error_from_ws_close",
]


class Span03Error(Exception):
    """Base class for all errors raised by the Span-03 client."""

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        code: str | None = None,
        body: Any = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.code = code
        self.body = body
        self.retry_after = retry_after

    def __str__(self) -> str:
        prefix = " ".join(str(part) for part in (self.status, self.code) if part)
        return f"[{prefix}] {self.message}" if prefix else self.message


class BadRequestError(Span03Error):
    """400: malformed request, unknown model or watch type, unsupported fps, undecodable image."""


class AuthenticationError(Span03Error):
    """401: missing or invalid API key."""


class ForbiddenError(Span03Error):
    """403: key lacks ``proxy:access`` or active-stream retention permissions."""


class StreamNotFoundError(Span03Error):
    """404: unknown or closed stream. Streams close after 120 s without frames."""


class ConflictError(Span03Error):
    """409: the request conflicts with the stream's state."""


class NoFramesYetError(ConflictError):
    """409 ``no_frames_yet``: ``ask`` was called before any frame was answered."""


class TimeNotIncreasingError(ConflictError):
    """409 ``time_not_increasing``: frame times must strictly increase."""


class ModelBusyError(ConflictError):
    """409 ``model_busy``: the model cannot take a new stream right now. Retried on open."""


class TooManyStreamsError(Span03Error):
    """429: every stream slot on the server is in use."""


class EngineStartingError(Span03Error):
    """503 ``engine_starting``: the GPU scaled to zero and is starting."""


class ServerError(Span03Error):
    """Any other 5xx response."""


class TransportError(Span03Error):
    """No HTTP response was received (DNS, connect, read timeout)."""


_BY_CODE: dict[str, type[Span03Error]] = {
    "unauthorized": AuthenticationError,
    "forbidden": ForbiddenError,
    "unknown_stream": StreamNotFoundError,
    "not_found": StreamNotFoundError,
    "stream_closed": StreamNotFoundError,
    "no_frames_yet": NoFramesYetError,
    "time_not_increasing": TimeNotIncreasingError,
    "non_monotonic_time": TimeNotIncreasingError,
    "model_busy": ModelBusyError,
    "conflict": ConflictError,
    "engine_starting": EngineStartingError,
    "unavailable": EngineStartingError,
    "too_many_streams": TooManyStreamsError,
    "stream_limit": TooManyStreamsError,
    "gpu_bad_answer": ServerError,
}

_BY_STATUS: dict[int, type[Span03Error]] = {
    400: BadRequestError,
    401: AuthenticationError,
    403: ForbiddenError,
    404: StreamNotFoundError,
    409: ConflictError,
    429: TooManyStreamsError,
}


def _as_float(value: object) -> float | None:
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def _error_fields(body: object) -> Mapping[str, object]:
    """The ``error`` object of an API error body, or an empty mapping."""
    if not isinstance(body, Mapping):
        return {}
    err = cast("Mapping[str, object]", body).get("error")
    return cast("Mapping[str, object]", err) if isinstance(err, Mapping) else {}


def error_from_response(
    status: int, body: Any, headers: Mapping[str, str] | None = None
) -> Span03Error:
    """Build the matching error from an HTTP status and decoded body.

    The API's error body is ``{"error": {"code", "message", "retry_after"?}}``.
    """
    fields = _error_fields(body)
    raw_code, raw_message = fields.get("code"), fields.get("message")
    code = raw_code if isinstance(raw_code, str) else None
    message = raw_message if isinstance(raw_message, str) else ""
    retry_after = _as_float(fields.get("retry_after"))
    if retry_after is None and headers is not None:
        retry_after = _as_float(headers.get("retry-after"))
    if not message:
        message = str(cast("object", body))[:300] if body else f"HTTP {status}"

    cls = _BY_CODE.get(code or "") or _BY_STATUS.get(status)
    if cls is None:
        cls = ServerError if status >= 500 else Span03Error
    return cls(message, status=status, code=code, body=body, retry_after=retry_after)


def error_from_ws_close(code: int, reason: str = "") -> Span03Error:
    """Map a ``respan-v1`` / Span-03 WebSocket close code to a typed error."""
    retry_after: float | None = None
    if reason:
        for token in reason.replace(",", " ").split():
            if token.startswith("retry_after="):
                retry_after = _as_float(token.split("=", 1)[1])
            elif retry_after is None:
                parsed = _as_float(token)
                if parsed is not None:
                    retry_after = parsed
    msg = reason or f"WebSocket closed with code {code}"
    if code == 4001:
        return AuthenticationError(msg, status=401, code="unauthorized")
    if code in (1008, 1009):
        return BadRequestError(msg, status=400, code=f"ws_{code}")
    if code == 4004:
        return StreamNotFoundError(msg, status=404, code="unknown_stream")
    if code == 4008:
        return StreamNotFoundError(msg, status=408, code="idle_timeout")
    if code == 4010:
        return StreamNotFoundError(msg, status=410, code="state_lost")
    if code == 4011:
        return StreamNotFoundError(msg, status=410, code="max_duration")
    if code == 4029:
        return TooManyStreamsError(msg, status=429, code="stream_limit", retry_after=retry_after)
    if code == 4503:
        return EngineStartingError(msg, status=503, code="engine_starting", retry_after=retry_after)
    return TransportError(msg, code=f"ws_{code}")
