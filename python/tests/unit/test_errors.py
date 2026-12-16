from __future__ import annotations

import pytest

from openwatch.client import (
    AuthenticationError,
    BadRequestError,
    EngineStartingError,
    NoFramesYetError,
    ServerError,
    Span03Error,
    StreamNotFoundError,
    TimeNotIncreasingError,
    TooManyStreamsError,
)
from openwatch.client.errors import error_from_response


def body(code: str, message: str = "m", **extra: object) -> dict[str, object]:
    return {"error": {"code": code, "message": message, **extra}}


@pytest.mark.parametrize(
    ("status", "code", "expected"),
    [
        (400, "bad_request", BadRequestError),
        (401, "unauthorized", AuthenticationError),
        (404, "unknown_stream", StreamNotFoundError),
        (409, "no_frames_yet", NoFramesYetError),
        (409, "time_not_increasing", TimeNotIncreasingError),
        (429, "too_many_streams", TooManyStreamsError),
        (503, "engine_starting", EngineStartingError),
        (500, "internal", ServerError),
        (418, "teapot", Span03Error),
    ],
)
def test_maps_status_and_code(status: int, code: str, expected: type[Span03Error]) -> None:
    err = error_from_response(status, body(code))
    assert type(err) is expected
    assert err.status == status
    assert err.code == code


def test_retry_after_from_body_then_header() -> None:
    assert error_from_response(503, body("engine_starting", retry_after=15)).retry_after == 15.0
    assert error_from_response(429, {}, {"retry-after": "3"}).retry_after == 3.0


def test_message_falls_back_to_body_or_status() -> None:
    assert "HTTP 502" in str(error_from_response(502, None))
    assert "gateway down" in str(error_from_response(502, "gateway down"))


def test_str_includes_status_and_code() -> None:
    assert (
        str(error_from_response(404, body("unknown_stream", "gone"))) == "[404 unknown_stream] gone"
    )
