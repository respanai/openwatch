"""Unit tests for respan-v1 WebSocket framing, URL derivation, close codes and params."""

from __future__ import annotations

import base64
import json

import pytest

from openwatch.client import (
    FRAME_HEADER_SIZE,
    WS_SUBPROTOCOL,
    AuthenticationError,
    BadRequestError,
    EngineStartingError,
    ForbiddenError,
    ModelBusyError,
    RetryPolicy,
    StreamNotFoundError,
    TooManyStreamsError,
    TransportError,
    decode_frame_message,
    encode_frame_message,
    encode_respan_params,
    error_from_ws_close,
    sniff_image_type,
    ws_subprotocols,
    ws_url_for,
)
from openwatch.client._retry import RetryState
from openwatch.client.errors import error_from_response


def test_respan_v1_binary_header_matches_gateway_vectors() -> None:
    """Exact hex vectors from span-03-quickstart/README.md section 2."""
    png = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16

    frame0 = encode_frame_message(0, 0.0, png, "image/png")
    assert len(frame0[:FRAME_HEADER_SIZE]) == 20
    assert frame0[:FRAME_HEADER_SIZE].hex() == "0102000000000000000000000000000000000000"
    assert frame0[FRAME_HEADER_SIZE:] == png

    frame1 = encode_frame_message(1, 1 / 5, png, "image/png")
    assert frame1[:FRAME_HEADER_SIZE].hex() == "010200003fc999999999999a0000000000000001"
    header, out_img = decode_frame_message(frame1)
    assert header == {
        "version": 1,
        "codec": 2,
        "type": "image/png",
        "flags": 0,
        "t": 0.2,
        "client_seq": 1,
    }
    assert out_img == png


def test_binary_frame_supports_jpeg_and_webp() -> None:
    webp = b"RIFF\x1a\x00\x00\x00WEBPVP8L\x0e\x00\x00\x00\x2f\x00\x00\x00\x00"
    assert sniff_image_type(webp) == "image/webp"
    payload = encode_frame_message(7, 1.4, webp, "image/webp", flags=1)
    header, out = decode_frame_message(payload)
    assert header["codec"] == 3
    assert header["type"] == "image/webp"
    assert header["flags"] == 1
    assert header["client_seq"] == 7
    assert out == webp


def test_decode_frame_rejects_malformed() -> None:
    with pytest.raises(ValueError, match="shorter than 20-byte"):
        decode_frame_message(b"\x01\x02\x00")
    with pytest.raises(ValueError, match="unsupported frame header version"):
        decode_frame_message(b"\x02" + b"\x00" * 20)
    with pytest.raises(ValueError, match="empty image payload"):
        decode_frame_message(b"\x01\x01" + b"\x00" * 18)


def test_ws_url_derivation_and_subprotocol() -> None:
    assert WS_SUBPROTOCOL == "respan-v1"
    assert ws_subprotocols() == ["respan-v1"]
    assert ws_subprotocols("wt_abc") == ["respan-v1", "respan-auth.wt_abc"]
    assert (
        ws_url_for("https://gateway.respan.ai/", "docs_cam_01", model="mock-shelf")
        == "wss://gateway.respan.ai/v1/streams/docs_cam_01/ws?model=mock-shelf"
    )
    assert (
        ws_url_for("http://localhost:8000", "st_1", model="span-03")
        == "ws://localhost:8000/v1/streams/st_1/ws?model=span-03"
    )
    assert ws_url_for("http://localhost:8000", "st_1") == "ws://localhost:8000/v1/streams/st_1/ws"
    with pytest.raises(ValueError, match="cannot derive"):
        ws_url_for("/api/span03", "st_1")


def test_encode_respan_params() -> None:
    encoded = encode_respan_params({"session_identifier": "demo", "metadata": {"cam": 1}})
    assert json.loads(base64.b64decode(encoded)) == {
        "session_identifier": "demo",
        "metadata": {"cam": 1},
    }


def test_error_from_ws_close_and_http_codes() -> None:
    assert isinstance(error_from_ws_close(4001, "unauthorized"), AuthenticationError)
    assert isinstance(error_from_ws_close(1008, "policy"), BadRequestError)
    assert isinstance(error_from_ws_close(1009, "too_large"), BadRequestError)
    assert isinstance(error_from_ws_close(4004, "unknown"), StreamNotFoundError)
    assert isinstance(error_from_ws_close(4008, "idle"), StreamNotFoundError)
    assert isinstance(error_from_ws_close(4010, "state_lost"), StreamNotFoundError)
    assert isinstance(error_from_ws_close(4011, "max_duration"), StreamNotFoundError)

    busy = error_from_ws_close(4029, "retry_after=12")
    assert isinstance(busy, TooManyStreamsError)
    assert busy.retry_after == 12.0

    starting = error_from_ws_close(4503, "retry_after=15")
    assert isinstance(starting, EngineStartingError)
    assert starting.retry_after == 15.0

    assert isinstance(error_from_ws_close(1001, "draining"), TransportError)
    assert isinstance(error_from_ws_close(4009, "slow_consumer"), TransportError)

    assert isinstance(
        error_from_response(403, {"error": {"code": "forbidden", "message": "no access"}}),
        ForbiddenError,
    )
    assert isinstance(
        error_from_response(429, {"error": {"code": "stream_limit", "message": "limit"}}),
        TooManyStreamsError,
    )
    assert isinstance(
        error_from_response(503, {"error": {"code": "unavailable", "message": "busy"}}),
        EngineStartingError,
    )


def test_model_busy_is_mapped_and_retried_on_open() -> None:
    err = error_from_response(
        409, {"error": {"code": "model_busy", "message": "busy", "retry_after": 5}}
    )
    assert isinstance(err, ModelBusyError)
    state = RetryState(RetryPolicy(busy_timeout=60), idempotent=False, retry_busy=True)
    wait = state.on_error(err)
    assert wait.reason == "model_busy"
    assert wait.seconds == 5.0
