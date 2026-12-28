"""Integration tests for the pure Python Span-03 v2 client.

Covers VP9 header parsing & framing, GStreamer source settings, FFmpeg VP9 encoding,
the pure Python 8-filter :class:`FilterEngine`, and live async HTTP + WebSocket
streaming against an in-process ``aiohttp.web`` mock server (normal VP9 flow,
filter events/values/timeline, ``send_image``, reconnect replay without duplicates,
and fail-fast on non-retryable close codes + persistent ``hold_seconds`` deadline).
"""

from __future__ import annotations

import asyncio
import json
import shutil
import struct
import subprocess
import sys
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pytest
from aiohttp import WSMsgType, web
from PIL import Image

from fakes.vp9 import decode_frame, synthetic_vp9_delta, synthetic_vp9_keyframe
from openwatch import Vp9FrameEncoder
from openwatch.api import OpenWatch
from openwatch.errors import OpenWatchError
from openwatch.events import CountChanged, EventFired, StateEnded, StateStarted
from openwatch.filters import FilterEngine
from openwatch.media import Vp9Source, encode_video_to_vp9_frames
from openwatch.vp9 import encode_frame, is_vp9_keyframe, parse_vp9_header


@dataclass
class MockServerState:
    """Configurable in-process mock Span-03 v2 controller."""

    drop_once_after_seq: int = -1
    reconnect_ack_seq: int = 0
    reconnect_delay_s: float = 0.0
    close_code_on_seq: dict[int, int] = field(default_factory=dict)
    third_frame_acks: int = 0
    third_frame_notices: int = 0
    close_code_on_reconnect: int | None = None
    always_drop_with: int | None = None
    hold_seconds: float = 60.0
    image_mode: bool = False
    waiting_for_ack: asyncio.Event | None = None
    close_code_on_end: int | None = None
    image_bases: list[str | None] = field(default_factory=list)

    ws_connections: int = 0
    dropped_once: bool = False
    received_seqs_by_conn: list[list[int]] = field(default_factory=list)
    received_images: list[bytes] = field(default_factory=list)
    received_client_acks: list[int] = field(default_factory=list)
    deleted_streams: list[str] = field(default_factory=list)
    third_frame: asyncio.Event = field(default_factory=asyncio.Event)
    last_seq_in: int = -1
    last_result_out: int = -1
    drop_event: asyncio.Event = field(default_factory=asyncio.Event)
    reattach_event: asyncio.Event = field(default_factory=asyncio.Event)
    resume_reconnect_event: asyncio.Event | None = None
    streams: dict[str, dict[str, Any]] = field(default_factory=dict)


@asynccontextmanager
async def run_mock_v2_server(
    state: MockServerState,
) -> AsyncGenerator[str, None]:
    """Start an in-process ``aiohttp.web`` HTTP + WebSocket v2 server on ``127.0.0.1:0``."""
    base_url_holder: list[str] = []

    async def create_stream(request: web.Request) -> web.Response:
        body = await request.json()
        stream_id = f"str_mock_{len(state.streams) + 1}"
        state.streams[stream_id] = dict(body)
        ws_base = base_url_holder[0].replace("http://", "ws://", 1)
        return web.json_response(
            {
                "id": stream_id,
                "ws_url": f"{ws_base}/v1/streams/{stream_id}/ws",
                "token": "tok_mock_secret",
                "hold_seconds": state.hold_seconds,
            },
            status=201,
        )

    async def get_stream(request: web.Request) -> web.Response:
        sid = request.match_info["stream_id"]
        if sid not in state.streams:
            return web.json_response({"error": "not_found", "message": "unknown"}, status=404)
        return web.json_response(
            {
                "id": sid,
                "status": "live",
                "last_seq_in": state.last_seq_in if state.last_seq_in >= 0 else None,
                "last_result_out": state.last_result_out if state.last_result_out >= 0 else None,
                "delay_ms": 5.0,
                "elapsed_s": 1.0,
            }
        )

    async def delete_stream(request: web.Request) -> web.Response:
        sid = request.match_info["stream_id"]
        state.deleted_streams.append(sid)
        state.streams.pop(sid, None)
        return web.Response(status=204)

    async def stream_ws(request: web.Request) -> web.WebSocketResponse:
        sid = request.match_info["stream_id"]
        ws = web.WebSocketResponse()
        await ws.prepare(request)

        conn_idx = state.ws_connections
        state.ws_connections += 1
        conn_seqs: list[int] = []
        state.received_seqs_by_conn.append(conn_seqs)

        if conn_idx == 0:
            if state.waiting_for_ack is not None:
                state.waiting_for_ack.set()
                await ws.receive()
                return ws
            await ws.send_json({"type": "ack", "seq": 0})
            if state.always_drop_with is not None:
                await ws.close(code=state.always_drop_with, message=b"simulated permanent drop")
                return ws
        else:
            if state.always_drop_with is not None:
                await ws.close(code=state.always_drop_with, message=b"simulated permanent drop")
                return ws
            state.reattach_event.set()
            if state.resume_reconnect_event is not None:
                await state.resume_reconnect_event.wait()
            if state.reconnect_delay_s > 0:
                await asyncio.sleep(state.reconnect_delay_s)
            if state.close_code_on_reconnect is not None:
                await ws.close(
                    code=state.close_code_on_reconnect,
                    message=b"simulated reconnect close",
                )
                return ws
            await ws.send_json({"type": "ack", "seq": state.reconnect_ack_seq})

        questions = state.streams.get(sid, {}).get("questions", [])
        state.image_bases.append(request.query.get("image_base"))
        image_seq = int(request.query.get("image_base", "0"))

        async for msg in ws:
            if msg.type == WSMsgType.TEXT:
                data = json.loads(msg.data)
                mtype = data.get("type")
                if mtype == "ack":
                    state.received_client_acks.append(int(data.get("seq", 0)))
                elif mtype == "end":
                    if state.close_code_on_end is not None:
                        await ws.close(code=state.close_code_on_end, message=b"failed to flush")
                        break
                    await ws.send_json({"type": "ended", "reason": "client_end", "duration_s": 1.0})
                    await ws.close(code=1000, message=b"done")
                    break
            elif msg.type == WSMsgType.BINARY:
                raw = bytes(msg.data)
                if state.image_mode:
                    state.received_images.append(raw)
                    seq = image_seq
                    image_seq += 1
                else:
                    seq, _t_ms, _vp9 = decode_frame(raw)
                conn_seqs.append(seq)
                state.last_seq_in = max(state.last_seq_in, seq)
                if seq == 2:
                    for _ in range(state.third_frame_acks):
                        await ws.send_json({"type": "ack", "seq": 0})
                    for _ in range(state.third_frame_notices):
                        await ws.send_json({"type": "dropped", "reason": "busy", "count": 1})
                    state.third_frame.set()

                if seq in state.close_code_on_seq:
                    if state.third_frame_acks or state.third_frame_notices:
                        # Let a receiver under pressure reach its high-water mark before close.
                        await asyncio.sleep(0.08)
                    code = state.close_code_on_seq[seq]
                    await ws.close(code=code, message=f"forced close {code}".encode())
                    break

                if (
                    state.drop_once_after_seq >= 0
                    and not state.dropped_once
                    and seq == state.drop_once_after_seq
                ):
                    state.dropped_once = True
                    state.drop_event.set()
                    await ws.close(code=1011, message=b"simulated worker failover")
                    break

                answers: list[dict[str, Any]] = []
                for q in questions:
                    qid = q["id"]
                    qtype = q["type"]
                    if qtype == "yes_no":
                        answers.append(
                            {
                                "question": qid,
                                "value": {"yes_no": seq >= 1},
                                "confidence": 0.95,
                                "heatmap": None,
                            }
                        )
                    elif qtype == "moment":
                        answers.append(
                            {
                                "question": qid,
                                "value": {"moment": seq == 1},
                                "confidence": 0.92,
                                "heatmap": None,
                            }
                        )
                    elif qtype == "count":
                        answers.append(
                            {
                                "question": qid,
                                "value": {"count": float(seq + 1)},
                                "confidence": 0.9,
                                "heatmap": None,
                            }
                        )
                    elif isinstance(qtype, dict) and "points" in qtype:
                        answers.append(
                            {
                                "question": qid,
                                "value": {"points": [{"x": 0.5, "y": 0.4, "score": 0.91}]},
                                "confidence": 0.91,
                                "heatmap": {"w": 2, "h": 2, "cells": "AAAA"},
                            }
                        )

                state.last_result_out = max(state.last_result_out, seq)
                await ws.send_json(
                    {
                        "type": "result",
                        "seq": seq,
                        "answers": answers,
                        "error": None,
                        "latency_ms": 6.5,
                    }
                )
        return ws

    app = web.Application()
    app.router.add_post("/v1/streams", create_stream)
    app.router.add_get("/v1/streams/{stream_id}", get_stream)
    app.router.add_delete("/v1/streams/{stream_id}", delete_stream)
    app.router.add_get("/v1/streams/{stream_id}/ws", stream_ws)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None  # type: ignore[attr-defined]
    sockets = site._server.sockets  # type: ignore[attr-defined]
    port = int(sockets[0].getsockname()[1])
    base_url = f"http://127.0.0.1:{port}"
    base_url_holder.append(base_url)
    try:
        yield base_url
    finally:
        await runner.cleanup()


def test_gstreamer_rtsp_source() -> None:
    src = Vp9Source("rtsp://cam.local/stream1", fps=5, res=640, backend="gstreamer")
    assert src.backend == "gstreamer"
    assert src.keyint == 10


def test_vp9_header_and_v2_framing() -> None:
    kf = synthetic_vp9_keyframe(1280, 720)
    info = parse_vp9_header(kf)
    assert info.is_keyframe is True
    assert info.width == 1280
    assert info.height == 720
    assert is_vp9_keyframe(kf) is True

    delta = synthetic_vp9_delta()
    d_info = parse_vp9_header(delta)
    assert d_info.is_keyframe is False
    assert is_vp9_keyframe(delta) is False

    wire = encode_frame(42, kf)
    seq, _t_ms, payload = decode_frame(wire)
    assert seq == 42
    assert payload == kf


@pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="ffmpeg not installed")
def test_ffmpeg_libvpx_vp9_encoder_parsed_in_pure_python() -> None:
    frames = encode_video_to_vp9_frames(
        ["-f", "lavfi", "-i", "testsrc=size=64x64:rate=5", "-t", "1"],
        fps=5,
        res=64,
        keyint=5,
    )
    assert len(frames) >= 3
    first = parse_vp9_header(frames[0])
    assert first.is_keyframe is True
    assert first.width == 64
    assert first.height == 64
    second = parse_vp9_header(frames[1])
    assert second.is_keyframe is False


@pytest.mark.skipif(shutil.which("ffmpeg") is None, reason="ffmpeg not installed")
async def test_vp9_encoder_sends_one_packet_per_image_and_preserves_colors() -> None:
    state = MockServerState()
    # Cropped BGR (non-contiguous), RGB, BGRA and Pillow all represent red.
    bgr = np.zeros((64, 100, 3), dtype=np.uint8)
    bgr[:, :, 2] = 255
    crop = bgr[:, 2:98]
    bgra = np.zeros((64, 96, 4), dtype=np.uint8)
    bgra[:, :, 2:] = 255
    images = [
        (crop, True),
        (crop[:, :, ::-1].copy(), False),
        (bgra, True),
        (Image.new("RGBA", (96, 64), "red"), True),
    ]
    frames: list[bytes] = []
    async with (
        run_mock_v2_server(state) as base_url,
        OpenWatch(api_key="test-key", base_url=base_url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "Is the door open?", "type": "yes_no"}]
        ) as stream,
        Vp9FrameEncoder(fps=5, keyint=3) as encoder,
    ):
        for seq, (image, use_bgr) in enumerate(images):
            # No second input or EOF should be needed to flush this frame.
            frame = await encoder.encode(image, bgr=use_bgr)
            info = parse_vp9_header(frame)
            assert info.profile == 0
            assert info.is_keyframe == (seq % 3 == 0)
            if info.is_keyframe:
                assert (info.width, info.height) == (96, 64)
            frames.append(frame)
            assert await stream.send_vp9(frame) == seq
            result = await stream.receive(wait_s=2)
            assert result is not None
            assert result["seq"] == seq
            if seq == 0:
                with pytest.raises(ValueError, match="dimensions changed"):
                    await encoder.encode(bgr)
    assert state.received_seqs_by_conn == [[0, 1, 2, 3]]
    await encoder.aclose()
    with pytest.raises(OpenWatchError, match="closed"):
        await encoder.encode(crop)

    # Rewrap for an independent decode. A swapped RGB/BGR channel still has a
    # valid VP9 header, so checking just the header would miss this regression.
    ivf = struct.pack("<4sHH4sHHIIII", b"DKIF", 0, 32, b"VP90", 96, 64, 5, 1, len(frames), 0)
    ivf += b"".join(struct.pack("<IQ", len(frame), i) + frame for i, frame in enumerate(frames))
    decoded = await asyncio.to_thread(
        subprocess.check_output,
        [
            "ffmpeg",
            "-loglevel",
            "error",
            "-f",
            "ivf",
            "-i",
            "pipe:0",
            "-pix_fmt",
            "rgb24",
            "-f",
            "rawvideo",
            "pipe:1",
        ],
        input=ivf,
        timeout=10,
    )
    pixels = np.frombuffer(decoded, dtype=np.uint8).reshape(4, 64, 96, 3)
    assert pixels[:, :, :, 0].min() > 220
    assert pixels[:, :, :, 1:].max() < 30


async def test_vp9_encoder_validates_input_before_launch() -> None:
    with pytest.raises(ValueError, match="fps"):
        Vp9FrameEncoder(fps=0)
    with pytest.raises(ValueError, match="keyint"):
        Vp9FrameEncoder(keyint=0)
    with pytest.raises(ValueError, match="timeout_s"):
        Vp9FrameEncoder(timeout_s=float("nan"))
    async with Vp9FrameEncoder(ffmpeg_bin="openwatch-no-such-ffmpeg") as encoder:
        for image in (np.zeros((24, 24, 3)), np.zeros((24, 24), dtype=np.uint8), b"jpeg"):
            with pytest.raises(ValueError, match="uint8"):
                await encoder.encode(image)
        with pytest.raises(OpenWatchError, match="Install FFmpeg") as exc:
            await encoder.encode(Image.new("RGB", (32, 32)))
        assert exc.value.code == "encode_failed"


@pytest.mark.parametrize(
    ("output", "message"),
    [
        (b"truncated", "ended unexpectedly"),
        (b"DKIF" + bytes(28), "expected VP9 IVF"),
        (b"DKIF\0\0 \0VP90" + bytes(20) + struct.pack("<IQ", 2**32 - 1, 0), "packet size"),
        (b"DKIF\0\0 \0VP90" + bytes(20) + struct.pack("<IQ", 20, 0) + b"x", "ended unexpectedly"),
    ],
)
async def test_vp9_encoder_rejects_bad_output(
    monkeypatch: pytest.MonkeyPatch, output: bytes, message: str
) -> None:
    start = asyncio.create_subprocess_exec

    async def fake_ffmpeg(*args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        code = f"import sys; sys.stdin.buffer.read(3072); sys.stdout.buffer.write({output!r})"
        return await start(sys.executable, "-c", code, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_ffmpeg)
    async with Vp9FrameEncoder() as encoder:
        with pytest.raises(OpenWatchError, match=message):
            await encoder.encode(Image.new("RGB", (32, 32)))
        with pytest.raises(OpenWatchError, match="closed"):
            await encoder.encode(Image.new("RGB", (32, 32)))


@pytest.mark.parametrize("cancel", [False, True])
async def test_vp9_encoder_reaps_stalled_process(
    monkeypatch: pytest.MonkeyPatch, cancel: bool
) -> None:
    start = asyncio.create_subprocess_exec
    ready: asyncio.Future[asyncio.subprocess.Process] = asyncio.get_running_loop().create_future()

    async def fake_ffmpeg(*args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        proc = await start(sys.executable, "-c", "import time; time.sleep(30)", **kwargs)
        ready.set_result(proc)
        return proc

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_ffmpeg)
    async with Vp9FrameEncoder(timeout_s=5 if cancel else 0.1) as encoder:
        task = asyncio.create_task(encoder.encode(Image.new("RGB", (320, 240))))
        proc = await asyncio.wait_for(ready, 5)
        if cancel:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            with pytest.raises(OpenWatchError, match="timed out"):
                await task
        assert proc.returncode is not None


def test_pure_python_filter_engine_all_signals() -> None:
    questions: list[dict[str, Any]] = [
        {"id": "door", "text": "is the door open?", "type": "yes_no"},
        {"id": "spill", "text": "did a spill happen?", "type": "moment"},
        {"id": "people", "text": "how many people?", "type": "count"},
        {"id": "hands", "text": "where are the hands?", "type": {"points": {"heatmap": True}}},
    ]
    filters: dict[str, Any] = {
        "door": {"debounce": 0.4},
        "spill": {"throttle": 1.0},
        "people": {"window": 1.0, "deadband": 0.5, "integer": True},
        "hands": {"min_conf": 0.5},
    }
    engine = FilterEngine(questions, filters)

    ev0 = engine.process_result(
        {
            "seq": 0,
            "t": 0.0,
            "answers": [
                {"question": "door", "value": {"yes_no": False}, "confidence": 0.9},
                {"question": "people", "value": {"count": 2.0}, "confidence": 0.9},
                {
                    "question": "hands",
                    "value": {"points": [{"x": 0.25, "y": 0.75, "score": 0.9}]},
                    "confidence": 0.9,
                },
            ],
        }
    )
    assert len(ev0) == 1
    assert isinstance(ev0[0], CountChanged)
    assert ev0[0].value == 2.0
    assert engine.values["hands"] == [{"x": 0.25, "y": 0.75, "score": 0.9}]

    ev1 = engine.process_result(
        {
            "seq": 1,
            "t": 0.2,
            "answers": [
                {"question": "door", "value": {"yes_no": True}, "confidence": 0.94},
                {"question": "spill", "value": {"moment": True}, "confidence": 0.92},
            ],
        }
    )
    assert len(ev1) == 1
    assert isinstance(ev1[0], EventFired)
    assert ev1[0].name == "spill"

    # Second spill within 1.0s throttle window must be suppressed.
    ev_throttled = engine.process_result(
        {
            "seq": 2,
            "t": 0.6,
            "answers": [
                {"question": "door", "value": {"yes_no": True}, "confidence": 0.95},
                {"question": "spill", "value": {"moment": True}, "confidence": 0.99},
            ],
        }
    )
    assert len(ev_throttled) == 1
    assert isinstance(ev_throttled[0], StateStarted)
    assert ev_throttled[0].name == "door"
    assert engine.values["door"] is True
    assert engine.values["spill"] == pytest.approx(0.6)
    assert "door began" in engine.timeline_text()

    closed = engine.finish("stream_ended")
    assert len(closed) == 1
    assert isinstance(closed[0], StateEnded)
    assert closed[0].reason == "stream_ended"


@pytest.mark.asyncio
async def test_v2_client_normal_vp9_stream_events_values_and_timeline() -> None:
    state = MockServerState()
    async with run_mock_v2_server(state) as base_url:
        kf = synthetic_vp9_keyframe(640, 360)
        delta = synthetic_vp9_delta()

        config: dict[str, Any] = {
            "model": "span-03",
            "res": 640,
            "questions": [
                {"id": "door", "text": "is the door open?", "type": "yes_no"},
                {"id": "spill", "text": "did a spill happen?", "type": "moment"},
                {
                    "id": "hands",
                    "text": "where are the hands?",
                    "type": {"points": {"heatmap": True}},
                },
            ],
        }
        filters = {"door": {"debounce": 0.2}, "spill": {"throttle": 1.0}, "hands": {}}

        async with (
            OpenWatch(api_key="test-key", base_url=base_url) as client,
            await client.connect(config, filters=filters, ack_interval_s=0.1) as stream,
        ):
            assert stream.stream_id.startswith("str_mock_")

            # Frame 0 must be a keyframe.
            with pytest.raises(OpenWatchError) as exc_info:
                await stream.send_vp9(delta)
            assert exc_info.value.code == "invalid_vp9"

            assert await stream.send_vp9(kf, t_ms=0) == 0
            r0 = await stream.receive(wait_s=2.0)
            assert r0 is not None
            assert r0["seq"] == 0

            assert await stream.send_vp9(delta, t_ms=200) == 1
            r1 = await stream.receive(wait_s=2.0)
            assert r1 is not None
            assert r1["seq"] == 1
            assert any(
                a["question"] == "hands" and a.get("heatmap") is not None
                for a in r1.get("answers", [])
            )

            assert await stream.send_vp9(delta, t_ms=400) == 2
            r2 = await stream.receive(wait_s=2.0)
            assert r2 is not None
            assert r2["seq"] == 2

            # Collect emitted semantic events: spill at seq=1, door StateStarted at seq=2.
            ev_spill = await stream.receive_event(wait_s=2.0)
            assert isinstance(ev_spill, EventFired)
            assert ev_spill.name == "spill"

            ev_door = await stream.receive_event(wait_s=2.0)
            assert isinstance(ev_door, StateStarted)
            assert ev_door.name == "door"
            assert ev_door.value is True

            assert stream.values["door"] is True
            assert stream.values["hands"] == [{"x": 0.5, "y": 0.4, "score": 0.91}]
            assert stream.timeline.segments("door") == [(0.2, None, True)]
            assert "door began" in stream.timeline.to_text()
            assert "door began" in stream.timeline_text()
            assert stream.client_ack == 3

            # Wait briefly so periodic client ack flushes to the server.
            await asyncio.sleep(0.18)
            assert any(ack >= 3 for ack in state.received_client_acks)

            status = await client.get_stream(stream.stream_id)
            assert status["last_seq_in"] == 2

            await stream.close()
            # Closing finalizes open states and terminates stream.events().
            tail = [ev async for ev in stream.events()]
            assert len(tail) == 1
            assert isinstance(tail[0], StateEnded)
            assert tail[0].name == "door"
            assert tail[0].reason == "stream_ended"

        assert state.deleted_streams == [stream.stream_id]


@pytest.mark.asyncio
async def test_v2_stream_send_image_bypasses_vp9_check() -> None:
    state = MockServerState(image_mode=True)
    async with run_mock_v2_server(state) as base_url:
        fake_jpeg = b"\xff\xd8\xff\xe0\x00\x10JFIF\x00\x01\xff\xd9"
        async with (
            OpenWatch(api_key="test-key", base_url=base_url) as client,
            await client.connect(
                questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            ) as stream,
        ):
            assert await stream.send_image(fake_jpeg) == 0
            assert await stream.send_image(fake_jpeg) == 1
            r0 = await stream.receive(wait_s=2.0)
            r1 = await stream.receive(wait_s=2.0)
            assert r0 is not None
            assert r0["seq"] == 0
            assert r1 is not None
            assert r1["seq"] == 1
            assert state.received_images == [fake_jpeg, fake_jpeg]


@pytest.mark.asyncio
async def test_failed_end_preserves_inflight_result_and_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from openwatch._websocket import WebSocketClosed, WebSocketConnection, default_ws_connect

    failed = asyncio.Event()

    async def connect(url: str) -> WebSocketConnection:
        ws = await default_ws_connect(url)
        recv = ws.recv
        reads = 0

        async def read() -> str | bytes:
            nonlocal reads
            reads += 1
            if reads == 1:
                return await recv()
            await failed.wait()
            if reads == 2:
                return '{"type":"result","seq":0,"answers":[]}'
            raise WebSocketClosed(4402, "empty")

        async def fail_end(payload: str) -> None:
            failed.set()
            raise ConnectionError("write failed")

        monkeypatch.setattr(ws, "recv", read)
        monkeypatch.setattr(ws, "send_text", fail_end)
        return ws

    async with (
        run_mock_v2_server(MockServerState()) as url,
        OpenWatch(api_key="test-key", base_url=url, ws_connect=connect) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}]
        ) as stream,
    ):
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.close()
        first = await stream.receive(wait_s=0)
        assert first is not None
        assert first["seq"] == 0
        assert stream.error is not None
        assert stream.error.code == "out_of_credits"


@pytest.mark.asyncio
async def test_failed_image_write_prevents_clean_close(monkeypatch: pytest.MonkeyPatch) -> None:
    from openwatch._websocket import WebSocketConnection, default_ws_connect

    resume = asyncio.Event()
    state = MockServerState(image_mode=True, resume_reconnect_event=resume)

    async def fail_send(payload: bytes) -> None:
        raise ConnectionError("write failed")

    async def connect(url: str) -> WebSocketConnection:
        ws = await default_ws_connect(url)
        monkeypatch.setattr(ws, "send_bytes", fail_send)
        return ws

    async with (
        run_mock_v2_server(state) as url,
        OpenWatch(api_key="test-key", base_url=url, ws_connect=connect) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}]
        ) as stream,
    ):
        try:
            await stream.send_image(b"first")
            await asyncio.wait_for(state.reattach_event.wait(), timeout=3)
            await stream.close()
            assert stream.error is not None
            assert "undelivered" in str(stream.error)
        finally:
            resume.set()


@pytest.mark.asyncio
@pytest.mark.parametrize("pending", [False, True])
async def test_close_cancels_stalled_reattach(pending: bool) -> None:
    resume = asyncio.Event()
    state = MockServerState(image_mode=True, drop_once_after_seq=0, resume_reconnect_event=resume)
    async with (
        run_mock_v2_server(state) as base_url,
        OpenWatch(api_key="test-key", base_url=base_url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}]
        ) as stream,
    ):
        try:
            await stream.send_image(b"first")
            await asyncio.wait_for(state.reattach_event.wait(), timeout=3)
            if pending:
                await stream.send_image(b"second")
            await asyncio.wait_for(stream.close(), timeout=2)
            if pending:
                assert stream.error is not None
                assert "undelivered" in str(stream.error)
            else:
                assert stream.error is None
        finally:
            resume.set()


@pytest.mark.asyncio
async def test_image_reconnect_resends_the_unanswered_image() -> None:
    resume = asyncio.Event()
    state = MockServerState(image_mode=True, drop_once_after_seq=0, resume_reconnect_event=resume)
    async with (
        run_mock_v2_server(state) as base_url,
        OpenWatch(api_key="test-key", base_url=base_url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}]
        ) as stream,
    ):
        assert await stream.send_image(b"first") == 0
        await asyncio.wait_for(state.reattach_event.wait(), timeout=3)
        assert await stream.send_image(b"second") == 1
        resume.set()
        results = [await stream.receive(wait_s=5) for _ in range(2)]
        # "first", lost with the socket, is answered now, then "second".
        assert [r["seq"] for r in results if r is not None] == [0, 1]
        # "first" had no result: the reattach names it and resends it before "second".
        assert state.image_bases == [None, "0"]
        assert state.received_images == [b"first", b"first", b"second"]


@pytest.mark.asyncio
async def test_abnormal_drain_preserves_queued_results_and_error() -> None:
    state = MockServerState(image_mode=True, close_code_on_end=1011)
    async with (
        run_mock_v2_server(state) as base_url,
        OpenWatch(api_key="test-key", base_url=base_url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}]
        ) as stream,
    ):
        await stream.send_image(b"first")
        await stream.close()
        result = await stream.receive()
        assert result is not None
        assert result["seq"] == 0
        with pytest.raises(OpenWatchError, match="drain"):
            await stream.receive()


@pytest.mark.asyncio
async def test_v2_reconnect_h4_no_duplicate_frames_queued_during_reconnect() -> None:
    """frames sent while reconnecting are replayed once and never duplicated from cmd queue."""
    resume_gate = asyncio.Event()
    state = MockServerState(
        drop_once_after_seq=1,
        reconnect_ack_seq=0,
        resume_reconnect_event=resume_gate,
    )
    async with run_mock_v2_server(state) as base_url:
        kf = synthetic_vp9_keyframe(640, 360)
        delta = synthetic_vp9_delta()

        async with (
            OpenWatch(api_key="test-key", base_url=base_url) as client,
            await client.connect(
                questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
                filters={"door": {"debounce": 0.2}},
            ) as stream,
        ):
            assert await stream.send_vp9(kf) == 0
            r0 = await stream.receive(wait_s=2.0)
            assert r0 is not None
            assert r0["seq"] == 0

            # Sending seq=1 triggers a 1011 drop on connection #0.
            assert await stream.send_vp9(delta) == 1
            await asyncio.wait_for(state.drop_event.wait(), timeout=2.0)

            # Enqueue seq=2 WHILE the client is disconnected/reconnecting!
            assert await stream.send_vp9(delta) == 2

            # Now let connection #1 complete its initial ack + replay.
            resume_gate.set()

            # The server replays results [0, 1, 2] on connection #1; the client drops seq=0.
            seen_after_drop: list[int] = []
            for _ in range(2):
                res = await stream.receive(wait_s=3.0)
                assert res is not None
                seen_after_drop.append(res["seq"])
            assert seen_after_drop == [1, 2]

            # Send seq=3 after reconnect to confirm normal forwarding resumes cleanly.
            assert await stream.send_vp9(delta) == 3
            r3 = await stream.receive(wait_s=2.0)
            assert r3 is not None
            assert r3["seq"] == 3

            # Connection #1 must have received [0, 1, 2, 3] with ZERO duplicate seq=2!
            assert state.ws_connections == 2
            assert state.received_seqs_by_conn[0] == [0, 1]
            assert state.received_seqs_by_conn[1] == [0, 1, 2, 3]


@pytest.mark.asyncio
async def test_v2_close_code_4001_fail_fast_h5() -> None:
    """non-retryable close code (4001) fails immediately instead of waiting hold_seconds."""
    state = MockServerState(
        drop_once_after_seq=0,
        close_code_on_reconnect=4001,
        hold_seconds=60.0,
    )
    async with run_mock_v2_server(state) as base_url:
        kf = synthetic_vp9_keyframe(320, 240)
        start = time.monotonic()
        async with (
            OpenWatch(api_key="bad-key", base_url=base_url) as client,
            await client.connect(
                questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            ) as stream,
        ):
            assert await stream.send_vp9(kf) == 0
            with pytest.raises(OpenWatchError) as exc_info:
                await stream.receive(wait_s=5.0)
            assert exc_info.value.code == "unauthorized"
        elapsed = time.monotonic() - start
        assert elapsed < 3.0, f"4001 should fail fast, took {elapsed:.2f}s"
        assert state.ws_connections == 2


@pytest.mark.asyncio
async def test_v2_active_close_code_4004_fail_fast_h5() -> None:
    """non-retryable close code (4004) on active WS fails immediately without reconnecting."""
    state = MockServerState(
        close_code_on_seq={0: 4004},
        hold_seconds=60.0,
    )
    async with run_mock_v2_server(state) as base_url:
        kf = synthetic_vp9_keyframe(320, 240)
        start = time.monotonic()
        async with (
            OpenWatch(api_key="test-key", base_url=base_url) as client,
            await client.connect(
                questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            ) as stream,
        ):
            assert await stream.send_vp9(kf) == 0
            with pytest.raises(OpenWatchError) as exc_info:
                await stream.receive(wait_s=5.0)
            assert exc_info.value.code == "not_found"
        elapsed = time.monotonic() - start
        assert elapsed < 2.0, f"4004 should fail immediately, took {elapsed:.2f}s"
        assert state.ws_connections == 1


@pytest.mark.asyncio
async def test_v2_hold_seconds_deadline_persists_h5() -> None:
    """repeated retryable 1011 drops expire cleanly once hold_seconds elapses."""
    state = MockServerState(always_drop_with=1011, hold_seconds=0.35)
    async with run_mock_v2_server(state) as base_url:
        start = time.monotonic()
        async with (
            OpenWatch(api_key="test-key", base_url=base_url) as client,
            await client.connect(
                questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            ) as stream,
        ):
            with pytest.raises(OpenWatchError) as exc_info:
                await stream.receive(wait_s=5.0)
            assert exc_info.value.code == "transport"
        elapsed = time.monotonic() - start
        assert 0.25 <= elapsed < 2.5, f"expected expiry near hold_seconds, took {elapsed:.2f}s"
        assert state.ws_connections >= 2


@pytest.mark.asyncio
async def test_v2_post_create_idempotency_and_safe_retries_n3_n12() -> None:
    """POST /v1/streams sends Idempotency-Key, retries 429/503 only; DELETE no retry."""
    import uuid

    post_calls: list[dict[str, Any]] = []
    delete_calls = 0
    post_statuses: list[int] = [429, 503, 201]
    delete_status = 500

    async def handle_post(request: web.Request) -> web.Response:
        idx = len(post_calls)
        idem = request.headers.get("Idempotency-Key")
        post_calls.append({"idem": idem})
        status = post_statuses[idx] if idx < len(post_statuses) else 201
        if status == 201:
            return web.json_response(
                {
                    "id": f"str_n3_{idx}",
                    "ws_url": "ws://127.0.0.1:1/ws",
                    "token": "tok",
                    "hold_seconds": 5,
                },
                status=201,
            )
        return web.json_response({"error": "temporary"}, status=status)

    async def handle_delete(_request: web.Request) -> web.Response:
        nonlocal delete_calls
        delete_calls += 1
        return web.json_response({"error": "internal"}, status=delete_status)

    app = web.Application()
    app.router.add_post("/v1/streams", handle_post)
    app.router.add_delete("/v1/streams/{stream_id}", handle_delete)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None  # type: ignore[attr-defined]
    port = int(site._server.sockets[0].getsockname()[1])  # type: ignore[attr-defined]
    base_url = f"http://127.0.0.1:{port}"

    try:
        q = [{"id": "door", "text": "is the door open?", "type": "yes_no"}]
        async with OpenWatch(api_key="test-key", base_url=base_url, max_http_retries=3) as client:
            created = await client.create_stream(questions=q)
            assert created["id"].startswith("str_n3_")
            assert len(post_calls) == 3
            # Same valid UUID4 Idempotency-Key sent across retries.
            keys = [c["idem"] for c in post_calls]
            assert all(isinstance(k, str) and k for k in keys)
            assert len(set(keys)) == 1
            parsed_uuid = uuid.UUID(keys[0])
            assert parsed_uuid.version == 4

            # HTTP 500/502/504 must NOT be retried on POST /v1/streams.
            for status in (500, 502, 504):
                post_calls.clear()
                post_statuses = [status, 201]
                with pytest.raises(OpenWatchError) as exc_info:
                    await client.create_stream(questions=q)
                assert exc_info.value.status == status
                assert len(post_calls) == 1

            # _delete_stream_best_effort makes a single attempt (no retry loop on 500).
            delete_calls = 0
            with pytest.raises(OpenWatchError):
                await client._delete_stream_best_effort("str_n3_2")
            assert delete_calls == 1
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_v2_idle_stream_stale_reconnect_deadline_n4_and_unknown_type_n7() -> None:
    """idle stream resets stale reconnect_deadline and ignores unknown server types."""
    ws_connections = 0
    reattached = asyncio.Event()
    resumed = asyncio.Event()
    drop_second_ready = asyncio.Event()
    base_url_holder: list[str] = []

    async def create_stream(_request: web.Request) -> web.Response:
        ws_base = base_url_holder[0].replace("http://", "ws://", 1)
        return web.json_response(
            {
                "id": "str_n4",
                "ws_url": f"{ws_base}/v1/streams/str_n4/ws",
                "token": "tok_n4",
                "hold_seconds": 0.5,
            },
            status=201,
        )

    async def delete_stream(_request: web.Request) -> web.Response:
        return web.Response(status=204)

    async def stream_ws(request: web.Request) -> web.WebSocketResponse:
        nonlocal ws_connections
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        conn_idx = ws_connections
        ws_connections += 1

        # send unknown forward-compatible message before initial ack.
        await ws.send_json({"type": "stats", "fps": 5})
        await ws.send_json({"type": "ack", "seq": 0})
        await ws.send_json({"type": "telemetry", "gpu": 0.2})

        if conn_idx == 0:
            # Drop immediately while idle (server_ack == 0).
            await asyncio.sleep(0.02)
            await ws.close(code=1011, message=b"first idle drop")
            return ws
        if conn_idx == 1:
            reattached.set()
            await drop_second_ready.wait()
            await ws.close(code=1011, message=b"second drop after idle hold")
            return ws

        resumed.set()
        # Third connection: answer frames normally.
        async for msg in ws:
            if msg.type == WSMsgType.BINARY:
                seq, _t_ms, _ = decode_frame(bytes(msg.data))
                await ws.send_json(
                    {
                        "type": "result",
                        "seq": seq,
                        "answers": [
                            {"question": "door", "value": {"yes_no": True}, "confidence": 0.9}
                        ],
                    }
                )
            elif msg.type == WSMsgType.TEXT:
                data = json.loads(msg.data)
                if data.get("type") == "end":
                    await ws.send_json({"type": "ended"})
                    await ws.close(code=1000)
                    break
        return ws

    app = web.Application()
    app.router.add_post("/v1/streams", create_stream)
    app.router.add_delete("/v1/streams/{stream_id}", delete_stream)
    app.router.add_get("/v1/streams/{stream_id}/ws", stream_ws)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None  # type: ignore[attr-defined]
    port = int(site._server.sockets[0].getsockname()[1])  # type: ignore[attr-defined]
    base_url = f"http://127.0.0.1:{port}"
    base_url_holder.append(base_url)

    try:
        async with (
            OpenWatch(api_key="test-key", base_url=base_url) as client,
            await client.connect(
                questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            ) as stream,
        ):
            await asyncio.wait_for(reattached.wait(), timeout=2)
            # Measure the idle window from reattachment, independent of retry backoff.
            await asyncio.sleep(0.6)
            assert stream.state == "open"
            drop_second_ready.set()
            await asyncio.wait_for(resumed.wait(), timeout=2)
            # A successful round trip proves the new attachment is usable.
            assert await stream.send_vp9(synthetic_vp9_keyframe(320, 240)) == 0
            res = await stream.receive(wait_s=3.0)
            assert res is not None
            assert res["seq"] == 0
            assert ws_connections == 3
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_v2_bad_probs_protocol_error_before_ack_and_concurrent_waiters_p2_n18() -> None:
    """bad probs fails with protocol_error before ack; concurrent waiters all wake."""
    base_url_holder: list[str] = []
    send_bad_probs = True

    async def create_stream(_request: web.Request) -> web.Response:
        ws_base = base_url_holder[0].replace("http://", "ws://", 1)
        return web.json_response(
            {
                "id": "str_p2_n18",
                "ws_url": f"{ws_base}/v1/streams/str_p2_n18/ws",
                "token": "tok_p2",
                "hold_seconds": 5,
            },
            status=201,
        )

    async def delete_stream(_request: web.Request) -> web.Response:
        return web.Response(status=204)

    async def stream_ws(request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_json({"type": "ack", "seq": 0})
        async for msg in ws:
            if msg.type == WSMsgType.BINARY:
                seq, _t_ms, _ = decode_frame(bytes(msg.data))
                if send_bad_probs:
                    await ws.send_json(
                        {
                            "type": "result",
                            "seq": seq,
                            "answers": [
                                {
                                    "question": "door",
                                    "value": {"yes_no": True},
                                    "confidence": 0.9,
                                    "probs": {"yes": "not_a_float"},
                                }
                            ],
                        }
                    )
            elif msg.type == WSMsgType.TEXT:
                data = json.loads(msg.data)
                if data.get("type") == "end":
                    await ws.send_json({"type": "ended"})
                    await ws.close(code=1000)
                    break
        return ws

    app = web.Application()
    app.router.add_post("/v1/streams", create_stream)
    app.router.add_delete("/v1/streams/{stream_id}", delete_stream)
    app.router.add_get("/v1/streams/{stream_id}/ws", stream_ws)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    assert site._server is not None  # type: ignore[attr-defined]
    port = int(site._server.sockets[0].getsockname()[1])  # type: ignore[attr-defined]
    base_url = f"http://127.0.0.1:{port}"
    base_url_holder.append(base_url)

    try:
        async with OpenWatch(api_key="test-key", base_url=base_url) as client:
            # Part 1: bad probs -> protocol_error, client_ack stays 0, all waiters wake.
            async with await client.connect(
                questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            ) as stream:
                w1 = asyncio.create_task(stream.receive(wait_s=3.0))
                w2 = asyncio.create_task(stream.receive(wait_s=3.0))
                e1 = asyncio.create_task(stream.receive_event(wait_s=3.0))
                e2 = asyncio.create_task(stream.receive_event(wait_s=3.0))
                await asyncio.sleep(0.02)
                await stream.send_vp9(synthetic_vp9_keyframe(320, 240))
                res_list = await asyncio.gather(w1, w2, return_exceptions=True)
                ev_list = await asyncio.gather(e1, e2, return_exceptions=True)
                for r in [*res_list, *ev_list]:
                    assert isinstance(r, OpenWatchError)
                    assert r.code == "protocol_error"
                assert stream.client_ack == 0

            # Part 2: clean close wakes all concurrent receive/receive_event waiters with None.
            send_bad_probs = False
            stream2 = await client.connect(
                questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            )
            r1 = asyncio.create_task(stream2.receive(wait_s=3.0))
            r2 = asyncio.create_task(stream2.receive(wait_s=3.0))
            r3 = asyncio.create_task(stream2.receive(wait_s=3.0))
            ev1 = asyncio.create_task(stream2.receive_event(wait_s=3.0))
            ev2 = asyncio.create_task(stream2.receive_event(wait_s=3.0))
            await asyncio.sleep(0.02)
            await stream2.close()
            assert await asyncio.gather(r1, r2, r3) == [None, None, None]
            assert await asyncio.gather(ev1, ev2) == [None, None]
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_v2_timestamps_reject_ties_and_reversals_without_consuming_seq() -> None:
    state = MockServerState()
    async with (
        run_mock_v2_server(state) as base_url,
        OpenWatch(api_key="test-key", base_url=base_url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}]
        ) as stream,
    ):
        frame = synthetic_vp9_keyframe(320, 240)
        assert await stream.send_vp9(frame, t_ms=51) == 0
        for invalid_ms in (51, 50):
            with pytest.raises(OpenWatchError, match="strictly increase"):
                await stream.send_vp9(frame, t_ms=invalid_ms)
        assert await stream.send_vp9(frame, t_ms=4023) == 1
        assert await stream.send_vp9(frame, t_ms=1000000) == 2
        assert await stream.send_vp9(frame) == 3
        for expected in (0.051, 4.023, 1000.0, 1000.001):
            result = await stream.receive(wait_s=2)
            assert result is not None
            assert result["t"] == expected


@pytest.mark.parametrize("rate", [0.0, -1.0, float("nan"), float("inf")])
async def test_invalid_max_fps_prevents_stream_creation(rate: float) -> None:
    state = MockServerState()
    async with (
        run_mock_v2_server(state) as url,
        OpenWatch(api_key="test-key", base_url=url) as client,
    ):
        with pytest.raises(OpenWatchError, match="max_fps") as exc:
            await client.connect(
                questions=[{"id": "door", "text": "Open?", "type": "yes_no"}],
                max_fps=rate,
            )
        assert exc.value.code == "invalid_config"
        assert not state.streams
        assert not state.ws_connections
        assert not state.deleted_streams


async def test_cancel_during_attach_deletes_stream() -> None:
    waiting = asyncio.Event()
    state = MockServerState(waiting_for_ack=waiting)
    async with (
        run_mock_v2_server(state) as url,
        OpenWatch(api_key="test-key", base_url=url) as client,
    ):
        task = asyncio.create_task(
            client.connect(questions=[{"id": "door", "text": "Open?", "type": "yes_no"}])
        )
        await asyncio.wait_for(waiting.wait(), 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 2)
        assert state.deleted_streams == ["str_mock_1"]
        assert not state.streams


async def test_verification_does_not_block_writes_and_concurrent_close_waits() -> None:
    from openwatch.events import Verification

    state = MockServerState()
    verifying, release = asyncio.Event(), asyncio.Event()

    async def verify(event: Any, context: Any) -> Verification:
        verifying.set()
        await release.wait()
        return Verification(passed=True, source="test")

    async with (
        run_mock_v2_server(state) as url,
        OpenWatch(api_key="test-key", base_url=url) as client,
    ):
        stream = await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}],
            filters={"door": {"debounce": 0}},
        )
        stream.signal("door").verify(verify)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        async with asyncio.timeout(3):
            await verifying.wait()
            await stream.send_vp9(synthetic_vp9_delta())
            await state.third_frame.wait()
            assert stream.client_ack == 1
            first = asyncio.create_task(stream.close())
            await asyncio.sleep(0)
            second = asyncio.create_task(stream.close())
            await asyncio.sleep(0)
            assert not second.done()
            release.set()
            await asyncio.gather(first, second)
            assert stream.client_ack == 3
            assert state.deleted_streams == [stream.stream_id]


@pytest.mark.parametrize("required", [True, False])
async def test_send_failure_during_verification_delivers_onset_once(
    required: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from openwatch._websocket import WebSocketConnection, default_ws_connect
    from openwatch.events import Verification

    state = MockServerState()
    started, failed, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    checks = 0

    async def connect(url: str) -> WebSocketConnection:
        ws = await default_ws_connect(url)
        send = ws.send_bytes

        async def send_or_fail(payload: bytes) -> None:
            if started.is_set() and not failed.is_set():
                failed.set()
                raise ConnectionError("write failed during verification")
            await send(payload)

        monkeypatch.setattr(ws, "send_bytes", send_or_fail)
        return ws

    async def verify(event: Any, context: Any) -> Verification:
        nonlocal checks
        checks += 1
        started.set()
        await release.wait()
        return Verification(passed=True, source="test")

    async with (
        asyncio.timeout(5),
        run_mock_v2_server(state) as url,
        OpenWatch(api_key="test-key", base_url=url, ws_connect=connect) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}],
            filters={"door": {"debounce": 0}},
        ) as stream,
    ):
        stream.signal("door").verify(verify, require=required)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        await started.wait()
        await stream.send_vp9(synthetic_vp9_delta())
        await failed.wait()
        await asyncio.sleep(0)
        release.set()
        await state.reattach_event.wait()
        for seq in range(3):
            frame = await stream.receive(wait_s=2)
            assert frame is not None
            assert frame["seq"] == seq
        assert checks == 1
        assert stream.values["door"] is True
        assert isinstance(await stream.receive_event(wait_s=0), StateStarted)
        with pytest.raises(TimeoutError):
            await stream.receive_event(wait_s=0)


@pytest.mark.asyncio
async def test_first_answer_survives_second_verifier_failure() -> None:
    async def fail(event: Any, context: Any) -> Any:
        raise ValueError("provider failed")

    async with (
        run_mock_v2_server(MockServerState()) as url,
        OpenWatch(api_key="test-key", base_url=url) as client,
        await client.connect(
            questions=[{"id": name, "text": "open?", "type": "yes_no"} for name in ("a", "b")],
            filters={name: {"debounce": 0} for name in ("a", "b")},
        ) as stream,
    ):
        stream.signal("b").verify(fail, require=True)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        first = await stream.receive_event(wait_s=2)
        assert isinstance(first, StateStarted)
        assert first.name == "a"
        assert isinstance(await stream.receive_event(wait_s=2), StateEnded)
        with pytest.raises(OpenWatchError, match="provider failed"):
            await stream.receive_event(wait_s=2)
        assert stream.client_ack == 1


@pytest.mark.asyncio
async def test_stale_end_survives_failed_replacement() -> None:
    from openwatch.events import Verification

    async def check(event: Any, context: Any) -> Verification:
        if event.t > 1:
            raise ValueError("provider failed")
        return Verification(passed=True, source="local")

    async with (
        run_mock_v2_server(MockServerState()) as url,
        OpenWatch(api_key="test-key", base_url=url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}],
            filters={"door": {"debounce": 0, "timeout": 2}},
        ) as stream,
    ):
        stream.signal("door").verify(check, require=True)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480), 0)
        await stream.send_vp9(synthetic_vp9_delta(), 1000)
        assert isinstance(await stream.receive_event(wait_s=2), StateStarted)
        await stream.send_vp9(synthetic_vp9_delta(), 5000)
        ended = await stream.receive_event(wait_s=2)
        assert isinstance(ended, StateEnded)
        assert ended.reason == "stale"
        with pytest.raises(OpenWatchError, match="provider failed"):
            await stream.receive_event(wait_s=2)
        assert stream.client_ack == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "acks", "notices", "expected"),
    [
        (4402, 0, 0, "out_of_credits"),
        (1011, 0, 0, "transport"),
        (1011, 1026, 0, "transport"),
        (4402, 1026, 0, "out_of_credits"),
        (4402, 1100, 0, "out_of_credits"),
        (4402, 0, 1024, "out_of_credits"),
    ],
)
async def test_stalled_verifier_after_peer_close(
    code: int, acks: int, notices: int, expected: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if notices:
        # A custom connector can expose closure solely through recv().
        def no_observer(ws: object) -> None:
            return None

        monkeypatch.setattr("respan.span03.stream.observe_close", no_observer)
    monkeypatch.setattr("respan.span03.stream.END_DRAIN_TIMEOUT_S", 0.2)
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def verify(event: Any, context: Any) -> Any:
        started.set()
        try:
            await asyncio.Future()
        finally:
            cancelled.set()

    state = MockServerState(
        close_code_on_seq={2: code},
        hold_seconds=0.2,
        third_frame_acks=acks,
        third_frame_notices=notices,
    )
    async with (
        run_mock_v2_server(state) as url,
        OpenWatch(api_key="test-key", base_url=url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}],
            filters={"door": {"debounce": 0}},
        ) as stream,
    ):
        stream.signal("door").verify(verify)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        assert await stream.receive(wait_s=2) is not None
        await asyncio.wait_for(started.wait(), 2)
        await stream.send_vp9(synthetic_vp9_delta())
        with pytest.raises(OpenWatchError) as caught:
            await stream.receive(wait_s=1)
        assert caught.value.code == expected
        assert cancelled.is_set()
        assert stream.client_ack == 1
        assert state.ws_connections == 1


def test_ack_during_drain_renews_from_drop_time(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from openwatch.transport import ReconnectController

    now = 0
    monkeypatch.setattr("respan.span03.transport.time", SimpleNamespace(monotonic=lambda: now))
    retry = ReconnectController(5)
    assert retry.begin(0, 0) == 5
    now = 1
    retry.attached(0)
    now = 4
    assert retry.begin(0, 0) == 5
    retry.progress(1, 0)
    now = 5
    assert retry.begin(1, 0) == 9


@pytest.mark.asyncio
async def test_open_socket_backpressure_survives_drain_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from openwatch.events import Verification

    monkeypatch.setattr("respan.span03.stream.END_DRAIN_TIMEOUT_S", 0.1)
    started, release = asyncio.Event(), asyncio.Event()

    async def verify(event: Any, context: Any) -> Verification:
        started.set()
        await release.wait()
        return Verification(passed=True, source="local")

    state = MockServerState(third_frame_notices=1026)
    async with (
        run_mock_v2_server(state) as url,
        OpenWatch(api_key="test-key", base_url=url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}],
            filters={"door": {"debounce": 0}},
        ) as stream,
    ):
        stream.signal("door").verify(verify)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        await asyncio.wait_for(started.wait(), 2)
        await stream.send_vp9(synthetic_vp9_delta())
        await asyncio.wait_for(state.third_frame.wait(), 2)
        await asyncio.sleep(0.3)
        release.set()
        for seq in range(3):
            result = await stream.receive(wait_s=2)
            assert result is not None
            assert result["seq"] == seq
        assert state.ws_connections == 1
        assert stream.dropped_frames == {"busy": 1026}


@pytest.mark.asyncio
async def test_stalled_verifier_preserves_fatal_write(monkeypatch: pytest.MonkeyPatch) -> None:
    from openwatch._websocket import WebSocketClosed, WebSocketConnection, default_ws_connect

    started = asyncio.Event()
    monkeypatch.setattr("respan.span03.stream.END_DRAIN_TIMEOUT_S", 0.2)

    async def connect(url: str) -> WebSocketConnection:
        ws = await default_ws_connect(url)
        send = ws.send_bytes

        async def fail_third(payload: bytes) -> None:
            if started.is_set():
                raise WebSocketClosed(4402, "empty")
            await send(payload)

        monkeypatch.setattr(ws, "send_bytes", fail_third)
        return ws

    async def stall(event: Any, context: Any) -> Any:
        started.set()
        await asyncio.Future()

    async with (
        asyncio.timeout(3),
        run_mock_v2_server(MockServerState(hold_seconds=0.2)) as url,
        OpenWatch(api_key="test-key", base_url=url, ws_connect=connect) as client,
        await client.connect(
            questions=[{"id": "door", "text": "open?", "type": "yes_no"}],
            filters={"door": {"debounce": 0}},
        ) as stream,
    ):
        stream.signal("door").verify(stall)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        assert await stream.receive(wait_s=2) is not None
        await started.wait()
        await stream.send_vp9(synthetic_vp9_delta())
        with pytest.raises(OpenWatchError) as caught:
            await stream.receive(wait_s=1)
        assert caught.value.code == "out_of_credits"
