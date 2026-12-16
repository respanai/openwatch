"""Regression tests for P1 review findings (transport, reconnect, NDJSON, lease, rollback)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping, Sequence
from typing import Any

import httpx
import pytest

from fakes.span03 import API_KEY, JPEG, FakeSpan03, jpeg
from openwatch import (
    AsyncSpan03,
    Condition,
    Frame,
    LeaseState,
    Span03,
)
from openwatch.client import (
    AuthenticationError,
    FrameResult,
    Span03Error,
    StreamNotFoundError,
    TransportError,
    WebSocketClosed,
    decode_frame_message,
)
from openwatch.session import Lease

WATCHES = [Condition("the door is open", name="door")]


def make_client(fake: FakeSpan03) -> AsyncSpan03:
    client = AsyncSpan03(API_KEY, http_client=fake.async_client(), ws_connector=fake.ws_connect)

    async def no_sleep(seconds: float) -> None:
        await asyncio.sleep(0)

    client._sleep = no_sleep
    return client


# P1.01 — Multi-frame block WS retry does not drop earlier frames --------------


async def test_p1_01_block_ws_retry_delivers_all_frames_without_drops() -> None:
    fake = FakeSpan03(frame_delay=0.01, ws_unavailable_count=1)
    client = make_client(fake)

    async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
        for i in range(4):
            await conn.send(jpeg(), t=round(i * 0.2, 6))

    results = [r async for r in conn]
    assert len(results) == 4
    assert [round(r.t, 6) for r in results] == [0.0, 0.2, 0.4, 0.6]


async def test_p1_01_block_mode_fails_fatally_on_non_unavailable_frame_rejection() -> None:
    fake = FakeSpan03()
    client = make_client(fake)

    async def bad_frame_ws(
        url: str, headers: Mapping[str, str], subprotocols: Sequence[str]
    ) -> Any:
        conn = await fake.ws_connect(url, headers, subprotocols)
        orig_send = conn.send_bytes

        async def send_bad_first(data: bytes) -> None:
            header, _ = decode_frame_message(data)
            if header["client_seq"] == 0:
                await orig_send(data[:20] + b"corrupt")
            else:
                await orig_send(data)

        conn.send_bytes = send_bad_first  # type: ignore[method-assign]
        return conn

    client._ws_connector = bad_frame_ws

    async def _send_two() -> None:
        async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
            await conn.send(jpeg(), t=0.0)
            await conn.send(jpeg(), t=0.2)

    with pytest.raises(Span03Error, match="decode"):
        await _send_two()


# P1.02 — Reconnect tracks client delivery vs server progress & state_lost ----


class _ScriptedWS:
    """Minimal WS fake to inject exact disconnect/resume/state_lost timings."""

    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self._out: asyncio.Queue[str | WebSocketClosed] = asyncio.Queue()
        self.closed = False

    def emit(self, msg: dict[str, Any]) -> None:
        self._out.put_nowait(json.dumps(msg))

    def drop(self, code: int = 1006, reason: str = "drop") -> None:
        self._out.put_nowait(WebSocketClosed(code, reason))

    async def send_bytes(self, data: bytes) -> None:
        header, _ = decode_frame_message(data)
        self._handler("frame", header, self)

    async def send_text(self, data: str) -> None:
        self._handler("text", json.loads(data), self)

    async def recv(self) -> str | bytes:
        item = await self._out.get()
        if isinstance(item, WebSocketClosed):
            raise item
        return item

    async def close(self, code: int = 1000, reason: str = "") -> None:
        self.closed = True


async def test_p1_02_block_mode_fails_when_server_processed_frame_before_answer_delivered() -> None:
    fake = FakeSpan03()
    conns = 0

    def handle(kind: str, payload: dict[str, Any], ws: _ScriptedWS) -> None:
        nonlocal conns
        if kind == "frame" and conns == 1:
            ws.drop(1006, "dropped before answer")
        elif kind == "text" and payload.get("type") == "ping":
            ws.emit({"type": "resumed", "resume_from_seq": 1, "last_t": 0.0, "state_lost": False})

    async def connect(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        nonlocal conns
        conns += 1
        return _ScriptedWS(handle)

    client = make_client(fake)
    client._ws_connector = connect
    with pytest.raises(TransportError, match="were delivered"):
        async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
            await conn.send(jpeg(), t=0.0)
    assert conns == 2


async def test_p1_02_state_lost_history_replay_does_not_duplicate_delivered_events() -> None:
    fake = FakeSpan03()
    conns = 0
    replayed_seqs: list[int] = []

    def handle(kind: str, payload: dict[str, Any], ws: _ScriptedWS) -> None:
        nonlocal conns
        if kind == "frame":
            seq = int(payload["client_seq"])
            t = float(payload["t"])
            if conns == 1 and seq == 0:
                ws.emit(
                    {
                        "type": "frame_result",
                        "client_seq": 0,
                        "frame": 0,
                        "t": 0.0,
                        "answers": [{"name": "door", "type": "yes_no", "value": True, "conf": 0.9}],
                    }
                )
            elif conns == 1 and seq == 1:
                ws.drop(1006, "worker restarted")
            elif conns == 2:
                replayed_seqs.append(seq)
                ws.emit(
                    {
                        "type": "frame_result",
                        "client_seq": seq,
                        "frame": seq,
                        "t": t,
                        "answers": [{"name": "door", "type": "yes_no", "value": True, "conf": 0.9}],
                    }
                )
        elif kind == "text" and payload.get("type") == "ping":
            ws.emit({"type": "resumed", "resume_from_seq": 0, "last_t": None, "state_lost": True})

    async def connect(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        nonlocal conns
        conns += 1
        return _ScriptedWS(handle)

    client = make_client(fake)
    client._ws_connector = connect
    async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
        await conn.send(jpeg(), t=0.0)
        await conn.send(jpeg(), t=0.2)

    results = [r async for r in conn]
    assert conns == 2
    assert replayed_seqs == [0, 1]
    assert [round(r.t, 6) for r in results] == [0.0, 0.2]


# P1.03 — 404 with dynamic watches fails cleanly -------------------------------


async def test_p1_03_live_connect_refuses_silent_404_fallback_with_watches() -> None:
    fake = FakeSpan03(ws_direct_only=True)
    client = make_client(fake)
    with pytest.raises(StreamNotFoundError, match="dynamic watches"):
        async with client.live.connect(
            watches={"door": {"type": "yes_no", "text": "door open"}},
            model="mock-shelf",
        ) as conn:
            await conn.send(jpeg())
    assert fake.ws_connections == 0


# P1.04 — Video job failure & no retry after yielding first frame --------------


async def test_p1_04_video_job_failure_and_cancelled_raise() -> None:
    for status, err_payload in (
        ("failed", {"code": "decode_failed", "message": "corrupt mp4"}),
        ("cancelled", None),
    ):

        def _respond(
            req: httpx.Request,
            st: str = status,
            err: dict[str, Any] | None = err_payload,
        ) -> httpx.Response:
            if req.method == "POST" and req.url.path == "/v1/streams":
                return httpx.Response(
                    201,
                    json={
                        "stream_id": "vid_fail",
                        "source": "video",
                        "status": "uploading",
                        "model": "span-03-v14",
                        "fps": 5.0,
                    },
                )
            if req.method == "PUT" and req.url.path == "/v1/streams/vid_fail/video":
                return httpx.Response(
                    202,
                    json={"stream_id": "vid_fail", "status": "queued", "size_bytes": 12},
                )
            return httpx.Response(
                200,
                json={
                    "stream_id": "vid_fail",
                    "source": "video",
                    "status": st,
                    "model": "span-03-v14",
                    "fps": 5.0,
                    "frames": [],
                    "next_frames_cursor": None,
                    "error": err,
                },
            )

        transport = httpx.MockTransport(_respond)
        async with AsyncSpan03(
            API_KEY, http_client=httpx.AsyncClient(base_url="https://fake", transport=transport)
        ) as client:
            with pytest.raises(Span03Error):
                await client.analyze_video(b"\x00\x00\x00\x18ftypmp42", WATCHES, poll_interval=0.0)

        with (
            Span03(
                API_KEY, http_client=httpx.Client(base_url="https://fake", transport=transport)
            ) as sync_client,
            pytest.raises(Span03Error),
        ):
            sync_client.analyze_video(b"\x00\x00\x00\x18ftypmp42", WATCHES, poll_interval=0.0)


async def test_p1_04_stream_video_yields_frames_before_terminal_failure() -> None:
    fake = FakeSpan03(video_frames=5, video_error_after=1)
    client = make_client(fake)
    yielded_frames: list[float] = []

    async def drain_video() -> None:
        async for item in client.stream_video(
            b"\x00\x00\x00\x18ftypmp42", WATCHES, poll_interval=0.0
        ):
            if isinstance(item, FrameResult):
                yielded_frames.append(item.t)

    with pytest.raises(Span03Error, match="corrupt video stream"):
        await drain_video()
    assert yielded_frames == [0.0]


# P1.06 — No deadlock when Lease.reopen races with WS 4004 ---------------------


async def test_p1_06_lease_reopen_does_not_deadlock_with_ws_4004() -> None:
    fake = FakeSpan03(frame_delay=0.02, drop_stream_after=1)
    client = make_client(fake)
    lease = Lease(
        client,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=lambda _s, _p, _r: None,
        transport="ws",
        queue_policy="block",
        queue_max=2,
    )
    await lease.open(640, 360)
    await lease.submit(Frame(JPEG, t=0.0, index=0))
    await lease.submit(Frame(JPEG, t=0.2, index=1))

    new_info = await asyncio.wait_for(lease.reopen("weight_change", model="span-03"), timeout=1.0)
    assert new_info.stream_id != "st_fake_1"
    await lease.close()


# P1.07 — Pending ask fails on disconnect --------------------------------------


async def test_p1_07_pending_ask_fails_on_ws_disconnect_instead_of_hanging() -> None:
    fake = FakeSpan03(frame_delay=0.01, ask_delay=0.5, ws_drop_after=1)
    client = make_client(fake)
    async with client.live.connect(watches=WATCHES, width=640, height=360) as conn:
        await conn.send(jpeg(640, 360), t=0.0)
        ask_task = asyncio.create_task(conn.ask("yes_no:is it open?"))
        with pytest.raises(TransportError, match="WebSocket closed"):
            await asyncio.wait_for(ask_task, timeout=1.0)


# P1.08 — Failed WS handshake rolls back newly created server stream -----------


async def test_p1_08_live_connect_rolls_back_server_stream_when_ws_handshake_fails() -> None:
    fake = FakeSpan03(ws_fail_connect_code=4001, ws_fail_connect_reason="unauthorized")
    client = make_client(fake)
    states: list[LeaseState] = []

    lease = Lease(
        client,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=lambda s, _p, _r: states.append(s),
        transport="ws",
    )
    with pytest.raises(AuthenticationError):
        await lease.open(640, 360)

    assert len(fake.streams) == 0
    assert any(c.startswith("DELETE /v1/streams/") for c in fake.calls)
    assert LeaseState.LIVE not in states

    fake.ws_fail_connect_code = 4001
    fake.ws_fail_connect_reason = "unauthorized"
    with pytest.raises(AuthenticationError):
        async with client.live.connect(watches=WATCHES, width=640, height=360):
            pass
    assert len(fake.streams) == 0
