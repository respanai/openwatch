"""Integration tests for push WebSocket streaming (``client.live.connect``) and HTTP video API."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from fakes.span03 import API_KEY, FakeSpan03, jpeg
from openwatch import (
    AsyncSpan03,
    Condition,
    Event,
    EventFired,
    Images,
    LeaseState,
    OpenWatch,
    Span03,
    StateEnded,
    StateStarted,
    SyncOpenWatch,
    replay,
)
from openwatch.client import AuthenticationError, Span03Error
from openwatch.session import Lease

WATCHES = [Event("a cup is lifted", name="lift"), Condition("is the cup held", name="held")]


def make_client(fake: FakeSpan03) -> AsyncSpan03:
    http = fake.async_client()
    client = AsyncSpan03(
        API_KEY, base_url=str(http.base_url), http_client=http, ws_connector=fake.ws_connect
    )

    async def no_sleep(seconds: float) -> None:
        await asyncio.sleep(0)

    client._sleep = no_sleep
    return client


# WebSocket push streaming -----------------------------------------------------


async def test_live_connect_sends_binary_frames_over_ws() -> None:
    fake = FakeSpan03()
    client = make_client(fake)

    async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
        for i in range(4):
            await conn.send(jpeg(), t=round(i * 0.2, 6))

    results = [r async for r in conn]
    assert fake.ws_connections == 1
    assert any(c.startswith("WS /v1/streams/") for c in fake.calls)
    assert not any(c.endswith("/frames") for c in fake.calls)
    assert len(results) == 4
    assert [round(r.t, 6) for r in results] == [0.0, 0.2, 0.4, 0.6]
    assert fake.streams == {}


async def test_ws_direct_respan_v1_gateway_mock_shelf_flow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENWATCH_BASE_URL", "https://fake.span03/")
    fake = FakeSpan03()
    client = OpenWatch(
        API_KEY,
        http_client=fake.async_client(),
        ws_connector=fake.ws_connect,
        respan_params={"session_identifier": "gateway-smoke"},
    )
    async with client.live.connect(
        watches=WATCHES,
        model="mock-shelf",
        ws_direct=True,
        stream_id="docs_cam_01",
        queue_policy="block",
    ) as conn:
        for i in range(3):
            await conn.send(jpeg(), t=round(i * 0.2, 6))

    results = [r async for r in conn]
    assert len(results) == 3
    assert fake.ws_urls_in[0] == "wss://fake.span03/v1/streams/docs_cam_01/ws?model=mock-shelf"
    assert "WS /v1/streams/docs_cam_01/ws" in fake.calls
    assert "POST /v1/watch_streams" not in fake.calls
    assert "DELETE /v1/streams/docs_cam_01" in fake.calls
    assert "X-Data-Respan-Params" in fake.ws_headers_in[0]
    assert [r.client_seq for r in results] == [0, 1, 2]
    assert results[0].answers[0].value is True


async def test_ws_unavailable_retries_exact_client_seq_and_bytes() -> None:
    fake = FakeSpan03(ws_unavailable_count=1)
    client = make_client(fake)
    state_log: list[tuple[str, str]] = []

    async with client.live.connect(
        watches=WATCHES,
        queue_policy="block",
        on_state=lambda s, _prev, reason: state_log.append((s.value, reason)),
    ) as conn:
        await conn.send(jpeg(), t=0.0)

    results = [r async for r in conn]
    assert len(results) == 1
    assert results[0].t == 0.0
    frame_seqs = [m["client_seq"] for m in fake.ws_messages_in if m.get("type") == "frame"]
    assert frame_seqs == [0, 0]
    assert ("warming", "unavailable") in state_log


async def test_ws_block_policy_answers_every_frame_in_order() -> None:
    fake = FakeSpan03(frame_delay=0.01)
    client = make_client(fake)

    async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
        for i in range(8):
            await conn.send(jpeg(), t=round(i * 0.2, 6))

    results = [r async for r in conn]
    assert fake.ws_connections == 1
    assert len(results) == 8
    assert [round(r.t, 6) for r in results] == [round(i * 0.2, 6) for i in range(8)]
    assert [m["client_seq"] for m in fake.ws_messages_in if m.get("type") == "frame"] == list(
        range(8)
    )


async def test_ws_reconnect_resumes_from_last_seq_without_losing_frames() -> None:
    fake = FakeSpan03(ws_drop_after=2)
    client = make_client(fake)
    state_log: list[tuple[str, str]] = []

    async with client.live.connect(
        watches=WATCHES,
        queue_policy="block",
        on_state=lambda s, _prev, reason: state_log.append((s.value, reason)),
    ) as conn:
        for i in range(6):
            await conn.send(jpeg(), t=round(i * 0.2, 6))

    results = [r async for r in conn]
    assert [round(r.t, 6) for r in results] == [0.0, 0.2, 0.4, 0.6, 0.8, 1.0]
    assert fake.ws_connections == 2
    assert ("reopening", "ws_disconnected") in state_log
    assert ("live", "reconnected") in state_log


async def test_ws_close_4004_reopens_stream_on_same_weight() -> None:
    fake = FakeSpan03(drop_stream_after=2)

    def move_pointer(watch: dict[str, Any], index: int, t: float) -> dict[str, Any]:
        if index == 1:
            fake.weight = "v13"
        return {}

    fake.script = move_pointer
    client = make_client(fake)

    async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
        for i in range(4):
            await conn.send(jpeg(), t=round(i * 0.2, 6))
        pinned_model = conn.model

    results = [r async for r in conn]
    assert [round(r.t, 6) for r in results] == [0.0, 0.2, 0.4, 0.6]
    assert pinned_model == "span-03-v14"
    assert fake.open_bodies[-1]["model"] == "span-03-v14"
    assert fake.ws_connections == 2


async def test_ws_close_4503_transitions_warming_and_reconnects() -> None:
    fake = FakeSpan03(ws_close_after=1, ws_close_code=4503, ws_close_reason="retry_after=5")
    client = make_client(fake)
    state_log: list[tuple[str, str]] = []

    async with client.live.connect(
        watches=WATCHES,
        queue_policy="block",
        on_state=lambda s, _prev, reason: state_log.append((s.value, reason)),
    ) as conn:
        for i in range(3):
            await conn.send(jpeg(), t=round(i * 0.2, 6))

    results = [r async for r in conn]
    assert ("warming", "engine_starting") in state_log
    assert len(results) == 3
    assert fake.ws_connections == 2


async def test_ws_close_4001_fails_with_authentication_error() -> None:
    fake = FakeSpan03(ws_close_after=1, ws_close_code=4001, ws_close_reason="unauthorized")
    client = make_client(fake)

    async def _send_four() -> None:
        async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
            for i in range(4):
                await conn.send(jpeg(), t=round(i * 0.2, 6))

    with pytest.raises(AuthenticationError):
        await _send_four()


async def test_ws_token_auth_via_lease() -> None:
    fake = FakeSpan03()
    client = make_client(fake)

    def ignore_state(state: LeaseState, prev: LeaseState, reason: str) -> None:
        return None

    lease = Lease(
        client,
        [Condition("door open", name="door")],
        model="span-03",
        fps=5.0,
        on_state=ignore_state,
        transport="ws",
        use_ws_token=True,
    )
    info = await lease.open(640, 360)
    assert info.stream_id == "st_fake_1"
    # Initial WS attach uses the single-use ws_token from POST /v1/streams via subprotocol,
    # never in URL query params or Authorization header.
    assert fake.ws_subprotocols_in[-1] == ["respan-v1", f"respan-auth.{info.ws_token}"]
    assert "token=" not in fake.ws_urls_in[-1]
    assert "Authorization" not in fake.ws_headers_in[-1]
    frame = await anext(Images([jpeg(640, 360)]).frames(5.0))
    res = await lease.send(frame)
    assert res.frame == 0
    await lease.close()


# HTTP recorded-video jobs (POST -> PUT /video -> paginated GET -> GET /frames/{i})


async def test_http_analyze_video_paginated_job_and_frame_fetch() -> None:
    fake = FakeSpan03(video_frames=4, video_page_size=2, video_poll_steps=2)
    client = make_client(fake)

    mp4_bytes = b"\x00\x00\x00\x18ftypmp42"
    analysis = await client.analyze_video(
        mp4_bytes,
        WATCHES,
        fps=5.0,
        poll_interval=0.0,
        idempotency_key="vid-job-001",
    )
    assert analysis.video_id == "vid_fake_1"
    assert analysis.model == "span-03-v14"
    assert [f.t for f in analysis.frames] == [0.0, 0.2, 0.4, 0.6]
    assert fake.videos["vid_fake_1"]["bytes_len"] == len(mp4_bytes)
    assert "POST /v1/streams" in fake.calls
    assert "PUT /v1/streams/vid_fake_1/video" in fake.calls
    assert fake.calls.count("GET /v1/streams/vid_fake_1") >= 2
    assert fake.idempotency_keys[-1] == "vid-job-001"

    # Fetch an extracted frame JPEG from the completed video job.
    frame0_jpg = await client.get_stream_frame("vid_fake_1", 0)
    assert frame0_jpg.startswith(b"\xff\xd8")
    assert "GET /v1/streams/vid_fake_1/frames/0" in fake.calls

    # URL strings are rejected with a clear contract message.
    with pytest.raises(ValueError, match="PUT /v1/streams/\\{id\\}/video"):
        await client.analyze_video("https://cdn.example/clip.mp4", WATCHES)


def test_sync_client_analyze_video_and_ask_video() -> None:
    fake = FakeSpan03(video_frames=3)
    with Span03(API_KEY, http_client=fake.sync_client()) as client:
        analysis = client.analyze_video(
            b"\x00\x00\x00\x18ftypmp42",
            WATCHES,
            fps=5.0,
            poll_interval=0.0,
        )
        assert len(analysis.frames) == 3
        frame0 = client.get_stream_frame(analysis.video_id, 0)
        assert frame0.startswith(b"\xff\xd8")
        ask = client.ask_video(analysis.video_id, 0.4, "number:how many cups")
        assert ask.t == 0.4
        assert ask.answer.value == 1.2


async def test_http_video_job_failure_raises() -> None:
    fake = FakeSpan03(video_frames=5, video_error_after=2)
    client = make_client(fake)
    with pytest.raises(Span03Error, match="corrupt video stream"):
        await client.analyze_video(b"\x00\x00\x00\x18ftypmp42", WATCHES, poll_interval=0.0)


# Structured watches JSON, filters, recording/replay & client.live.connect -----


async def test_client_live_connect_full_lifecycle_and_ask() -> None:
    def script(watch: dict[str, Any], index: int, t: float) -> dict[str, Any]:
        if watch.get("text") == "is anyone holding a box?":
            return {"value": True, "conf": 0.95}
        return {}

    fake = FakeSpan03(script=script)
    assert OpenWatch is AsyncSpan03
    assert SyncOpenWatch is Span03
    client = make_client(fake)

    watches = {
        "door_open": {"type": "yes_no", "text": "the door is open"},
        "light": {"type": "choice", "text": "traffic light", "options": ["red", "green"]},
    }
    async with client.live.connect(watches=watches) as conn:
        await conn.send(jpeg(640, 360))
        await conn.send(jpeg(640, 360))
        r0 = await conn.receive()
        r1 = await conn.receive()
        ask_res = await conn.ask("yes_no:is anyone holding a box?")
        assert r0 is not None
        assert r0.frame == 0
        assert r1 is not None
        assert r1.frame == 1
        assert ask_res.answer.value is True
        assert conn.stream_id == "st_fake_1"

    assert conn.closed is True
    assert await conn.receive() is None
    assert "POST /v1/streams" in fake.calls
    assert "WS /v1/streams/st_fake_1/ws" in fake.calls
    assert "DELETE /v1/streams/st_fake_1" in fake.calls


async def test_client_live_connect_eager_open_and_async_iter() -> None:
    fake = FakeSpan03()
    client = make_client(fake)

    conn = await client.live.connect(
        watches={"door": {"type": "yes_no", "text": "door open"}},
        width=640,
        height=360,
    )
    assert conn.stream_id == "st_fake_1"
    await conn.send(jpeg(640, 360), t=0.0)
    await conn.send(jpeg(640, 360), t=0.2)
    await conn.close()

    results = [r async for r in conn]
    assert [r.frame for r in results] == [0, 1]
    assert fake.ws_connections == 1


async def test_404_with_dynamic_watches_fails_instead_of_silently_dropping_watches() -> None:
    from openwatch.client import StreamNotFoundError

    fake = FakeSpan03(ws_direct_only=True)
    client = make_client(fake)

    with pytest.raises(StreamNotFoundError, match="dynamic watches"):
        async with client.live.connect(
            watches={"door": {"type": "yes_no", "text": "door open"}},
            model="mock-shelf",
        ) as conn:
            await conn.send(jpeg(640, 360))

    assert "POST /v1/streams" in fake.calls
    assert fake.ws_connections == 0

    async with client.live.connect(model="mock-shelf", ws_direct=True) as conn:
        await conn.send(jpeg(640, 360))
        res = await conn.receive()
        assert res is not None
        assert res.frame == 0

    assert any(c.startswith("WS /v1/streams/ap_") for c in fake.calls)
    assert any(c.startswith("DELETE /v1/streams/ap_") for c in fake.calls)


async def test_live_connect_wakes_receive_on_background_fatal_ws_close() -> None:
    fake = FakeSpan03(ws_close_after=1, ws_close_code=4001, ws_close_reason="unauthorized")
    client = make_client(fake)

    conn = await client.live.connect(watches={"door": {"type": "yes_no", "text": "door open"}})
    await conn.send(jpeg(640, 360))
    first = await conn.receive()
    assert first is not None
    assert first.frame == 0
    with pytest.raises(AuthenticationError):
        await conn.receive()
    with pytest.raises(AuthenticationError):
        await conn.receive_event()
    await conn.close()


async def test_client_live_connect_filters_signals_events_timeline_and_record_replay(
    tmp_path: Path,
) -> None:
    def script(watch: dict[str, Any], index: int, t: float) -> dict[str, Any]:
        if watch.get("name") == "door_open":
            # Single-frame glitch at index 0 should be debounced; sustained True at 2..4 fires.
            return {"value": index in (0, 2, 3, 4), "conf": 0.95}
        if watch.get("name") == "enters":
            # Fires at index 0 (t=0.0), index 1 (t=0.4, throttled), index 3 (t=1.2, admitted).
            return {"fired": index in (0, 1, 3), "conf": 0.9}
        return {}

    fake = FakeSpan03(script=script)
    client = make_client(fake)
    watches = {
        "door_open": {"type": "yes_no", "text": "the door is open"},
        "enters": {"type": "moment", "text": "someone enters"},
    }
    filters = {
        "door_open": {"debounce": 0.4},
        "enters": {"throttle": 1.0},
    }
    rec_path = tmp_path / "live_run.jsonl"

    with pytest.raises(ValueError, match="unknown watch names"):
        client.live.connect(watches=watches, filters={"typo": {"debounce": 0.5}})

    async with client.live.connect(
        watches=watches,
        filters=filters,
        record=rec_path,
        queue_policy="block",
    ) as conn:
        for i in range(5):
            await conn.send(jpeg(640, 360), t=round(i * 0.4, 3))

    filtered = [ev async for ev in conn.events()]
    fired = [ev for ev in filtered if isinstance(ev, EventFired)]
    started = [ev for ev in filtered if isinstance(ev, StateStarted)]
    ended = [ev for ev in filtered if isinstance(ev, StateEnded)]

    assert len(fired) == 2
    assert round(fired[1].t - fired[0].t, 3) == 1.2
    assert len(started) == 1
    assert started[0].name == "door_open"
    assert len(ended) == 1
    assert ended[0].reason == "session_ended"

    raw_results = [r async for r in conn]
    assert len(raw_results) == 5

    assert "door_open" in conn.signals
    assert "enters" in conn.timeline.to_text()
    assert "door_open" in conn.timeline.to_text()

    # Wire payload stays pure watches with zero client filter fields.
    assert len(fake.open_bodies) == 1
    assert fake.open_bodies[0]["watches"] == [
        {"name": "door_open", "type": "yes_no", "text": "the door is open"},
        {"name": "enters", "type": "moment", "text": "someone enters"},
    ]

    # Recording replays cleanly offline with re-tuned filters.
    replayed = replay(rec_path, options={"door_open": {"debounce": 0.0}})
    assert any(isinstance(e, StateStarted) and e.name == "door_open" for e in replayed.events)


async def test_live_connect_max_fps_transform_and_ring_buffer() -> None:
    def script(watch: dict[str, Any], index: int, t: float) -> dict[str, Any]:
        if watch["name"] == "door_open":
            return {"value": t >= 0.4, "conf": 0.95, "probs": {"yes": 0.95 if t >= 0.4 else 0.05}}
        return {}

    fake = FakeSpan03(script=script)
    client = make_client(fake)
    transform_calls: list[int] = []

    def step1(tag: int) -> tuple[int, bytes] | None:
        transform_calls.append(tag)
        # Skip frame tag 100 as a motion-gate example.
        if tag == 100:
            return None
        return (tag, jpeg(640, 360))

    async def step2(item: tuple[int, bytes]) -> bytes:
        return item[1]

    async with client.live.connect(
        watches={"door_open": {"type": "yes_no", "text": "the door is open"}},
        filters={"door_open": {"debounce": 0.0}},
        fps=5.0,
        max_fps=5.0,
        transform=[step1, step2],
        ring_seconds=10.0,
        queue_policy="block",
    ) as conn:
        assert conn.ring is not None
        assert conn.max_fps == 5.0

        # Simulate a 30fps stream (0.0 .. 0.6s): only 0.0, 0.2, 0.4, 0.6 pass the 5fps gate,
        # and transform is NEVER called for skipped frames.
        sent_flags: list[bool] = []
        for i in range(19):  # 0/30 .. 18/30 = 0.6s
            t = round(i / 30.0, 6)
            assert conn.should_send(t) == (i in (0, 6, 12, 18))
            sent_flags.append(await conn.send(i, t=t))
        assert [i for i, ok in enumerate(sent_flags) if ok] == [0, 6, 12, 18]
        assert transform_calls == [0, 6, 12, 18]

        # Dynamically switch to 10fps at runtime (e.g. after event detected).
        conn.max_fps = 10.0
        assert await conn.send(99, t=0.65) is False  # < 0.1s after 0.6
        # Returning None from transform skips without advancing pacing anchor.
        assert await conn.send(100, t=0.70) is False
        assert await conn.send(101, t=0.71) is True
        assert transform_calls == [0, 6, 12, 18, 100, 101]

        # Built-in FrameSync ring holds every sent frame indexed by t.
        assert len(conn.ring) == 5
        snap = conn.ring.at(0.4)
        assert snap is not None
        assert snap.t == 0.4
        await conn.receive()

    assert conn.values["door_open"] is True
    events = [ev async for ev in conn.events()]
    started = [ev for ev in events if isinstance(ev, StateStarted) and ev.name == "door_open"]
    assert len(started) == 1
    assert started[0].t == 0.4
    assert conn.ring is not None
    assert conn.ring.at(started[0].t) is not None

    with pytest.raises(ValueError, match="max_fps"):
        conn.max_fps = 0.0


async def test_opencv_source_transform_runs_after_sampling() -> None:
    from openwatch import OpenCVSource

    class _FakeCap:
        def __init__(self) -> None:
            self.i = 0

        def read(self) -> tuple[bool, Any]:
            if self.i >= 3:
                return False, None
            val = self.i
            self.i += 1
            return True, val

    seen: list[int] = []

    def transform(val: int) -> bytes | None:
        seen.append(val)
        if val == 1:
            return None  # skip middle frame
        return jpeg(320, 240)

    source = OpenCVSource(_FakeCap(), live=False)
    frames = [f async for f in source.frames(fps=10.0, transform=transform)]
    assert seen == [0, 1, 2]
    assert len(frames) == 2
    assert [f.t for f in frames] == [0.0, 0.1]
