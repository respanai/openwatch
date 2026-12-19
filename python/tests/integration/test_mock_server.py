"""End-to-end integration tests against the shared ``spec/mock-server/server.mjs``.

Spawns ``node ../spec/mock-server/server.mjs --port 0`` and exercises all 10
cross-SDK scenarios plus Python-specific regressions.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
import time
from collections.abc import Generator
from pathlib import Path
from typing import Any

import httpx
import pytest

from fakes.vp9 import synthetic_vp9_delta, synthetic_vp9_keyframe
from openwatch._websocket import WebSocketConnection, default_ws_connect, handshake_error
from openwatch.api import OpenWatch
from openwatch.errors import OpenWatchError
from openwatch.events import SignalEvent, StateEnded, Verification
from openwatch.signals.verify import VerifierContext
from openwatch.transport import MAX_EVENT_QUEUE, MAX_RESULT_QUEUE

MOCK_SERVER_PATH = Path(__file__).resolve().parents[3] / "spec" / "mock-server" / "server.mjs"

pytestmark = [
    pytest.mark.skipif(
        shutil.which("node") is None, reason="node is required for spec mock server"
    ),
    pytest.mark.skipif(not MOCK_SERVER_PATH.exists(), reason="spec/mock-server/server.mjs missing"),
]


@pytest.fixture(scope="module")
def mock_server_url() -> Generator[str, None, None]:
    """Start the shared Node.js spec mock server on an ephemeral port."""
    proc = subprocess.Popen(
        ["node", str(MOCK_SERVER_PATH), "--port", "0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    try:
        ready_line = proc.stdout.readline()
        assert ready_line.startswith("READY "), f"unexpected mock server output: {ready_line!r}"
        info = json.loads(ready_line.removeprefix("READY ").strip())
        url = str(info["url"])
        yield url
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5.0)
        proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()


async def _inspect(base_url: str, stream_id: str) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=5.0) as hc:
        resp = await hc.get(f"{base_url}/_inspect/{stream_id}")
        resp.raise_for_status()
        return dict(resp.json())


async def _reset(base_url: str) -> None:
    async with httpx.AsyncClient(timeout=5.0) as hc:
        resp = await hc.post(f"{base_url}/_reset")
        resp.raise_for_status()


def _default_questions() -> list[dict[str, Any]]:
    return [
        {"id": "door", "text": "is the door open?", "type": "yes_no"},
        {"id": "people", "text": "how many people?", "type": "count"},
    ]


@pytest.mark.asyncio
async def test_mock_scenario_normal(mock_server_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Scenario: normal — validates VP9 framing, monotonic seqs, results, and clean close."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)
    delta = synthetic_vp9_delta()

    monkeypatch.setenv("OPENWATCH_BASE_URL", mock_server_url)
    async with OpenWatch(api_key="test-key") as client:
        stream = await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "normal"},
        )
        assert stream.state == "open"
        assert stream.error is None

        assert await stream.send_vp9(kf) == 0
        assert await stream.send_vp9(delta) == 1
        assert await stream.send_vp9(delta) == 2
        assert await stream.send_vp9(delta) == 3

        seqs: list[int] = []
        for _ in range(4):
            res = await stream.receive(wait_s=3.0)
            assert res is not None
            seqs.append(res["seq"])
        assert seqs == [0, 1, 2, 3]

        await stream.close()
        assert stream.state == "closed"
        assert stream.error is None
        assert await stream.receive(wait_s=1.0) is None

        info = await _inspect(mock_server_url, stream.stream_id)
        assert info["deleted"] is True
        assert info["vp9_errors"] == []
        assert info["out_of_order_seqs"] == []
        assert info["received_seqs"] == [0, 1, 2, 3]


@pytest.mark.asyncio
async def test_mock_scenario_drop_1011_once(mock_server_url: str) -> None:
    """Scenario: drop_1011_once — reconnects with keyframe replay, zero duplicates."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)
    delta = synthetic_vp9_delta()

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "drop_1011_once", "hold_seconds": 5},
        ) as stream,
    ):
        assert await stream.send_vp9(kf) == 0
        r0 = await stream.receive(wait_s=3.0)
        assert r0 is not None
        assert r0["seq"] == 0

        # Frame 1 triggers 1011 drop on first attach; client replays [0, 1] on reattach.
        assert await stream.send_vp9(delta) == 1
        r1 = await stream.receive(wait_s=5.0)
        assert r1 is not None
        assert r1["seq"] == 1

        assert await stream.send_vp9(delta) == 2
        r2 = await stream.receive(wait_s=3.0)
        assert r2 is not None
        assert r2["seq"] == 2

        info = await _inspect(mock_server_url, stream.stream_id)
        assert info["attach_count"] == 2
        assert info["vp9_errors"] == []
        assert info["out_of_order_seqs"] == []
        assert info["post_reconnect_duplicate_seqs"] == []


@pytest.mark.asyncio
async def test_mock_scenario_replay_duplicate_result_p4(mock_server_url: str) -> None:
    """Scenario: replay_duplicate_result — drops duplicate seq=0 before delivery & filters."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)
    delta = synthetic_vp9_delta()

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            filters={"door": {"debounce": 0.2}},
            metadata={"scenario": "replay_duplicate_result", "hold_seconds": 5},
        ) as stream,
    ):
        assert await stream.send_vp9(kf, t_ms=0) == 0
        r0 = await stream.receive(wait_s=3.0)
        assert r0 is not None
        assert r0["seq"] == 0

        # Frame 1 drops WS; on reattach server intentionally re-sends result seq=0 then seq=1.
        assert await stream.send_vp9(delta, t_ms=200) == 1
        r1 = await stream.receive(wait_s=5.0)
        assert r1 is not None
        # duplicate seq=0 MUST have been dropped!
        assert r1["seq"] == 1

        assert await stream.send_vp9(delta, t_ms=400) == 2
        r2 = await stream.receive(wait_s=3.0)
        assert r2 is not None
        assert r2["seq"] == 2

        # Timeline observations must have strictly increasing timestamps (no backward t=0.0).
        obs_times = [o.t for o in stream.timeline._observations]
        assert obs_times == sorted(obs_times)
        assert obs_times.count(0.0) == 1


@pytest.mark.asyncio
async def test_mock_scenario_ack_then_drop_loop_p3(mock_server_url: str) -> None:
    """Scenario: ack_then_drop_loop — hold deadline does NOT reset on reattach ack."""
    await _reset(mock_server_url)
    start = time.monotonic()

    async with OpenWatch(api_key="test-key", base_url=mock_server_url) as client:
        stream = await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "ack_then_drop_loop", "hold_seconds": 0.4},
        )
        try:
            with pytest.raises(OpenWatchError) as exc_info:
                await stream.receive(wait_s=5.0)
            assert exc_info.value.code == "transport"
            assert stream.state == "failed"
            assert stream.error is exc_info.value

            # error is preserved on subsequent receive() calls.
            with pytest.raises(OpenWatchError) as exc_info2:
                await stream.receive(wait_s=1.0)
            assert exc_info2.value is stream.error

            # sending fails immediately once failed.
            with pytest.raises(OpenWatchError):
                await stream.send_vp9(synthetic_vp9_keyframe(320, 240))
        finally:
            await stream.close()

    elapsed = time.monotonic() - start
    assert 0.3 <= elapsed < 3.0, f"ack_then_drop_loop should expire near 0.4s, took {elapsed:.2f}s"


@pytest.mark.asyncio
async def test_mock_scenario_fatal_on_connect_4001_p5(mock_server_url: str) -> None:
    """Scenario: fatal_on_connect_4001 — connect() fails on 4001 and DELETEs the stream."""
    await _reset(mock_server_url)
    seen_ids: list[str] = []

    async def tracking_ws_connect(url: str) -> WebSocketConnection:
        # Extract stream_id from /v1/streams/<id>/ws
        seen_ids.append(url.split("/v1/streams/")[1].split("/ws")[0])
        return await default_ws_connect(url)

    async with OpenWatch(
        api_key="test-key", base_url=mock_server_url, ws_connect=tracking_ws_connect
    ) as client:
        with pytest.raises(OpenWatchError) as exc_info:
            await client.connect(
                questions=_default_questions(),
                metadata={"scenario": "fatal_on_connect_4001"},
            )
        assert exc_info.value.code == "unauthorized"

    assert len(seen_ids) == 1
    info = await _inspect(mock_server_url, seen_ids[0])
    assert info["deleted"] is True


@pytest.mark.asyncio
async def test_mock_scenario_clean_close_1000_p1(mock_server_url: str) -> None:
    """Scenario: clean_close_1000 — transitions to closed and rejects sends."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)
    delta = synthetic_vp9_delta()

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "clean_close_1000"},
        ) as stream,
    ):
        with pytest.raises(TimeoutError):
            await stream.receive(wait_s=0)
        with pytest.raises(TimeoutError):
            await stream.receive_event(wait_s=0.002)
        assert await stream.send_vp9(kf) == 0
        assert await stream.send_vp9(delta) == 1

        r0 = await stream.receive(wait_s=3.0)
        r1 = await stream.receive(wait_s=3.0)
        assert r0 is not None
        assert r0["seq"] == 0
        assert r1 is not None
        assert r1["seq"] == 1

        # Next receive sees clean end (None), state == "closed", error is None.
        assert await stream.receive(wait_s=3.0) is None
        assert stream.state == "closed"
        assert stream.error is None

        # subsequent send_vp9 / send_image MUST fail immediately.
        with pytest.raises(OpenWatchError) as exc_info:
            await stream.send_vp9(delta)
        assert exc_info.value.code == "closed"

        with pytest.raises(OpenWatchError) as exc_info2:
            await stream.send_image(b"\xff\xd8\xff\xd9")
        assert exc_info2.value.code == "closed"


@pytest.mark.asyncio
async def test_mock_scenario_bad_answer_p2(mock_server_url: str) -> None:
    """Scenario: bad_answer — malformed answer values fail stream with protocol_error."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "bad_answer"},
        ) as stream,
    ):
        assert await stream.send_vp9(kf) == 0
        with pytest.raises(OpenWatchError) as exc_info:
            await stream.receive(wait_s=3.0)
        assert exc_info.value.code == "protocol_error"
        assert stream.state == "failed"
        assert stream.error is exc_info.value
        # sending fails immediately once failed.
        with pytest.raises(OpenWatchError):
            await stream.send_vp9(synthetic_vp9_delta())


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["malformed_message", "server_error"])
async def test_terminal_protocol_error(mock_server_url: str, scenario: str) -> None:
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=[{"id": "q", "text": "is it there?", "type": "yes_no"}],
            metadata={"scenario": scenario},
        ) as stream,
    ):
        assert await stream.send_vp9(kf) == 0
        with pytest.raises(OpenWatchError) as exc_info:
            await stream.receive(wait_s=3.0)
        assert exc_info.value.code == "protocol_error"
        assert stream.state == "failed"
        assert stream.error is exc_info.value


@pytest.mark.asyncio
async def test_mock_scenario_cold_start_429_p9(mock_server_url: str) -> None:
    """Scenario: cold_start_429 — retries HTTP 429 on POST /v1/streams and succeeds."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "cold_start_429", "cold_start_key": "py_test_429"},
        ) as stream,
    ):
        assert stream.state == "open"
        assert await stream.send_vp9(kf) == 0
        r0 = await stream.receive(wait_s=3.0)
        assert r0 is not None
        assert r0["seq"] == 0


@pytest.mark.asyncio
async def test_mock_scenario_permanent_4001_on_reconnect_p16(mock_server_url: str) -> None:
    """Scenario: permanent_4001_on_reconnect — fails fast on 4001 during reconnect."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)
    start = time.monotonic()

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "permanent_4001_on_reconnect", "hold_seconds": 60},
        ) as stream,
    ):
        assert await stream.send_vp9(kf) == 0
        with pytest.raises(OpenWatchError) as exc_info:
            await stream.receive(wait_s=5.0)
        assert exc_info.value.code == "unauthorized"
        assert stream.state == "failed"
        assert stream.error is exc_info.value

        with pytest.raises(OpenWatchError):
            await stream.send_vp9(synthetic_vp9_delta())

    elapsed = time.monotonic() - start
    assert elapsed < 3.0, f"permanent 4001 should fail fast, took {elapsed:.2f}s"


@pytest.mark.asyncio
async def test_send_vp9_never_drops_encoded_frames_with_max_fps_p6(mock_server_url: str) -> None:
    """set_max_fps makes should_send() advisory; send_vp9() never drops encoded VP9 frames."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)
    delta = synthetic_vp9_delta()

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=_default_questions(),
            max_fps=0.5,  # 2 seconds between paced frames
            metadata={"scenario": "normal"},
        ) as stream,
    ):
        assert stream.should_send() is True
        assert await stream.send_vp9(kf) == 0
        # Advisory should_send() reports False immediately after send...
        assert stream.should_send() is False
        # ...but send_vp9() MUST NOT drop already-encoded delta frames!
        assert await stream.send_vp9(delta) == 1
        assert await stream.send_vp9(delta) == 2

        seqs = []
        for _ in range(3):
            r = await stream.receive(wait_s=3.0)
            assert r is not None
            seqs.append(r["seq"])
        assert seqs == [0, 1, 2]


@pytest.mark.asyncio
async def test_reattach_503_and_429_are_retried_py1(mock_server_url: str) -> None:
    """HTTP 503 and 429 on reattach upgrade are retried, not fatal."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)
    delta = synthetic_vp9_delta()

    connect_calls = 0

    async def flaky_ws_connect(url: str) -> WebSocketConnection:
        nonlocal connect_calls
        connect_calls += 1
        if connect_calls == 2:
            raise handshake_error(503, {})
        if connect_calls == 3:
            raise handshake_error(429, {})
        return await default_ws_connect(url)

    async with (
        OpenWatch(
            api_key="test-key",
            base_url=mock_server_url,
            ws_connect=flaky_ws_connect,
        ) as client,
        await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "drop_1011_once", "hold_seconds": 5},
        ) as stream,
    ):
        assert await stream.send_vp9(kf) == 0
        r0 = await stream.receive(wait_s=3.0)
        assert r0 is not None
        assert r0["seq"] == 0

        # Frame 1 triggers 1011 drop -> reattach attempt #2 gets 4503, #3 gets 4029, #4 succeeds!
        assert await stream.send_vp9(delta) == 1
        r1 = await stream.receive(wait_s=5.0)
        assert r1 is not None
        assert r1["seq"] == 1
        assert connect_calls == 4


@pytest.mark.asyncio
async def test_close_after_client_aclose_still_deletes_stream_py2(mock_server_url: str) -> None:
    """Calling stream.close() after client.aclose() still sends DELETE /v1/streams/{id}."""
    await _reset(mock_server_url)
    client = OpenWatch(api_key="test-key", base_url=mock_server_url)
    stream = await client.connect(
        questions=_default_questions(),
        metadata={"scenario": "normal"},
    )
    stream_id = stream.stream_id
    # Close the parent client FIRST.
    await client.aclose()
    # Now close the stream — DELETE must still reach the server via fallback HTTP client!
    await stream.close()

    info = await _inspect(mock_server_url, stream_id)
    assert info["deleted"] is True


@pytest.mark.asyncio
async def test_ws_connect_timeout_enforced_p12(mock_server_url: str) -> None:
    """Stalled WS connect times out promptly and DELETEs the created stream."""
    await _reset(mock_server_url)
    seen_ids: list[str] = []

    async def hanging_ws_connect(url: str) -> WebSocketConnection:
        seen_ids.append(url.split("/v1/streams/")[1].split("/ws")[0])
        await asyncio.sleep(30.0)
        raise AssertionError("unreachable")

    start = time.monotonic()
    async with OpenWatch(
        api_key="test-key",
        base_url=mock_server_url,
        ws_connect=hanging_ws_connect,
        ws_connect_timeout_s=0.25,
    ) as client:
        with pytest.raises(OpenWatchError) as exc_info:
            await client.connect(
                questions=_default_questions(),
                metadata={"scenario": "normal"},
            )
        assert exc_info.value.code == "transport"

    elapsed = time.monotonic() - start
    assert elapsed < 2.0, f"connect timeout should fire near 0.25s, took {elapsed:.2f}s"
    assert len(seen_ids) == 1
    info = await _inspect(mock_server_url, seen_ids[0])
    assert info["deleted"] is True


@pytest.mark.asyncio
async def test_bounded_queues_preserve_terminal_state_ended_p8(mock_server_url: str) -> None:
    """Result and event queues are bounded at 1024 and never drop final StateEnded events."""
    await _reset(mock_server_url)
    kf = synthetic_vp9_keyframe(640, 480)
    delta = synthetic_vp9_delta()

    async with OpenWatch(api_key="test-key", base_url=mock_server_url) as client:
        stream = await client.connect(
            questions=[{"id": "door", "text": "is the door open?", "type": "yes_no"}],
            filters={"door": {"debounce": 0.0}},
            metadata={"scenario": "normal"},
        )
        assert stream._result_queue.maxsize == MAX_RESULT_QUEUE
        assert stream._event_queue.maxsize == MAX_EVENT_QUEUE

        # Open a state ("door" -> True on seq=1).
        await stream.send_vp9(kf)
        await stream.send_vp9(delta)
        r0 = await stream.receive(wait_s=3.0)
        r1 = await stream.receive(wait_s=3.0)
        assert r0 is not None
        assert r1 is not None

        # Artificially fill the event queue to capacity before closing.
        for _ in range(MAX_EVENT_QUEUE + 10):
            stream._event_queue.push(
                StateEnded(
                    t=0.0,
                    name="dummy",
                    source="test",
                    id="dummy-1",
                    value=True,
                    start_t=0.0,
                    peak_conf=1.0,
                    reason="changed",
                )
            )
        assert stream._event_queue.qsize() == MAX_EVENT_QUEUE

        await stream.close()
        drained = [ev async for ev in stream.events()]
        assert len(drained) == MAX_EVENT_QUEUE + 1
        assert drained[-1].name == "door"
        assert any(
            isinstance(ev, StateEnded) and ev.name == "door" and ev.reason == "stream_ended"
            for ev in drained
        )


async def test_required_verification_before_delivery(mock_server_url: str) -> None:
    seen: list[str] = []

    async def reject(event: SignalEvent, context: VerifierContext) -> Verification:
        await asyncio.sleep(0.01)
        seen.append(event.name)
        return Verification(passed=False, source="review")

    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=[{"id": "door", "type": "yes_no", "text": "Open?"}],
            filters={"door": {"debounce": 0}},
        ) as stream,
    ):
        stream.signal("door").verify(reject, require=True)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        for seq in range(2):
            result = await stream.receive(wait_s=2)
            assert result is not None
            assert result["seq"] == seq
        assert seen == ["door"]
    assert await stream.receive_event(wait_s=0.1) is None
    assert not stream.timeline.events()


@pytest.mark.parametrize("image", [True, False])
async def test_cancelled_blocked_send_preserves_sequence(
    mock_server_url: str, image: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=[{"id": "door", "text": "Open?", "type": "yes_no"}]
        ) as stream,
    ):
        # Force backpressure without depending on OS socket buffers.
        frame = synthetic_vp9_keyframe(640, 480)
        with monkeypatch.context() as m:
            m.setattr(stream._cmd_queue, "full", lambda: True)
            task = asyncio.create_task(
                stream.send_image(b"jpeg") if image else stream.send_vp9(frame)
            )
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert not stream._log._timestamps
        assert stream._log._next_image_seq == 0
        assert await stream.send_vp9(frame) == 0


async def test_stream_ids_are_single_path_segments() -> None:
    seen: list[bytes] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.raw_path)
        return httpx.Response(200, json={})

    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http,
        OpenWatch(
            api_key="test", base_url="https://example.test/prefix", http_client=http
        ) as client,
    ):
        await client.get_stream("a/../b?#")
        await client.delete_stream("a/../b?#")
        await client._delete_stream_best_effort("a/../b?#")
        with pytest.raises(OpenWatchError):
            await client.delete_stream("..")
    assert seen == [b"/prefix/v1/streams/a%2F..%2Fb%3F%23"] * 3


async def test_two_boxes(mock_server_url: str) -> None:
    async with (
        OpenWatch(api_key="test-key", base_url=mock_server_url) as client,
        await client.connect(
            questions=[{"id": "objects", "text": "where?", "type": {"boxes": {"heatmap": False}}}],
            metadata={"scenario": "two_boxes"},
        ) as stream,
    ):
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        assert await stream.receive(wait_s=3) is not None
        with pytest.raises(OpenWatchError, match="cannot mix"):
            await stream.send_image(b"x")
        boxes = stream.values["objects"]
        assert len(boxes) == 2
        assert boxes[1]["x0"] == 0.5


async def test_fatal_close_during_drain(mock_server_url: str) -> None:
    async with OpenWatch(api_key="test-key", base_url=mock_server_url) as client:
        stream = await client.connect(
            questions=_default_questions(), metadata={"scenario": "credits_during_drain"}
        )
        await stream.close()
        assert stream.error is not None
        assert stream.error.code == "out_of_credits"
        for read in (stream.receive, stream.receive_event, stream.receive):
            with pytest.raises(OpenWatchError) as exc:
                await read(wait_s=0)
            assert exc.value is stream.error


async def test_acks_every_32_results_and_once_more_before_end(mock_server_url: str) -> None:
    """The cursor is acked at 32 results without waiting for the timer, and flushed before end."""
    async with OpenWatch(api_key="test-key", base_url=mock_server_url) as client:
        stream = await client.connect(questions=_default_questions(), ack_interval_s=30.0)
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        for _ in range(39):
            await stream.send_vp9(synthetic_vp9_delta())
        for seq in range(40):
            res = await stream.receive(wait_s=3.0)
            assert res is not None
            assert res["seq"] == seq
        await stream.close()
        assert stream.error is None
        info = await _inspect(mock_server_url, stream.stream_id)
    # N means "every result below N": the last result seq + 1.
    assert info["client_messages"] == [
        {"type": "ack", "seq": 32},
        {"type": "ack", "seq": 40},
        {"type": "end"},
    ]


async def test_ack_window_warning_does_not_end_the_stream(mock_server_url: str) -> None:
    async with OpenWatch(api_key="test-key", base_url=mock_server_url) as client:
        stream = await client.connect(
            questions=_default_questions(), metadata={"scenario": "ack_window_warning"}
        )
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        assert [(await stream.receive(wait_s=3.0) or {}).get("seq") for _ in range(2)] == [0, 1]
        assert stream.state == "open"
        await stream.close()
        assert stream.state == "closed"
        assert stream.error is None


async def test_close_4408_is_final_and_keeps_its_reason(mock_server_url: str) -> None:
    async with OpenWatch(api_key="test-key", base_url=mock_server_url) as client:
        stream = await client.connect(
            questions=_default_questions(), metadata={"scenario": "close_4408", "hold_seconds": 5}
        )
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        await stream.send_vp9(synthetic_vp9_delta())
        assert (await stream.receive(wait_s=3.0) or {}).get("seq") == 0
        with pytest.raises(OpenWatchError) as exc:
            await stream.receive(wait_s=3.0)
        assert exc.value.code == "ack_timeout"
        assert not exc.value.retryable
        assert "no ack for 60 s" in str(exc.value)
        assert stream.state == "failed"
        await stream.close()
        info = await _inspect(mock_server_url, stream.stream_id)
        assert info["attach_count"] == 1


async def test_unknown_close_code_reattaches_with_the_ack_cursor(mock_server_url: str) -> None:
    async with OpenWatch(api_key="test-key", base_url=mock_server_url) as client:
        stream = await client.connect(
            questions=_default_questions(),
            metadata={"scenario": "unknown_close_once", "hold_seconds": 5},
        )
        await stream.send_vp9(synthetic_vp9_keyframe(640, 480))
        assert (await stream.receive(wait_s=3.0) or {}).get("seq") == 0
        await stream.send_vp9(synthetic_vp9_delta())
        assert (await stream.receive(wait_s=5.0) or {}).get("seq") == 1
        await stream.close()
        assert stream.error is None
        info = await _inspect(mock_server_url, stream.stream_id)
    assert info["attach_count"] == 2
    assert info["attach_acks"] == [0, 1]
