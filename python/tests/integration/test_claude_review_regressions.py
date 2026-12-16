"""Regression tests for verified Claude SDK review findings (H1-H17, M2, M5, M16, M20)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from fakes.span03 import API_KEY, JPEG, FakeSpan03
from openwatch import (
    AsyncSpan03,
    Condition,
    Frame,
    FrameAnswered,
    LeaseState,
    Recording,
    RetryPolicy,
    StateStarted,
)
from openwatch.client import (
    FrameResult,
    TransportError,
    WebSocketClosed,
)
from openwatch.client.ws import _WebsocketsAdapter, _ws_closed_from_handshake_exc
from openwatch.events import EventHub
from openwatch.handlers import HandlerRegistry
from openwatch.session import Lease
from openwatch.session.transport import AnsweredFrame, WebSocketTransport
from openwatch.watches import coerce_watch

WATCHES = [Condition("the door is open", name="door")]


def _noop_state(_state: LeaseState, _prev: LeaseState, _reason: str) -> None:
    return None


def make_client(fake: FakeSpan03, *, retry: RetryPolicy | None = None) -> AsyncSpan03:
    client = AsyncSpan03(
        API_KEY,
        retry=retry or RetryPolicy(max_retries=2, backoff_base=0.01, backoff_max=0.05),
        http_client=fake.async_client(),
        ws_connector=fake.ws_connect,
    )

    async def no_sleep(_seconds: float) -> None:
        await asyncio.sleep(0)

    client._sleep = no_sleep  # pyright: ignore[reportPrivateUsage]
    return client


async def test_h1_unknown_close_code_fails_fast_and_repeated_drops_are_bounded() -> None:
    fake = FakeSpan03()
    connects = 0

    async def drop_1002(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        nonlocal connects
        connects += 1
        conn = await fake.ws_connect(url, headers, subprotocols)
        await conn.close(1002, "protocol_error")
        return conn

    client = make_client(fake)
    client._ws_connector = drop_1002  # pyright: ignore[reportPrivateUsage]
    errors: list[BaseException] = []
    lease = Lease(
        client,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=_noop_state,
        transport="ws",
        on_error=errors.append,
    )
    await lease.open(640, 360)
    await asyncio.sleep(0.05)
    assert connects == 1
    assert len(errors) == 1
    assert isinstance(errors[0], TransportError)
    await lease.close()

    drops = 0

    async def always_drop_1006(
        url: str, headers: Mapping[str, str], subprotocols: Sequence[str]
    ) -> Any:
        nonlocal drops
        drops += 1
        conn = await fake.ws_connect(url, headers, subprotocols)
        if drops == 1:
            await conn.close(1006, "net_drop")
            return conn
        orig_recv = conn.recv
        probe_done = False

        async def flaky_recv() -> str | bytes:
            nonlocal probe_done
            if not probe_done:
                probe_done = True
                return await orig_recv()
            raise WebSocketClosed(1006, "net_drop_again")

        conn.recv = flaky_recv  # type: ignore[method-assign]
        return conn

    client2 = make_client(fake, retry=RetryPolicy(max_retries=2, backoff_base=0.001))
    client2._ws_connector = always_drop_1006  # pyright: ignore[reportPrivateUsage]
    errors2: list[BaseException] = []
    lease2 = Lease(
        client2,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=_noop_state,
        transport="ws",
        on_error=errors2.append,
    )
    await lease2.open(640, 360)
    for _ in range(40):
        if errors2:
            break
        await asyncio.sleep(0.01)
    assert errors2, "repeated drops without answers must terminate with a fatal error"
    assert isinstance(errors2[0], TransportError)
    assert drops <= 4
    await lease2.close()


async def test_h2_cold_start_4503_retries_on_attach_and_honors_budget() -> None:
    fake = FakeSpan03()
    attempts = 0
    slept: list[float] = []

    async def warming_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts <= 5:
            raise WebSocketClosed(4503, "engine_starting retry_after=7")
        return await fake.ws_connect(url, headers, subprotocols)

    client = AsyncSpan03(
        API_KEY,
        retry=RetryPolicy(max_retries=2, cold_start_timeout=120.0),
        http_client=fake.async_client(),
        ws_connector=warming_ws,
    )

    async def record_sleep(seconds: float) -> None:
        slept.append(seconds)
        await asyncio.sleep(0)

    client._sleep = record_sleep  # pyright: ignore[reportPrivateUsage]
    lease = Lease(
        client,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=_noop_state,
        transport="ws",
    )
    await lease.open(640, 360)
    assert attempts == 6
    assert slept == [7.0, 7.0, 7.0, 7.0, 7.0]
    await lease.close()


async def test_h3_invalid_frame_does_not_leak_inflight_slot() -> None:
    fake = FakeSpan03()
    client = make_client(fake)
    answered: list[float] = []
    lease = Lease(
        client,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=_noop_state,
        transport="ws",
        queue_policy="block",
        queue_max=1,
        on_answer=lambda item: answered.append(item.frame.t),
    )
    await lease.open(640, 360)
    with pytest.raises(ValueError, match="finite and >= 0"):
        await lease.submit(Frame(JPEG, t=-1.0, index=0))
    with pytest.raises(ValueError, match="finite and >= 0"):
        await lease.submit(Frame(JPEG, t=float("nan"), index=1))
    await lease.submit(Frame(JPEG, t=0.2, index=2))
    await asyncio.wait_for(lease.drain(), timeout=1.0)
    assert answered == [0.2]
    await lease.close()


async def test_h5_adapter_translates_send_and_handshake_errors() -> None:
    class _FakeRawWs:
        async def send(self, _data: Any) -> None:
            exc = RuntimeError("closed")
            exc.code = 1001  # type: ignore[attr-defined]
            exc.reason = "draining"  # type: ignore[attr-defined]
            raise exc

        async def recv(self) -> str:
            return ""

        async def close(self, code: int = 1000, reason: str = "") -> None:
            return None

    adapter = _WebsocketsAdapter(_FakeRawWs())
    with pytest.raises(WebSocketClosed) as exc_info:
        await adapter.send_bytes(b"abc")
    assert exc_info.value.code == 1001

    class _FakeResp:
        def __init__(self, status_code: int, headers: dict[str, str] | None = None) -> None:
            self.status_code = status_code
            self.headers = headers or {}

    class _FakeInvalidStatus(Exception):
        def __init__(self, status_code: int, headers: dict[str, str] | None = None) -> None:
            self.response = _FakeResp(status_code, headers)

    closed_401 = _ws_closed_from_handshake_exc(_FakeInvalidStatus(401))
    assert closed_401 is not None
    assert closed_401.code == 4001
    closed_404 = _ws_closed_from_handshake_exc(_FakeInvalidStatus(404))
    assert closed_404 is not None
    assert closed_404.code == 4004
    closed_503 = _ws_closed_from_handshake_exc(_FakeInvalidStatus(503, {"Retry-After": "12"}))
    assert closed_503 is not None
    assert closed_503.code == 4503
    assert "retry_after=12" in closed_503.reason


async def test_h6_normal_server_close_1000_does_not_open_new_stream() -> None:
    fake = FakeSpan03()
    opened: list[Any] = []

    async def tracking_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        conn = await fake.ws_connect(url, headers, subprotocols)
        opened.append(conn)
        return conn

    client = make_client(fake)
    client._ws_connector = tracking_ws  # pyright: ignore[reportPrivateUsage]
    errors: list[BaseException] = []
    lease = Lease(
        client,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=_noop_state,
        transport="ws",
        queue_policy="drop_oldest",
        on_error=errors.append,
    )
    await lease.open(640, 360)
    assert len(fake.streams) == 1
    await opened[-1].close(1000, "normal_closure")
    await asyncio.sleep(0.05)
    assert len(fake.streams) == 1
    assert len(opened) == 1
    assert not errors
    await lease.close()


async def test_h7_reconnect_mints_fresh_ws_token() -> None:
    fake = FakeSpan03()
    token_calls = 0
    opened: list[Any] = []

    async def tracking_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        conn = await fake.ws_connect(url, headers, subprotocols)
        opened.append(conn)
        return conn

    client = make_client(fake)
    client._ws_connector = tracking_ws  # pyright: ignore[reportPrivateUsage]
    orig_mint = client.create_stream_token

    async def counting_mint(stream_id: str) -> Any:
        nonlocal token_calls
        token_calls += 1
        return await orig_mint(stream_id)

    client.create_stream_token = counting_mint  # type: ignore[method-assign]

    lease = Lease(
        client,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=_noop_state,
        transport="ws",
        use_ws_token=True,
    )
    await lease.open(640, 360)
    # Initial attach uses the single-use ws_token from POST /v1/streams (no extra mint).
    assert token_calls == 0
    await opened[-1].close(1006, "drop")
    for _ in range(30):
        if token_calls >= 1:
            break
        await asyncio.sleep(0.01)
    assert token_calls >= 1
    await lease.close()


async def test_h11_live_connection_close_during_lazy_open_releases_stream() -> None:
    fake = FakeSpan03()
    ws_entered = asyncio.Event()
    ws_release = asyncio.Event()

    async def slow_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        ws_entered.set()
        await ws_release.wait()
        return await fake.ws_connect(url, headers, subprotocols)

    client = make_client(fake)
    client._ws_connector = slow_ws  # pyright: ignore[reportPrivateUsage]
    conn = await client.live.connect(watches=WATCHES)
    send_task = asyncio.create_task(conn.send(JPEG))
    await ws_entered.wait()
    close_task = asyncio.create_task(conn.close())
    await asyncio.sleep(0.01)
    ws_release.set()
    with pytest.raises(RuntimeError, match=r"detached|closed"):
        await send_task
    await close_task
    assert len(fake.streams) == 0


async def test_h14_late_answers_after_close_do_not_emit_events() -> None:
    fake = FakeSpan03(script=lambda _w, _i, _t: {"yes": True, "conf": 0.95})
    client = make_client(fake)
    async with client.live.connect(watches=WATCHES, queue_policy="block") as conn:
        await conn.send(JPEG, t=0.0)
        await conn.send(JPEG, t=0.2)

    conn._on_answer(  # pyright: ignore[reportPrivateUsage]
        AnsweredFrame(
            frame=Frame(JPEG, t=99.0, index=99),
            result=FrameResult(frame=99, t=99.0, answers=[]),
            sent_at=0.0,
            answered_at=0.0,
            dropped=0,
            stream_id="st_1",
            model="span-03",
        )
    )
    events = [e async for e in conn.events()]
    assert not any(isinstance(e, StateStarted) and e.t == 99.0 for e in events)


async def test_m5_per_frame_value_error_does_not_poison_live_connection() -> None:
    fake = FakeSpan03()
    client = make_client(fake)
    async with client.live.connect(watches=WATCHES, width=640, height=360) as conn:
        with pytest.raises(ValueError, match="finite and >= 0"):
            await conn.send(JPEG, t=-5.0)
        await conn.send(JPEG, t=0.5)
        result = await conn.receive()
        assert result is not None
        assert result.t == pytest.approx(0.5)


def test_m20_recording_load_tolerates_truncated_final_line(tmp_path: Path) -> None:
    rec_path = tmp_path / "crash.jsonl"
    header = {
        "type": "header",
        "version": 1,
        "watches": [{"name": "door", "type": "yes_no", "text": "the door is open"}],
    }
    frame_row = {
        "type": "frame",
        "t": 0.2,
        "frame_index": 0,
        "stream_id": "st_1",
        "model": "span-03",
        "captured_at": 1.0,
        "sent_at": 1.0,
        "answered_at": 1.1,
        "dropped": 0,
        "result": {
            "frame": 0,
            "t": 0.2,
            "answers": [{"name": "door", "type": "yes_no", "yes": True, "conf": 0.9}],
        },
    }
    rec_path.write_text(
        json.dumps(header) + "\n" + json.dumps(frame_row) + "\n" + '{"type": "frame", "t": 0.4',
        encoding="utf-8",
    )
    loaded = Recording.load(rec_path)
    assert len(loaded.frames) == 1
    assert loaded.frames[0].t == pytest.approx(0.2)


async def test_h4_live_connect_block_defaults_to_queue_max_1() -> None:
    fake = FakeSpan03()
    client = make_client(fake)
    async with client.live.connect(watches=WATCHES, queue_policy="block") as block_conn:
        transport = block_conn._lease._transport  # pyright: ignore[reportPrivateUsage]
        assert isinstance(transport, WebSocketTransport)
        assert transport._max_in_flight == 1  # pyright: ignore[reportPrivateUsage]
    async with client.live.connect(watches=WATCHES) as live_conn:
        transport2 = live_conn._lease._transport  # pyright: ignore[reportPrivateUsage]
        assert isinstance(transport2, WebSocketTransport)
        assert transport2._max_in_flight == 2  # pyright: ignore[reportPrivateUsage]


async def test_m2_block_fails_on_server_dropped_and_live_flushes_trailing_drops() -> None:
    fake = FakeSpan03()

    async def drop_all_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        conn = await fake.ws_connect(url, headers, subprotocols)
        queue: asyncio.Queue[str] = asyncio.Queue()

        async def send_bytes(_data: bytes) -> None:
            await queue.put(json.dumps({"type": "dropped", "seqs": [0]}))

        async def recv() -> str:
            return await queue.get()

        conn.send_bytes = send_bytes  # type: ignore[method-assign]
        conn.recv = recv  # type: ignore[method-assign]
        return conn

    client_block = make_client(fake)
    client_block._ws_connector = drop_all_ws  # pyright: ignore[reportPrivateUsage]
    async with client_block.live.connect(watches=WATCHES, queue_policy="block") as conn:
        await conn.send(JPEG, t=0.0)
        with pytest.raises(TransportError, match="dropped"):
            await conn.receive()

    client_live = make_client(fake)
    client_live._ws_connector = drop_all_ws  # pyright: ignore[reportPrivateUsage]
    lease = Lease(
        client_live,
        WATCHES,
        model="span-03",
        fps=5.0,
        on_state=_noop_state,
        transport="ws",
        queue_policy="drop_oldest",
    )
    await lease.open(640, 360)
    await lease.submit(Frame(JPEG, t=0.0, index=0))
    await lease.drain()
    assert lease.take_pending_drops() >= 1
    await lease.close()


async def test_h17_slow_sync_handler_logs_warning_once(caplog: pytest.LogCaptureFixture) -> None:
    hub = EventHub()
    handlers = HandlerRegistry(report=hub.publish)
    hub.add_listener(handlers)

    def blocking_handler(_event: FrameAnswered) -> None:
        time.sleep(0.12)

    handlers.add(blocking_handler, (FrameAnswered,), mode="parallel")
    with caplog.at_level(logging.WARNING, logger="openwatch"):
        for i in range(2):
            hub.publish(
                FrameAnswered(
                    t=i * 0.2,
                    result=FrameResult(frame=i, t=i * 0.2, answers=[]),
                    frame_index=i,
                    stream_id="st_1",
                    model="span-03",
                    captured_at=0.0,
                    sent_at=0.0,
                    answered_at=0.0,
                    dropped=0,
                    frame=None,
                )
            )
        await handlers.drain(1.0)
    warnings = [r.message for r in caplog.records if "blocked the event loop" in r.message]
    assert len(warnings) == 1
    assert "blocking_handler" in warnings[0]


async def test_h1_and_m9_server_clean_close_1000_ends_live_connection_cleanly() -> None:
    """H1 & M9: Server close 1000 wakes receive()/events(), stops zombie send(), and never hangs."""
    fake = FakeSpan03()
    close_trigger = asyncio.Event()

    async def closing_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        conn = await fake.ws_connect(url, headers, subprotocols)
        orig_recv = conn.recv
        answered_first = False

        async def recv() -> str | bytes:
            nonlocal answered_first
            if not answered_first:
                answered_first = True
                return await orig_recv()
            await close_trigger.wait()
            raise WebSocketClosed(1000, "server_done")

        conn.recv = recv  # type: ignore[method-assign]
        return conn

    client = make_client(fake)
    client._ws_connector = closing_ws  # pyright: ignore[reportPrivateUsage]
    conn = await client.live.connect(watches=WATCHES)
    await conn.send(JPEG, t=0.0)
    r0 = await conn.receive()
    assert r0 is not None

    close_trigger.set()
    # Both receive() and repeated receive()/receive_event() must return None (no hang).
    assert await asyncio.wait_for(conn.receive(), timeout=2.0) is None
    assert await asyncio.wait_for(conn.receive(), timeout=2.0) is None
    assert await asyncio.wait_for(conn.receive_event(), timeout=2.0) is None
    assert conn.state == LeaseState.CLOSED
    # Future send() must fail instead of silently returning True on a dead stream.
    with pytest.raises(RuntimeError, match="closed"):
        await conn.send(JPEG, t=0.2)
    await conn.close()


async def test_h2_idle_4008_does_not_create_billed_streams_while_idle() -> None:
    """H2: Close 4008 stays dormant without POSTing a new stream until the next send()."""
    fake = FakeSpan03()
    idle_trigger = asyncio.Event()
    ws_count = 0

    async def idle_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        nonlocal ws_count
        ws_count += 1
        conn = await fake.ws_connect(url, headers, subprotocols)
        orig_recv = conn.recv
        first_done = False

        async def recv() -> str | bytes:
            nonlocal first_done
            if not first_done:
                first_done = True
                return await orig_recv()
            if ws_count == 1:
                await idle_trigger.wait()
                raise WebSocketClosed(4008, "idle_timeout")
            return await orig_recv()

        conn.recv = recv  # type: ignore[method-assign]
        return conn

    client = make_client(fake)
    client._ws_connector = idle_ws  # pyright: ignore[reportPrivateUsage]
    async with client.live.connect(watches=WATCHES) as conn:
        await conn.send(JPEG, t=0.0)
        assert await conn.receive() is not None
        assert len(fake.streams) == 1

        # Server closes idle stream with 4008: client must NOT proactively POST a new billed stream!
        idle_trigger.set()
        await asyncio.sleep(0.05)
        assert len(fake.streams) == 1

        # Sending the next real frame lazily reopens a fresh stream and gets answered!
        await conn.send(JPEG, t=10.0)
        r1 = await asyncio.wait_for(conn.receive(), timeout=2.0)
        assert r1 is not None
        assert len(fake.streams) == 2


def test_m16_missing_watch_text_raises_value_error() -> None:
    with pytest.raises(ValueError, match="text"):
        coerce_watch({"type": "yes_no"})
    with pytest.raises(ValueError, match="text"):
        coerce_watch({"type": "yes_no", "text": "   "})
