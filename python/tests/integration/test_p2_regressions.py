"""Regression tests for P2 review findings (P2.11 through P2.13)."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any

import httpx
import pytest

from fakes.span03 import API_KEY, JPEG, FakeSpan03, jpeg
from openwatch import (
    AsyncSpan03,
    Condition,
    Frame,
    FrameAnswered,
    Span03,
)
from openwatch.client import FrameResult, decode_frame_message
from openwatch.events import EventHub
from openwatch.handlers import HandlerRegistry
from openwatch.session import Lease

WATCHES = [Condition("the door is open", name="door")]


def make_client(fake: FakeSpan03) -> AsyncSpan03:
    client = AsyncSpan03(API_KEY, http_client=fake.async_client(), ws_connector=fake.ws_connect)

    async def no_sleep(seconds: float) -> None:
        await asyncio.sleep(0)

    client._sleep = no_sleep
    return client


async def test_p2_11_concurrent_submit_respects_max_in_flight() -> None:
    fake = FakeSpan03(frame_delay=0.02)
    client = make_client(fake)
    peak_inflight = 0
    current_inflight = 0

    async def tracking_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        conn = await fake.ws_connect(url, headers, subprotocols)
        orig_send = conn.send_bytes
        orig_recv = conn.recv

        async def send_bytes(data: bytes) -> None:
            nonlocal current_inflight, peak_inflight
            current_inflight += 1
            peak_inflight = max(peak_inflight, current_inflight)
            await asyncio.sleep(0.005)
            await orig_send(data)

        async def recv() -> str | bytes:
            nonlocal current_inflight
            msg = await orig_recv()
            if isinstance(msg, str) and '"frame_result"' in msg:
                current_inflight -= 1
            return msg

        conn.send_bytes = send_bytes  # type: ignore[method-assign]
        conn.recv = recv  # type: ignore[method-assign]
        return conn

    client._ws_connector = tracking_ws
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
    await asyncio.gather(
        *(lease.submit(Frame(JPEG, t=i * 0.2, index=i)) for i in range(4)),
    )
    await lease.drain()
    await lease.close()
    assert peak_inflight <= 2


async def test_p2_11_skip_if_busy_limits_same_tick_burst_to_one() -> None:
    hub = EventHub()
    handlers = HandlerRegistry(report=hub.publish)
    hub.add_listener(handlers)
    running = 0
    peak = 0
    calls = 0

    async def slow_handler(_event: FrameAnswered) -> None:
        nonlocal running, peak, calls
        running += 1
        calls += 1
        peak = max(peak, running)
        await asyncio.sleep(0.03)
        running -= 1

    handlers.add(slow_handler, (FrameAnswered,), mode="skip_if_busy")

    for i in range(7):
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
    await handlers.drain(2.0)
    assert peak == 1
    assert calls == 1


async def test_p2_11_live_connect_mixed_explicit_and_auto_timestamps_stay_monotonic() -> None:
    fake = FakeSpan03()
    sent_times: list[float] = []
    client = make_client(fake)

    async def spy_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        conn = await fake.ws_connect(url, headers, subprotocols)
        orig_send = conn.send_bytes

        async def send_bytes(data: bytes) -> None:
            header, _ = decode_frame_message(data)
            sent_times.append(float(header["t"]))
            await orig_send(data)

        conn.send_bytes = send_bytes  # type: ignore[method-assign]
        return conn

    client._ws_connector = spy_ws
    async with client.live.connect(watches=WATCHES, width=640, height=360) as conn:
        await conn.send(jpeg(640, 360), t=2.0)
        await conn.send(jpeg(640, 360))
        with pytest.raises(ValueError, match="strictly increase"):
            await conn.send(jpeg(640, 360), t=1.5)

    assert len(sent_times) == 2
    assert sent_times[0] == 2.0
    assert sent_times[1] > 2.0


async def test_p2_13_connect_stream_ws_uses_subprotocol_token_and_strips_auth() -> None:
    seen: list[tuple[str, dict[str, str], list[str]]] = []

    async def capture_ws(url: str, headers: Mapping[str, str], subprotocols: Sequence[str]) -> Any:
        seen.append((url, dict(headers), list(subprotocols)))
        return object()

    async with AsyncSpan03(
        API_KEY, ws_connector=capture_ws, respan_params={"customer_identifier": "acct_1"}
    ) as client:
        await client.connect_stream_ws(
            "st_1",
            ws_url="wss://gw.example/v1/streams/st_1/ws?model=span-03",
            token="wt_abc",
        )
        await client.connect_stream_ws(
            "st_1",
            ws_url="wss://gw.example/v1/streams/st_1/ws",
            token="wt_def",
        )

    assert seen[0][0] == "wss://gw.example/v1/streams/st_1/ws?model=span-03"
    assert "Authorization" not in seen[0][1]
    assert seen[0][2] == ["respan-v1", "respan-auth.wt_abc"]
    assert seen[1][0] == "wss://gw.example/v1/streams/st_1/ws"
    assert "Authorization" not in seen[1][1]
    assert seen[1][2] == ["respan-v1", "respan-auth.wt_def"]


async def test_p2_14_respan_params_in_post_body_and_p_yes_observation() -> None:
    from openwatch.client.types import Answer, FrameResult
    from openwatch.events import FrameAnswered
    from openwatch.observations import observations_from

    fake = FakeSpan03()
    client = AsyncSpan03(
        API_KEY,
        http_client=fake.async_client(),
        ws_connector=fake.ws_connect,
        respan_params={"customer_identifier": "cust_42"},
    )
    info = await client.create_stream(WATCHES, idempotency_key="idem-42")
    assert fake.open_bodies[-1]["respan_params"] == {"customer_identifier": "cust_42"}
    assert fake.idempotency_keys[-1] == "idem-42"
    await client.close_stream(info.stream_id)
    await client.aclose()

    ans = Answer(type="yes_no", name="door", t=0.2, value=True, conf=0.88, p_yes=0.88)
    obs = observations_from(
        FrameAnswered(
            t=0.2,
            frame_index=0,
            stream_id="st_1",
            model="span-03-v14",
            captured_at=0.0,
            sent_at=0.0,
            answered_at=0.0,
            result=FrameResult(frame=0, t=0.2, answers=[ans]),
        )
    )
    assert obs[0].probs["yes"] == 0.88


def test_p2_13_sync_close_stream_accepts_empty_204() -> None:
    transport = httpx.MockTransport(lambda _req: httpx.Response(204))
    with Span03(
        API_KEY, http_client=httpx.Client(base_url="https://fake", transport=transport)
    ) as c:
        res = c.close_stream("st_204")
    assert res.stream_id == "st_204"
    assert res.closed is True
