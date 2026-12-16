"""Both clients against the fake server. Each scenario runs once sync and once async."""

from __future__ import annotations

import pytest

from fakes.span03 import API_KEY, JPEG, PNG, FakeSpan03
from openwatch.client import (
    AsyncSpan03,
    AuthenticationError,
    BadRequestError,
    NoFramesYetError,
    Span03,
    TimeNotIncreasingError,
    Wait,
)
from openwatch.v3 import V3Client
from openwatch.watches import Category, Condition, Event

WATCHES = [
    Event("a cup is lifted", name="lift"),
    Condition("is the cup on the table", name="on_table"),
    Category("cup color", ["red", "blue"], name="color"),
]


@pytest.mark.parametrize(
    ("explicit", "environment", "expected"),
    [
        (None, None, "https://gateway.respan.ai"),
        ("", "  ", "https://gateway.respan.ai"),
        (None, " https://proxy.example/base/// ", "https://proxy.example/base"),
        ("  ", "http://localhost:8000", "http://localhost:8000"),
        (" https://custom.example/ ", "https://proxy.example", "https://custom.example"),
    ],
)
async def test_base_url_precedence(
    monkeypatch: pytest.MonkeyPatch, explicit: str | None, environment: str | None, expected: str
) -> None:
    monkeypatch.setenv("SPAN03_BASE_URL", "https://legacy.example")
    if environment is None:
        monkeypatch.delenv("OPENWATCH_BASE_URL", raising=False)
    else:
        monkeypatch.setenv("OPENWATCH_BASE_URL", environment)
    with Span03(API_KEY, base_url=explicit) as sync_client:
        assert sync_client.base_url == expected
    async with (
        AsyncSpan03(API_KEY, base_url=explicit) as client,
        V3Client(API_KEY, base_url=explicit) as v3,
    ):
        assert client.base_url == v3.base_url == expected


def test_requires_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RESPAN_API_KEY", raising=False)
    monkeypatch.delenv("OPENWATCH_API_KEY", raising=False)
    monkeypatch.delenv("SPAN03_API_KEY", raising=False)
    with pytest.raises(AuthenticationError, match="no API key"):
        Span03()
    monkeypatch.setenv("RESPAN_API_KEY", "op://YourVault/YourItem/RESPAN_API_KEY")
    with pytest.raises(AuthenticationError, match="1Password"):
        AsyncSpan03()


def test_repr_hides_key(sync_client: Span03) -> None:
    assert API_KEY not in repr(sync_client)


def test_stream_roundtrip_sync(sync_client: Span03, fake: FakeSpan03) -> None:
    info = sync_client.create_stream(WATCHES, width=1280, height=720)
    assert (info.model, info.width, info.height) == ("span-03-v14", 1280, 704)
    with pytest.raises(NoFramesYetError):
        sync_client.ask(info.stream_id, "is there a cup")
    first = sync_client.send_frame(info.stream_id, 0.0, JPEG)
    second = sync_client.send_frame(info.stream_id, 0.2, PNG)
    assert (first.frame, second.frame, second.t) == (0, 1, 0.2)
    assert second["color"].value == "red"
    with pytest.raises(TimeNotIncreasingError):
        sync_client.send_frame(info.stream_id, 0.2, JPEG)
    assert sync_client.ask(info.stream_id, "number:how many cups").answer.value == 1.2
    assert sync_client.get_stream(info.stream_id).frames == 2
    closed = sync_client.close_stream(info.stream_id)
    assert closed.stream_id == info.stream_id
    assert closed.closed is True
    # DELETE /v1/streams/{id} is idempotent HTTP 204 per Span-03 contract.
    assert sync_client.close_stream(info.stream_id).closed is True
    assert not fake.streams


async def test_stream_roundtrip_async(async_client: AsyncSpan03, fake: FakeSpan03) -> None:
    info = await async_client.create_stream(WATCHES, width=640, height=360, fps=10)
    result = await async_client.send_frame(info.stream_id, 0.1, JPEG)
    assert result["on_table"].probs == {"yes": 0.4, "no": 0.6}
    ask = await async_client.ask(info.stream_id, Category("which", ["a", "b"]))
    assert ask.answer.value == "a"
    await async_client.close_stream(info.stream_id)
    assert not fake.streams


def test_frame_time_is_sent_without_float_noise(sync_client: Span03, fake: FakeSpan03) -> None:
    info = sync_client.create_stream(WATCHES, width=640, height=360)
    result = sync_client.send_frame(info.stream_id, 0.1 + 0.2, JPEG)
    assert result.t == 0.3


def test_rejects_non_image_frames(sync_client: Span03) -> None:
    info = sync_client.create_stream(WATCHES, width=640, height=360)
    with pytest.raises(ValueError, match="JPEG, PNG or WebP"):
        sync_client.send_frame(info.stream_id, 0.0, b"not an image")


async def test_cold_start_is_waited_out(
    async_client: AsyncSpan03, fake: FakeSpan03, waits: list[Wait], sleeps: list[float]
) -> None:
    fake.cold_starts = 3
    models = await async_client.models()
    assert models.resolve() == "span-03-v14"
    assert [w.reason for w in waits] == ["engine_starting"] * 3
    assert sleeps == [15, 15, 15]


def test_busy_open_waits_for_a_slot(
    sync_client: Span03, fake: FakeSpan03, waits: list[Wait]
) -> None:
    fake.busy = 2
    sync_client.create_stream(WATCHES, width=640, height=360)
    assert [w.reason for w in waits] == ["no_free_slot", "no_free_slot"]


async def test_wait_until_ready(
    async_client: AsyncSpan03, fake: FakeSpan03, sleeps: list[float]
) -> None:
    fake.cold_starts = 1  # /health reports "starting" while cold_starts > 0
    health = await async_client.health()
    assert not health.ready
    fake.cold_starts = 0
    assert (await async_client.wait_until_ready()).ready
    assert sleeps == []


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [({"fps": 7}, "fps"), ({"model": "span-03-v1"}, "unknown model")],
)
def test_server_validation_errors(
    sync_client: Span03, kwargs: dict[str, object], match: str
) -> None:
    with pytest.raises(BadRequestError, match=match):
        sync_client.create_stream(WATCHES, width=640, height=360, **kwargs)  # pyright: ignore[reportArgumentType]


def test_wrong_key(fake: FakeSpan03) -> None:
    with (
        Span03("wrong", http_client=fake.sync_client()) as client,
        pytest.raises(AuthenticationError),
    ):
        client.models()
