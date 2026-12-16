"""Smoke tests against the real Span-03 preview.

Run with ``op run --env-file=.env.local -- pytest -m live``. The preview is a
shared service (8 slots; a span-03-v14 stream costs 4), so these tests open
one stream at a time and close it promptly.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from openwatch.client import AsyncSpan03
from openwatch.watches import Category, Condition, Count, Event, Location

pytestmark = pytest.mark.live


@pytest.fixture
async def client() -> AsyncIterator[AsyncSpan03]:
    if not os.environ.get("SPAN03_API_KEY"):
        pytest.skip("SPAN03_API_KEY is not set")
    async with AsyncSpan03() as live:
        yield live


@pytest.fixture(scope="module")
def frames(tmp_path_factory: pytest.TempPathFactory) -> list[bytes]:
    if shutil.which("ffmpeg") is None:
        pytest.skip("ffmpeg is not installed")
    out = tmp_path_factory.mktemp("frames")
    subprocess.run(
        [
            "ffmpeg",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc=size=640x360:rate=5:duration=0.6",
            "-q:v",
            "3",
            str(out / "%03d.jpg"),
        ],
        check=True,
    )
    return [p.read_bytes() for p in sorted(Path(out).glob("*.jpg"))]


async def test_service_endpoints(client: AsyncSpan03) -> None:
    health = await client.wait_until_ready()
    assert health.ready
    models = await client.models()
    assert models.resolve("span-03").startswith("span-03-")
    info = models.get("span-03")
    assert info is not None
    assert 5 in info.fps_allowed


async def test_every_answer_type(client: AsyncSpan03, frames: list[bytes]) -> None:
    watches = [
        Event("the picture changes", name="m"),
        Condition("is there text on screen", name="y"),
        Category("dominant color", ["red", "green", "blue", "other"], name="c"),
        Count("how many colored bars", name="n"),
        Location("the center of the picture", shape="point", name="p"),
        Location("the colored bars", name="b"),
    ]
    info = await client.create_stream(watches, width=640, height=360)
    try:
        result = None
        for i, frame in enumerate(frames):
            result = await client.send_frame(info.stream_id, i / 5, frame)
        assert result is not None
        assert [a.name for a in result.answers] == ["m", "y", "c", "n", "p", "b"]
        assert isinstance(result["y"].value, bool)
        assert result["c"].value in ("red", "green", "blue", "other")
        assert result["p"].point is not None
        assert result["b"].box is not None
        ask = await client.ask(info.stream_id, "number:how many colored bars")
        assert isinstance(ask.answer.value, float)
    finally:
        await client.close_stream(info.stream_id)
