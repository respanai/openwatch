"""Live E2E smoke test against the real ``respan-v1`` WebSocket gateway.

Run opt-in::

    RESPAN_API_KEY=your_api_key \\
    OPENWATCH_BASE_URL=https://gateway.respan.ai \\
    OPENWATCH_MODEL=span-03 \\
    pytest -m live tests/live/test_ws_gateway_live.py -s
"""

from __future__ import annotations

import os
import struct
import zlib

import pytest

from openwatch import OpenWatch

pytestmark = pytest.mark.live


def _solid_png(
    width: int = 32, height: int = 32, rgb: tuple[int, int, int] = (32, 160, 120)
) -> bytes:
    """Build a valid RGB PNG image without external dependencies."""

    def chunk(tag: bytes, payload: bytes) -> bytes:
        crc = zlib.crc32(tag + payload) & 0xFFFFFFFF
        return struct.pack(">I", len(payload)) + tag + payload + struct.pack(">I", crc)

    raw = b"".join(b"\x00" + bytes(rgb) * width for _ in range(height))
    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", ihdr)
        + chunk(b"IDAT", zlib.compress(raw))
        + chunk(b"IEND", b"")
    )


def _gateway_config() -> tuple[str, str]:
    api_key = (
        os.environ.get("RESPAN_API_KEY")
        or os.environ.get("OPENWATCH_API_KEY")
        or os.environ.get("SPAN03_API_KEY")
    )
    if not api_key:
        pytest.skip("RESPAN_API_KEY (or OPENWATCH_API_KEY / SPAN03_API_KEY) is not set")
    model = os.environ.get("OPENWATCH_MODEL") or "span-03"
    return api_key, model


async def test_gateway_live_connect_round_trip() -> None:
    api_key, model = _gateway_config()
    frames = [_solid_png(64, 64, (20, 140, 100)), _solid_png(64, 64, (180, 60, 40))]
    watches = {
        "door": {"type": "yes_no", "text": "Is the door open?"},
        "light": {"type": "choice", "text": "Traffic light color", "options": ["red", "green"]},
        "people": {"type": "number", "text": "How many people are visible?"},
    }

    async with (
        OpenWatch(api_key) as client,
        client.live.connect(
            model=model,
            watches=watches,
            filters={"door": {"debounce": 0.0}},
        ) as conn,
    ):
        await conn.send(frames[0], t=0.0)
        await conn.send(frames[1], t=0.5)
        r0 = await conn.receive()
        r1 = await conn.receive()
        assert r0 is not None
        assert r1 is not None
        assert r0.frame == 0
        assert r1.frame == 1
        assert len(r0.answers) >= 1
        assert len(r1.answers) >= 1
        assert conn.stream_id is not None
        print(
            f"[python live.connect] stream={conn.stream_id} "
            f"r0={[(a.name, a.value) for a in r0.answers]} "
            f"r1={[(a.name, a.value) for a in r1.answers]}"
        )
