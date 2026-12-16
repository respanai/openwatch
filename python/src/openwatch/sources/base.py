"""Frames and the source protocol."""

from __future__ import annotations

import struct
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Protocol, runtime_checkable

__all__ = ["Frame", "Source", "image_size"]


@dataclass(frozen=True, slots=True)
class Frame:
    """One encoded video frame.

    ``t`` is the frame's time in seconds: video time for files, seconds since the
    stream started for live sources. ``captured_at`` is the wall-clock time the
    frame was produced, used to measure lag.
    """

    data: bytes = field(repr=False)
    t: float
    index: int
    content_type: str = "image/jpeg"
    captured_at: float = field(default_factory=time.time)

    @property
    def size(self) -> tuple[int, int]:
        """``(width, height)`` in pixels, read from the image header."""
        return image_size(self.data)


@runtime_checkable
class Source(Protocol):
    """Anything that yields frames at a requested rate.

    ``live`` sources produce frames in real time (cameras, network streams);
    other sources (files, image lists) produce them as fast as they are read.
    """

    @property
    def live(self) -> bool: ...

    def frames(self, fps: float) -> AsyncIterator[Frame]: ...


def image_size(data: bytes) -> tuple[int, int]:
    """``(width, height)`` of a JPEG, PNG or WebP from its header, without decoding."""
    if data.startswith(b"\x89PNG\r\n\x1a\n") and len(data) >= 24:
        width, height = struct.unpack(">II", data[16:24])
        return int(width), int(height)
    if len(data) >= 30 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        chunk = data[12:16]
        if chunk == b"VP8X" and len(data) >= 30:
            width = 1 + int.from_bytes(data[24:27], "little")
            height = 1 + int.from_bytes(data[27:30], "little")
            return width, height
        if chunk == b"VP8 " and len(data) >= 30 and data[23:26] == b"\x9d\x01\x2a":
            width = int.from_bytes(data[26:28], "little") & 0x3FFF
            height = int.from_bytes(data[28:30], "little") & 0x3FFF
            return width, height
        if chunk == b"VP8L" and len(data) >= 25 and data[20] == 0x2F:
            bits = int.from_bytes(data[21:25], "little")
            return 1 + (bits & 0x3FFF), 1 + ((bits >> 14) & 0x3FFF)
    if data.startswith(b"\xff\xd8"):
        i = 2
        while i + 9 < len(data):
            if data[i] != 0xFF:
                i += 1
                continue
            marker = data[i + 1]
            if marker in (0xD8, 0x01) or 0xD0 <= marker <= 0xD7:
                i += 2
                continue
            length = int.from_bytes(data[i + 2 : i + 4], "big")
            if 0xC0 <= marker <= 0xCF and marker not in (0xC4, 0xC8, 0xCC):
                height = int.from_bytes(data[i + 5 : i + 7], "big")
                width = int.from_bytes(data[i + 7 : i + 9], "big")
                return width, height
            i += 2 + length
    raise ValueError("cannot read image size: not a JPEG, PNG or WebP with a valid header")
