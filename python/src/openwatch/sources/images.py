"""Sources made of already-encoded images."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Iterable
from pathlib import Path

from ..client import sniff_image_type
from .base import Frame

__all__ = ["ImageFolder", "Images"]


class Images:
    """Any iterable of JPEG/PNG bytes or :class:`Frame` objects. ``t`` is ``index / fps``.

    With ``realtime=True`` images are released at their ``t`` cadence and the
    source behaves like a camera (``live``). This is useful for tests and demos.
    """

    def __init__(self, images: Iterable[bytes | Frame], *, realtime: bool = False) -> None:
        self._images = images
        self.realtime = realtime

    @property
    def live(self) -> bool:
        return self.realtime

    async def frames(self, fps: float) -> AsyncIterator[Frame]:
        started = time.monotonic()
        for index, image in enumerate(self._images):
            if isinstance(image, Frame):
                frame = image
            else:
                frame = Frame(
                    image,
                    t=round(index / fps, 6),
                    index=index,
                    content_type=sniff_image_type(image),
                )
            if self.realtime:
                delay = started + frame.t - time.monotonic()
                if delay > 0:
                    await asyncio.sleep(delay)
                frame = Frame(frame.data, frame.t, frame.index, frame.content_type)
            yield frame

    def __repr__(self) -> str:
        return f"Images(realtime={self.realtime})"


class ImageFolder(Images):
    """JPEG/PNG files in a folder, in name order."""

    def __init__(self, path: str | Path, pattern: str = "*", *, realtime: bool = False) -> None:
        self.path = Path(path)
        files = sorted(
            p for p in self.path.glob(pattern) if p.suffix.lower() in (".jpg", ".jpeg", ".png")
        )
        super().__init__((p.read_bytes() for p in files), realtime=realtime)

    def __repr__(self) -> str:
        return f"ImageFolder({str(self.path)!r})"
