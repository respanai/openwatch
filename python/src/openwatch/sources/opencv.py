"""Optional OpenCV (``cv2.VideoCapture``) async frame iterator.

Requires ``opencv-python`` or ``opencv-python-headless`` at runtime (not a hard
dependency of ``openwatch``). Yields JPEG :class:`Frame` objects so you can push
frames into ``client.live.connect(...)`` without blocking the asyncio loop::

    import cv2
    from openwatch import OpenWatch, OpenCVSource

    cap = cv2.VideoCapture(0)
    async with OpenWatch().live.connect(watches=watches, filters=filters) as conn:
        async for frame in OpenCVSource(cap).frames(fps=5):
            await conn.send(frame)
"""

from __future__ import annotations

import asyncio
import importlib
import inspect
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

from .base import Frame, Source
from .encode import encode_frame_bytes

__all__ = ["OpenCVSource"]


class OpenCVSource(Source):
    """Async frame iterator wrapping a ``cv2.VideoCapture`` or camera/file target.

    If you pass an already-opened ``cv2.VideoCapture`` object, ``OpenCVSource``
    reads from it and leaves ownership (``cap.release()``) to you. If you pass
    an ``int`` camera index or ``str`` path/URL, it opens and releases the
    capture automatically.
    """

    def __init__(
        self,
        source: Any,
        *,
        live: bool | None = None,
        jpeg_quality: int = 85,
    ) -> None:
        self._source = source
        self._jpeg_quality = jpeg_quality
        if live is not None:
            self._live = live
        elif isinstance(source, int):
            self._live = True
        elif isinstance(source, str):
            self._live = "://" in source
        else:
            self._live = True

    @property
    def live(self) -> bool:
        return self._live

    async def frames(
        self,
        fps: float,
        *,
        transform: Callable[[Any], Any | Awaitable[Any]] | None = None,
    ) -> AsyncIterator[Frame]:
        if fps <= 0:
            raise ValueError(f"fps must be positive, got {fps}")
        owns_cap = isinstance(self._source, (int, str))
        cap: Any
        if owns_cap:
            try:
                cv2: Any = importlib.import_module("cv2")
            except ImportError as exc:
                raise ImportError(
                    "OpenCVSource requires 'opencv-python' or 'opencv-python-headless' "
                    "when opening a camera index or URL directly."
                ) from exc
            cap = await asyncio.to_thread(cv2.VideoCapture, self._source)
            if not cap.isOpened():
                cap.release()
                raise RuntimeError(f"cv2.VideoCapture failed to open {self._source!r}")
        else:
            cap = self._source

        interval = 1.0 / fps
        index = 0
        t0: float | None = None
        last_sent = -1e9
        try:
            while True:
                if self._live:
                    elapsed = time.monotonic() - last_sent
                    if elapsed < interval:
                        await asyncio.sleep(interval - elapsed)
                read_result: tuple[bool, Any] = await asyncio.to_thread(cap.read)
                ok, bgr = read_result
                if not ok or bgr is None:
                    return
                now = time.monotonic()
                if t0 is None:
                    t0 = now
                t = max(0.0, now - t0) if self._live else index / fps
                img: Any = bgr
                if transform is not None:
                    img = transform(img)
                    if inspect.isawaitable(img):
                        img = await img
                    if img is None:
                        continue
                data, content_type = await asyncio.to_thread(
                    encode_frame_bytes, img, jpeg_quality=self._jpeg_quality, bgr=True
                )
                last_sent = time.monotonic()
                yield Frame(data=data, t=t, index=index, content_type=content_type)
                index += 1
        finally:
            if owns_cap:
                await asyncio.to_thread(cap.release)
