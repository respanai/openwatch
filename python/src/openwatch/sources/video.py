"""Existing video source for server-side HTTP analysis (no local ffmpeg decode)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

from .base import Frame

__all__ = ["ExistingVideo"]


class ExistingVideo:
    """An existing video (URL, local file path, or bytes) analysed over HTTP.

    Pass to :class:`~openwatch.Session` to upload or reference the video via
    ``POST /v1/watch_videos`` instead of decoding frames locally with ffmpeg.
    """

    live = False

    def __init__(
        self,
        source: str | Path | bytes,
        *,
        start: float | None = None,
        duration: float | None = None,
        content_type: str | None = None,
        filename: str | None = None,
    ) -> None:
        self.source = source
        self.start = start
        self.duration = duration
        self.content_type = content_type
        self.filename = filename

    def frames(self, fps: float) -> AsyncIterator[Frame]:
        raise TypeError("ExistingVideo is analysed server-side over HTTP, not decoded locally")

    def __repr__(self) -> str:
        label = (
            f"<{len(self.source)} bytes>" if isinstance(self.source, bytes) else repr(self.source)
        )
        return f"ExistingVideo({label})"
