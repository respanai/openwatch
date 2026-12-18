"""Gateway settings and shared image/observation types."""

import os
from typing import Literal

from .types import Where

__all__ = ["DEFAULT_BASE_URL", "ImageType", "Where", "resolve_base_url", "sniff_image_type"]

DEFAULT_BASE_URL = "https://gateway.respan.ai"
ImageType = Literal["image/jpeg", "image/png", "image/webp"]


def sniff_image_type(data: bytes) -> ImageType:
    """Content type of an encoded frame. Supports JPEG, PNG and WebP."""
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    raise ValueError("frame must be JPEG, PNG or WebP bytes")


def resolve_base_url(explicit: str | None) -> str:
    """Select the API root when a client is created, preserving any proxy path."""
    url = (explicit or "").strip() or os.environ.get("OPENWATCH_BASE_URL", "").strip()
    return (url or DEFAULT_BASE_URL).rstrip("/")
