"""Gateway settings and shared image/observation types."""

import os

from .types import Where

__all__ = ["DEFAULT_BASE_URL", "Where", "resolve_base_url"]

DEFAULT_BASE_URL = "https://gateway.respan.ai"


def resolve_base_url(explicit: str | None) -> str:
    """Select the API root when a client is created, preserving any proxy path."""
    url = (explicit or "").strip() or os.environ.get("OPENWATCH_BASE_URL", "").strip()
    return (url or DEFAULT_BASE_URL).rstrip("/")
