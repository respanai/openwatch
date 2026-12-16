"""Location signals: where something is, kept as current state."""

from __future__ import annotations

from typing import Any

from ..events import SignalEvent
from ..observations import Observation
from ..watches import Watch
from .base import Signal

__all__ = ["LocationSignal"]


class LocationSignal(Signal):
    """Keeps the latest location from a :class:`Location` watch.

    Locations are state, not events: read :attr:`box` / :attr:`point` when you
    need them, for example to prompt a segmentation model at the moment another
    watch fires.
    """

    def __init__(self, watch: Watch, *, min_conf: float | None = None) -> None:
        if watch.type not in ("point", "box"):
            raise TypeError(f"LocationSignal needs a Location watch, got {type(watch).__name__}")
        super().__init__(watch)
        self.min_conf = min_conf

    @property
    def box(self) -> tuple[float, float, float, float] | None:
        return self.last.where.box if self.last and self.last.where else None

    @property
    def point(self) -> tuple[float, float] | None:
        return self.last.where.point if self.last and self.last.where else None

    def update(self, observation: Observation) -> list[SignalEvent]:
        if self.min_conf is None or (observation.conf or 0.0) >= self.min_conf:
            self.last = observation
        return []

    def reset(self) -> None:
        self.last = None

    def options(self) -> dict[str, Any]:
        return {"min_conf": self.min_conf}
