"""The timeline: client-side memory of a session.

The Span-03 server keeps only ~60 s of running memory and stores no answers,
so the timeline is the record of what a session saw. It is also what an agent
reads: :meth:`Timeline.to_text` renders a compact, time-ordered log.
"""

from __future__ import annotations

from collections import deque
from typing import Any, TypeVar

from .events import CountChanged, EventFired, SignalEvent, StateEnded, StateStarted
from .observations import Observation

__all__ = ["Timeline"]

E = TypeVar("E", bound=SignalEvent)


class Timeline:
    """Observations and signal events in time order, trimmed to ``max_seconds``."""

    def __init__(self, max_seconds: float | None = 3600.0) -> None:
        self.max_seconds = max_seconds
        self._observations: deque[Observation] = deque()
        self._events: deque[SignalEvent] = deque()

    def __len__(self) -> int:
        return len(self._observations)

    # Writing --------------------------------------------------------------------

    def add_observation(self, observation: Observation) -> None:
        self._observations.append(observation)
        self._trim(observation.t)

    def add_event(self, event: SignalEvent) -> None:
        self._events.append(event)

    def _trim(self, now: float) -> None:
        if self.max_seconds is None:
            return
        horizon = now - self.max_seconds
        while self._observations and self._observations[0].t < horizon:
            self._observations.popleft()
        while self._events and (self._events[0].t or 0.0) < horizon:
            self._events.popleft()

    # Reading --------------------------------------------------------------------

    @property
    def span(self) -> tuple[float, float] | None:
        if not self._observations:
            return None
        return self._observations[0].t, self._observations[-1].t

    def latest(self, name: str) -> Observation | None:
        return next((o for o in reversed(self._observations) if o.name == name), None)

    def window(self, start: float, end: float, name: str | None = None) -> list[Observation]:
        return [
            o
            for o in self._observations
            if start <= o.t <= end and (name is None or o.name == name)
        ]

    def series(self, name: str) -> list[tuple[float, Any, float | None]]:
        """``[(t, value, conf), ...]`` for one watch."""
        return [(o.t, o.value, o.conf) for o in self._observations if o.name == name]

    def events(
        self,
        kind: type[E] = SignalEvent,  # type: ignore[assignment]
        *,
        name: str | None = None,
        since: float | None = None,
    ) -> list[E]:
        return [
            e
            for e in self._events
            if isinstance(e, kind)
            and (name is None or e.name == name)
            and (since is None or (e.t or 0.0) >= since)
        ]

    def segments(self, name: str) -> list[tuple[float, float | None, Any]]:
        """``[(start, end, value), ...]`` for a state watch; ``end`` is ``None`` while open."""
        open_by_id: dict[str, tuple[float, Any]] = {}
        out: list[tuple[float, float | None, Any]] = []
        for event in self._events:
            if event.name != name:
                continue
            if isinstance(event, StateStarted):
                open_by_id[event.id] = (event.t or 0.0, event.value)
            elif isinstance(event, StateEnded):
                open_by_id.pop(event.id, None)
                out.append((event.start_t, event.t, event.value))
        out += [(start, None, value) for start, value in open_by_id.values()]
        return sorted(out, key=lambda s: s[0])

    def to_text(self, *, since: float | None = None, max_lines: int = 60) -> str:
        """A compact log of what happened, oldest first, for people and LLMs."""
        lines: list[tuple[float, str]] = []
        for event in self.events(since=since):
            t = event.t or 0.0
            if isinstance(event, EventFired):
                lines.append((t, f"t={t:.1f}s  {event.name} happened (conf {event.conf:.2f})"))
            elif isinstance(event, StateStarted):
                label = "began" if event.value is True else f"became {event.value!r}"
                lines.append((t, f"t={t:.1f}s  {event.name} {label}"))
            elif isinstance(event, StateEnded):
                ended = f"ended after {event.duration:.1f}s ({event.reason})"
                lines.append((t, f"t={t:.1f}s  {event.name} {ended}"))
            elif isinstance(event, CountChanged):
                lines.append((t, f"t={t:.1f}s  {event.name} = {event.value:g}"))
        if not lines:
            return "(nothing has happened yet)"
        lines.sort(key=lambda line: line[0])
        text = [line for _, line in lines]
        if len(text) > max_lines:
            text = [f"... {len(text) - max_lines} earlier lines omitted", *text[-max_lines:]]
        return "\n".join(text)
