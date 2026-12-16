"""Signals: per-watch time logic that turns answers into events (layer 2)."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from ..events import FrameAnswered, SignalEvent
from ..observations import Observation, observations_from
from ..watches import Watch
from .base import EventSelector, Signal
from .count import CountSignal
from .event import EventSignal
from .location import LocationSignal
from .state import StateSignal

__all__ = [
    "CountSignal",
    "EventSelector",
    "EventSignal",
    "LocationSignal",
    "Signal",
    "SignalSet",
    "StateSignal",
    "signal_for",
]

_DEFAULTS: dict[str, type[Signal]] = {
    "moment": EventSignal,
    "yes_no": StateSignal,
    "choice": StateSignal,
    "number": CountSignal,
    "point": LocationSignal,
    "box": LocationSignal,
}


def signal_for(watch: Watch, **options: Any) -> Signal:
    """The default signal for a watch's type, configured with ``options``."""
    return _DEFAULTS[watch.type](watch, **options)


class SignalSet:
    """The signals of one session, fed frame by frame."""

    def __init__(self, signals: Iterable[Signal] = ()) -> None:
        self._signals: dict[str, Signal] = {}
        for signal in signals:
            self.add(signal)

    def add(self, signal: Signal) -> Signal:
        if signal.name in self._signals:
            raise ValueError(f"a signal for watch {signal.name!r} already exists")
        self._signals[signal.name] = signal
        return signal

    def __getitem__(self, name: str) -> Signal:
        return self._signals[name]

    def __contains__(self, name: object) -> bool:
        return name in self._signals

    def __iter__(self):  # type: ignore[no-untyped-def]
        return iter(self._signals.values())

    def __len__(self) -> int:
        return len(self._signals)

    @property
    def watches(self) -> list[Watch]:
        return [s.watch for s in self._signals.values()]

    def process(self, frame: FrameAnswered) -> tuple[list[Observation], list[SignalEvent]]:
        """Observations from one answered frame and the events they cause."""
        observations = observations_from(frame)
        events: list[SignalEvent] = []
        for observation in observations:
            signal = self._signals.get(observation.name)
            if signal is not None:
                events += signal.update(observation)
        return observations, events

    def finish(self, reason: str = "session_ended") -> list[SignalEvent]:
        events: list[SignalEvent] = []
        for signal in self._signals.values():
            events += signal.finish(reason)
        return events

    def reset(self) -> None:
        for signal in self._signals.values():
            signal.reset()

    def configuration(self) -> Mapping[str, dict[str, Any]]:
        return {name: s.options() for name, s in self._signals.items()}
