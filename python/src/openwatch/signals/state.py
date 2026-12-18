"""State signals: yes/no and choice questions with hysteresis."""

from __future__ import annotations

import math
from collections.abc import Hashable, Mapping, Sequence
from typing import Any

from ..events import SignalEvent, StateEnded, StateStarted
from ..observations import Observation
from .base import EventSelector, Signal, checked_confidence

__all__ = ["StateSignal"]

_EPSILON = 1e-6


def _pair(
    value: float | Sequence[float], name: str, *, allow_scalar: bool = True
) -> tuple[float, float]:
    """Accept ``x`` (when allowed) or ``(a, b)`` or a JSON list of two values."""
    if isinstance(value, int | float):
        if not allow_scalar:
            raise ValueError(f"{name} needs two values, e.g. (0.7, 0.4)")
        return float(value), float(value)
    items = list(value)
    if len(items) != 2:
        raise ValueError(f"{name} needs one value or two values, got {value!r}")
    return float(items[0]), float(items[1])


class _Unknown:
    def __repr__(self) -> str:
        return "<unknown>"


UNKNOWN: Any = _Unknown()


class StateSignal(Signal):
    """Turns per-frame yes/no or choice answers into states that start and end.

    Two standard filters keep states from flickering:

    * **debounce** (time): a new value must persist before it counts. For
      ``yes_no`` the tracked state is "yes": it starts after "yes" persists for
      the on time and ends after "no" persists for the off time (an initial "no"
      is accepted at once). For ``choice`` every option is a state and a change
      ends one state and starts the next, after the on time.
    * **hysteresis** (confidence), ``yes_no`` only: enter when P(yes) reaches
      the upper threshold, leave when it falls to the lower one. In between the
      current value is kept. Without it the model's yes/no answer is used.

    Args:
        debounce: seconds, either one value for both directions or
            ``(on, off)``, e.g. ``(1.0, 2.0)`` to start after 1 s and end after 2 s.
        hysteresis: ``(upper, lower)`` thresholds on P(yes), e.g. ``(0.7, 0.4)``.
        min_conf: ignore answers below this confidence.
        timeout: if no answer arrives for this many seconds, the state ends
            with ``reason="stale"`` rather than being assumed to continue.
    """

    def __init__(
        self,
        question: Mapping[str, Any],
        *,
        debounce: float | Sequence[float] = (0.6, 1.0),
        hysteresis: Sequence[float] | None = None,
        min_conf: float | None = None,
        timeout: float = 3.0,
    ) -> None:
        super().__init__(question)
        if self.kind not in ("yes_no", "choice"):
            raise TypeError(f"{type(self).__name__} cannot handle {self.kind!r} questions")
        on_delay, off_delay = _pair(debounce, "debounce")
        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and >= 0")
        if not all(math.isfinite(x) and x >= 0 for x in (on_delay, off_delay)):
            raise ValueError("debounce times must be >= 0")
        bounds: tuple[float, float] | None = None
        if hysteresis is not None:
            if self.kind != "yes_no":
                raise ValueError("hysteresis applies to yes_no questions only")
            upper, lower = _pair(hysteresis, "hysteresis", allow_scalar=False)
            if not 0 <= lower <= upper <= 1:
                raise ValueError("hysteresis needs (upper, lower) with 0 <= lower <= upper <= 1")
            bounds = (upper, lower)
        self.debounce = (on_delay, off_delay)
        self.hysteresis = bounds
        self.min_conf = checked_confidence(min_conf)
        self.timeout = timeout
        self._count = 0
        self.reset()

    # Selectors ----------------------------------------------------------------

    @property
    def started(self) -> EventSelector[StateStarted]:
        return EventSelector(StateStarted, self.name)

    @property
    def ended(self) -> EventSelector[StateEnded]:
        return EventSelector(StateEnded, self.name)

    def became(self, value: Hashable) -> EventSelector[StateStarted]:
        """Selector for a specific value starting, e.g. ``light.became("red")``."""
        return self.started.where(lambda e: e.value == value)

    # Current state ------------------------------------------------------------

    @property
    def value(self) -> Any:
        """Current confirmed value, or ``None`` if unknown."""
        return None if self._unverified or self._current is UNKNOWN else self._current

    @property
    def active(self) -> bool:
        """Whether a tracked state is in progress (for yes/no: currently "yes")."""
        return not self._unverified and self._tracked(self._current)

    @property
    def since(self) -> float | None:
        """When the current state began."""
        return self._start_t if self.active else None

    # Logic ----------------------------------------------------------------------

    def reset(self) -> None:
        self.last = None
        self._unverified = False
        self._proposed: Any = UNKNOWN
        self._current: Any = UNKNOWN
        self._state_id: str | None = None
        self._start_t = 0.0
        self._peak = 0.0
        self._candidate: Any = UNKNOWN
        self._candidate_since = 0.0
        self._candidate_conf = 0.0
        self._last_t: float | None = None

    def _tracked(self, value: Any) -> bool:
        if value is UNKNOWN:
            return False
        return value is True if self.kind == "yes_no" else True

    def _classify(self, observation: Observation) -> Any:
        conf = observation.conf or 0.0
        if self.min_conf is not None and conf < self.min_conf:
            return UNKNOWN
        if self.kind == "choice":
            return observation.value
        if self.hysteresis is None:
            return bool(observation.value)
        upper, lower = self.hysteresis
        p_yes = observation.probs.get("yes")
        if p_yes is None:
            p_yes = conf if observation.value else 1.0 - conf
        if self.active and self._current is True:
            return not p_yes <= lower
        return p_yes >= upper

    def _delay_for(self, value: Any) -> float:
        on_delay, off_delay = self.debounce
        if self._tracked(value):
            return on_delay
        # Untracked ("no"): leaving a "yes" state takes the off delay; establishing the
        # initial "no" emits nothing, so it is accepted immediately.
        return off_delay if self._tracked(self._current) else 0.0

    def _end(self, t: float, reason: str, source: str) -> list[SignalEvent]:
        if not self.active or self._state_id is None:
            return []
        event = StateEnded(
            t=t,
            name=self.name,
            source=source,
            id=self._state_id,
            value=self._current,
            start_t=self._start_t,
            peak_conf=self._peak,
            reason=reason,
        )
        self._state_id = None
        return [event]

    @property
    def current_value(self) -> Any:
        return self.value

    def update(self, observation: Observation) -> list[SignalEvent]:
        events: list[SignalEvent] = []
        t = observation.t
        if self._last_t is not None and t - self._last_t > self.timeout:
            events += self._end(self._last_t, "stale", observation.source)
            self._clear_state()
        self._last_t = t
        self.last = observation

        value = self._classify(observation)
        if value is UNKNOWN:
            return events
        conf = observation.conf or 0.0
        if value == self._proposed:
            return events
        self._proposed = UNKNOWN
        if value == self._current:
            self._candidate = UNKNOWN
            if self.active:
                self._peak = max(self._peak, conf)
            return events
        if value != self._candidate:
            self._candidate, self._candidate_since, self._candidate_conf = value, t, conf
        else:
            self._candidate_conf = max(self._candidate_conf, conf)
        if t - self._candidate_since < self._delay_for(value) - _EPSILON:
            return events

        begin = self._candidate_since
        if self.kind == "choice" and self.require_verification:
            # Keep the admitted choice until its replacement passes verification.
            self._proposed, self._candidate = value, UNKNOWN
            self._count += 1
            events.append(
                StateStarted(
                    t=begin,
                    name=self.name,
                    source=observation.source,
                    id=f"{self.name}-{self._count}",
                    value=value,
                    previous=self.value,
                    confirmed_t=t,
                    conf=self._candidate_conf,
                )
            )
            return events
        events += self._end(begin, "changed", observation.source)
        previous = self.value
        self._unverified = self.require_verification and self._tracked(value)
        self._current, self._candidate = value, UNKNOWN
        if self._tracked(value):
            self._count += 1
            self._state_id = f"{self.name}-{self._count}"
            self._start_t, self._peak = begin, self._candidate_conf
            events.append(
                StateStarted(
                    t=begin,
                    name=self.name,
                    source=observation.source,
                    id=self._state_id,
                    value=value,
                    previous=previous,
                    confirmed_t=t,
                    conf=self._candidate_conf,
                )
            )
        return events

    def commit_choice(self, event: StateStarted) -> list[SignalEvent]:
        ended = self._end(event.t, "changed", event.source)
        self._current, self._proposed = event.value, UNKNOWN
        self._state_id, self._start_t, self._peak = event.id, event.t, event.conf
        return ended

    def admit(self, t: float) -> bool:
        self._unverified = False
        return True

    def finish(self, reason: str = "session_ended") -> list[SignalEvent]:
        source = self.last.source if self.last else ""
        end = self._last_t if self._last_t is not None else self._start_t
        events = self._end(end, reason, source)
        self._clear_state()
        return events

    def _clear_state(self) -> None:
        self._current, self._candidate, self._proposed = UNKNOWN, UNKNOWN, UNKNOWN
        self._unverified = False
        self._state_id = None
        self._last_t = None

    def options(self) -> dict[str, Any]:
        return {
            "debounce": list(self.debounce),
            "hysteresis": list(self.hysteresis) if self.hysteresis else None,
            "min_conf": self.min_conf,
            "timeout": self.timeout,
        }
