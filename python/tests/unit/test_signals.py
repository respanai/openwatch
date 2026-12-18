from __future__ import annotations

from typing import Any

import pytest

from openwatch.events import CountChanged, EventFired, SignalEvent, StateEnded, StateStarted
from openwatch.observations import Observation
from openwatch.signals import (
    CountSignal,
    EventSignal,
    LocationSignal,
    StateSignal,
    signal_for,
)


def obs(
    t: float, value: Any, *, name: str = "w", kind: str = "yes_no", conf: float = 0.9, **extra: Any
) -> Observation:
    return Observation(
        t=t, name=name, kind=kind, value=value, source="span-03-v14", conf=conf, **extra
    )


def feed(signal: Any, values: list[tuple[float, Any]], **kw: Any) -> list[SignalEvent]:
    events: list[SignalEvent] = []
    for t, value in values:
        events += signal.update(obs(t, value, **kw))
    return events


def summary(events: list[SignalEvent]) -> list[tuple[str, float | None, Any]]:
    out: list[tuple[str, float | None, Any]] = []
    for e in events:
        if isinstance(e, StateStarted):
            out.append(("started", e.t, e.value))
        elif isinstance(e, StateEnded):
            out.append(("ended", e.t, e.reason))
    return out


def ticks(values: str, dt: float = 0.2) -> list[tuple[float, bool]]:
    """``"nnyyyy"`` -> [(0.0, False), (0.2, False), (0.4, True), ...]."""
    return [(round(i * dt, 6), c == "y") for i, c in enumerate(values)]


class TestStateSignal:
    def test_yes_state_starts_and_ends_after_debounce(self) -> None:
        signal = StateSignal(
            {"id": "w", "text": "is someone on the floor", "type": "yes_no"}, debounce=(0.6, 1.0)
        )
        events = feed(signal, ticks("nnyyyyyynnnnnnn"))
        assert summary(events) == [("started", 0.4, True), ("ended", 1.6, "changed")]
        started = events[0]
        assert isinstance(started, StateStarted)
        assert (started.confirmed_t, started.previous, started.id) == (1.0, False, "w-1")
        ended = events[1]
        assert isinstance(ended, StateEnded)
        assert ended.id == "w-1"
        assert ended.duration == pytest.approx(1.2)

    def test_flicker_shorter_than_hold_is_ignored(self) -> None:
        signal = StateSignal({"id": "w", "text": "x", "type": "yes_no"}, debounce=(0.6, 1.0))
        assert feed(signal, ticks("nnynynnyn")) == []
        assert not signal.active

    def test_brief_no_inside_a_yes_state_does_not_end_it(self) -> None:
        signal = StateSignal({"id": "w", "text": "x", "type": "yes_no"}, debounce=(0.4, 1.0))
        events = feed(signal, ticks("yyyyynnyyyy"))
        assert summary(events) == [("started", 0.0, True)]
        assert signal.active
        assert signal.since == 0.0

    def test_confidence_band_holds_the_current_state(self) -> None:
        signal = StateSignal(
            {"id": "w", "text": "x", "type": "yes_no"}, debounce=0, hysteresis=(0.7, 0.3)
        )
        p_yes = [0.5, 0.75, 0.5, 0.35, 0.29, 0.5, 0.69]
        events: list[SignalEvent] = []
        for i, p in enumerate(p_yes):
            events += signal.update(obs(round(i * 0.2, 6), p > 0.5, probs={"yes": p, "no": 1 - p}))
        assert summary(events) == [("started", 0.2, True), ("ended", 0.8, "changed")]

    def test_choice_changes_end_one_state_and_start_the_next(self) -> None:
        signal = StateSignal(
            {"id": "w", "text": "light", "type": {"choice": ["red", "green"]}}, debounce=0.4
        )
        values = [(round(i * 0.2, 6), v) for i, v in enumerate(["red"] * 3 + ["green"] * 4)]
        events = feed(signal, values, kind="choice")
        assert summary(events) == [
            ("started", 0.0, "red"),
            ("ended", 0.6, "changed"),
            ("started", 0.6, "green"),
        ]
        last = events[-1]
        assert isinstance(last, StateStarted)
        assert last.previous == "red"
        assert signal.became("green").matches(last)
        assert not signal.became("red").matches(last)

    def test_gap_longer_than_timeout_ends_as_stale(self) -> None:
        signal = StateSignal({"id": "w", "text": "x", "type": "yes_no"}, debounce=0, timeout=3.0)
        events = feed(signal, [(0.0, True), (1.0, True), (5.0, True)])
        assert summary(events) == [
            ("started", 0.0, True),
            ("ended", 1.0, "stale"),
            ("started", 5.0, True),
        ]

    def test_finish_closes_an_open_state(self) -> None:
        signal = StateSignal({"id": "w", "text": "x", "type": "yes_no"}, debounce=0)
        feed(signal, [(0.0, True), (0.5, True)])
        assert summary(signal.finish()) == [("ended", 0.5, "session_ended")]
        assert signal.finish() == []

    def test_low_confidence_answers_are_ignored(self) -> None:
        signal = StateSignal({"id": "w", "text": "x", "type": "yes_no"}, debounce=0, min_conf=0.8)
        assert feed(signal, [(0.0, True)], conf=0.5) == []
        assert summary(feed(signal, [(0.2, True)], conf=0.9)) == [("started", 0.2, True)]

    def test_validation(self) -> None:
        with pytest.raises(TypeError):
            StateSignal({"id": "x", "text": "x", "type": "moment"})
        with pytest.raises(ValueError, match="two values"):
            StateSignal({"id": "x", "text": "x", "type": "yes_no"}, hysteresis=0.7)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="lower <= upper"):
            StateSignal({"id": "x", "text": "x", "type": "yes_no"}, hysteresis=(0.3, 0.7))
        with pytest.raises(ValueError, match="yes_no questions only"):
            StateSignal(
                {"id": "x", "text": "x", "type": {"choice": ["a", "b"]}}, hysteresis=(0.7, 0.3)
            )
        with pytest.raises(ValueError, match=">= 0"):
            StateSignal({"id": "x", "text": "x", "type": "yes_no"}, debounce=(-1, 1))


class TestEventSignal:
    def test_fires_at_onset_for_every_occurrence(self) -> None:
        signal = EventSignal({"id": "m", "text": "a fall", "type": "moment"}, throttle=2.0)
        events: list[SignalEvent] = []
        for t, fired in [(0.0, False), (1.0, True), (1.2, True), (3.5, True)]:
            events += signal.update(
                obs(t, fired, name="m", kind="moment", fired=fired, meta={"onset": t - 0.1})
            )
        # The signal reports every fire; throttling happens at delivery.
        assert all(isinstance(e, EventFired) for e in events)
        assert [e.t for e in events] == pytest.approx([0.9, 1.1, 3.4])
        assert signal.count == 3

    def test_throttle_gate(self) -> None:
        signal = EventSignal({"id": "m", "text": "a fall", "type": "moment"}, throttle=2.0)
        assert [signal.admit(t) for t in (0.9, 1.1, 2.8, 3.4)] == [True, False, False, True]
        signal.reset()
        assert signal.admit(3.5)

    def test_min_conf(self) -> None:
        signal = EventSignal({"id": "m", "text": "x", "type": "moment"}, min_conf=0.5)
        low = obs(0.0, True, name="m", kind="moment", fired=True, conf=0.2)
        assert signal.update(low) == []


class TestLevelSignal:
    def test_median_and_deadband(self) -> None:
        signal = CountSignal(
            {"id": "n", "text": "people", "type": "count"}, window=0.5, deadband=0.6
        )
        values = [1.1, 0.9, 1.4, 1.5, 2.2, 2.3, 2.1, 2.4, 1.6, 2.0]
        events: list[SignalEvent] = []
        for i, v in enumerate(values):
            events += signal.update(obs(i * 0.2, v, name="n", kind="number"))
        changes = [(e.previous, e.value) for e in events if isinstance(e, CountChanged)]
        assert changes == [(None, 1.0), (1.0, 2.0)]
        assert signal.value == 2.0


def test_region_keeps_latest_location() -> None:
    from openwatch.client import Where

    signal = LocationSignal(
        {"id": "b", "text": "the cup", "type": {"boxes": {"heatmap": False}}}, min_conf=0.5
    )
    signal.update(obs(0.0, None, name="b", kind="box", where=Where(box=(0.1, 0.1, 0.2, 0.2))))
    signal.update(
        obs(0.2, None, name="b", kind="box", conf=0.1, where=Where(box=(0.9, 0.9, 1.0, 1.0)))
    )
    assert signal.box == (0.1, 0.1, 0.2, 0.2)


def test_signal_for_picks_the_default_per_type() -> None:
    assert isinstance(signal_for({"id": "x", "text": "x", "type": "moment"}), EventSignal)
    assert isinstance(
        signal_for({"id": "x", "text": "x", "type": "yes_no"}, debounce=1.0), StateSignal
    )
    assert isinstance(signal_for({"id": "x", "text": "x", "type": "count"}), CountSignal)
    assert isinstance(
        signal_for({"id": "x", "text": "x", "type": {"boxes": {"heatmap": False}}}), LocationSignal
    )
    with pytest.raises(TypeError):
        signal_for({"id": "x", "text": "x", "type": "moment"}, hysteresis=(0.7, 0.3))


def test_event_throttle_is_off_by_default() -> None:
    signal = EventSignal({"id": "m", "text": "x", "type": "moment"})
    fires = [
        obs(t, True, name="m", kind="moment", fired=True, meta={"onset": t})
        for t in (0.0, 0.2, 0.4)
    ]
    assert len([e for o in fires for e in signal.update(o)]) == 3
