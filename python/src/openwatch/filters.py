from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any, cast

from .answer import observation_from_answer
from .errors import OpenWatchError
from .events import EventFired, SignalEvent, StateEnded, StateStarted, Verification
from .protocol import validated_kind
from .signals import CountSignal, EventSignal, LocationSignal, Signal, StateSignal
from .signals.verify import VerifierContext
from .timeline import Timeline


def _extract_min_conf(opts: Mapping[str, Any]) -> float | None:
    raw = opts.get("min_conf")
    if raw is None:
        raw = opts.get("minConf")
    return float(raw) if raw is not None else None


class FilterEngine:
    """Pure Python client-side 8-filter perception engine backed by :mod:`openwatch.signals`.

    Runs :class:`StateSignal`, :class:`EventSignal`, :class:`CountSignal`, and
    :class:`LocationSignal` over incoming v2 ``FrameResult`` answers, maintaining live
    ``values`` and a :class:`~openwatch.timeline.Timeline`.
    """

    def __init__(
        self,
        questions: Sequence[Mapping[str, Any]],
        filters: Mapping[str, Mapping[str, Any]] | None = None,
        *,
        timeline_max_seconds: float | None = 3600.0,
        gate_events: bool = True,
    ) -> None:
        known_ids: set[str] = set()
        for q in questions:
            qid = str(q.get("id", "")).strip()
            if not qid:
                raise OpenWatchError("question id must not be empty", code="invalid_config")
            if qid in known_ids:
                raise OpenWatchError(f"duplicate question id {qid!r}", code="invalid_config")
            known_ids.add(qid)

        flt_map = dict(filters) if filters else {}
        for key in flt_map:
            if key not in known_ids:
                raise OpenWatchError(
                    f"filter references unknown question id {key!r}",
                    code="invalid_config",
                )

        self._order: list[str] = []
        self._signals: dict[str, Signal] = {}
        self._suppressed: set[tuple[str, str]] = set()
        self._kinds: dict[str, str] = {}
        self._gate_events = gate_events
        self.timeline = Timeline(max_seconds=timeline_max_seconds)

        _expected_signal_by_kind = {
            "yes_no": "state",
            "choice": "state",
            "moment": "event",
            "count": "count",
            "points": "location",
            "boxes": "location",
        }

        for q in questions:
            qid = str(q["id"]).strip()
            kind = validated_kind(q)
            opts = flt_map.get(qid, {})
            declared_signal = opts.get("signal")
            if declared_signal is not None and declared_signal != _expected_signal_by_kind[kind]:
                raise OpenWatchError(
                    f"signal {declared_signal!r} is incompatible with question type {kind!r}",
                    code="invalid_config",
                )
            min_conf = _extract_min_conf(opts)

            try:
                signal: Signal
                if kind in ("yes_no", "choice"):
                    debounce = opts.get("debounce", (0.6, 1.0))
                    hysteresis = opts.get("hysteresis")
                    timeout = float(opts.get("timeout", 3.0))
                    signal = StateSignal(
                        q,
                        debounce=debounce,
                        hysteresis=hysteresis,
                        min_conf=min_conf,
                        timeout=timeout,
                    )
                elif kind == "moment":
                    throttle = float(opts.get("throttle", 0.0))
                    signal = EventSignal(
                        q,
                        throttle=throttle,
                        min_conf=min_conf,
                    )
                elif kind == "count":
                    window = float(opts.get("window", 1.0))
                    deadband = float(opts.get("deadband", 0.6))
                    integer = bool(opts.get("integer", True))
                    signal = CountSignal(
                        q,
                        window=window,
                        deadband=deadband,
                        integer=integer,
                        min_conf=min_conf,
                    )
                else:
                    signal = LocationSignal(q, min_conf=min_conf)
            except (TypeError, ValueError) as exc:
                raise OpenWatchError(str(exc), code="invalid_config") from exc

            self._order.append(qid)
            self._kinds[qid] = kind
            self._signals[qid] = signal

    @property
    def question_kinds(self) -> dict[str, str]:
        """Mapping of question id to canonical v2 question kind."""
        return dict(self._kinds)

    def signal(self, question_id: str) -> Signal:
        """Return the underlying :class:`Signal` for ``question_id``."""
        return self._signals[question_id]

    def process_result(self, frame_result: Mapping[str, Any]) -> list[SignalEvent]:
        """Feed one ``FrameResult`` dict through all matching signals and return emitted events."""
        t = float(frame_result.get("t", 0.0))
        raw_answers = frame_result.get("answers")
        answers: Sequence[Any] = (
            cast("Sequence[Any]", raw_answers)
            if isinstance(raw_answers, Sequence) and not isinstance(raw_answers, str | bytes)
            else ()
        )
        emitted: list[SignalEvent] = []
        for ans in answers:
            if isinstance(ans, Mapping):
                emitted.extend(self.process_answer(t, cast("Mapping[str, Any]", ans)))
        return emitted

    async def process_verified(
        self, frame_result: Mapping[str, Any], context: VerifierContext
    ) -> list[SignalEvent]:
        """Verify onsets in observation order, before either timeline or queue publication."""
        accepted: list[SignalEvent] = []
        t = float(frame_result.get("t", 0))
        for answer in frame_result.get("answers") or ():
            if not isinstance(answer, Mapping):
                continue
            for event in self._observe(t, cast(Mapping[str, Any], answer)):
                if self._hidden_end(event):
                    continue
                if isinstance(event, StateStarted | EventFired):
                    signal = self.signal(event.name)
                    if self._gate_events and not signal.can_deliver(event.t):
                        continue
                    if signal.verifier is not None:
                        try:
                            verdict = await signal.verifier(event, context)
                            if (
                                not isinstance(cast(object, verdict), Verification)
                                or type(verdict.passed) is not bool
                            ):
                                raise TypeError("invalid verification result")
                        except Exception as exc:
                            raise OpenWatchError(
                                f"verification failed for {event.name}: {exc}",
                                code="verification_error",
                            ) from exc
                        if signal.require_verification and not verdict.passed:
                            if isinstance(event, StateStarted):
                                self._suppressed.add((event.name, event.id))
                            continue
                        event = replace(event, verification=verdict)
                    if self._gate_events and not signal.admit(event.t):
                        continue
                self.timeline.add_event(event)
                accepted.append(event)
        return accepted

    def _hidden_end(self, event: SignalEvent) -> bool:
        if isinstance(event, StateEnded) and (event.name, event.id) in self._suppressed:
            self._suppressed.remove((event.name, event.id))
            return True
        return False

    def process_answer(self, t: float, answer: Mapping[str, Any]) -> list[SignalEvent]:
        signal = self._signals.get(str(answer.get("question", "")))
        if signal is not None and signal.verifier is not None:
            raise OpenWatchError(
                "use await process_verified(result, context) with verified signals",
                code="invalid_config",
            )
        events = self._observe(t, answer)
        if signal is not None and self._gate_events:
            events = [event for event in events if signal.admit(event.t)]
        for event in events:
            self.timeline.add_event(event)
        return events

    def _observe(self, t: float, answer: Mapping[str, Any]) -> list[SignalEvent]:
        """Feed one v2 ``Answer`` dict at video time ``t`` into its signal."""
        qid = str(answer.get("question", ""))
        signal = self._signals.get(qid)
        if signal is None:
            return []

        obs = observation_from_answer(t, qid, signal.kind, answer)
        if obs is None:
            return []

        self.timeline.add_observation(obs)
        return signal.update(obs)

    def finish(self, reason: str = "stream_ended") -> list[SignalEvent]:
        """Close any active states and record their :class:`StateEnded` events."""
        emitted: list[SignalEvent] = []
        for qid in self._order:
            for ev in self._signals[qid].finish(reason):
                if self._hidden_end(ev):
                    continue
                self.timeline.add_event(ev)
                emitted.append(ev)
        return emitted

    @property
    def values(self) -> dict[str, Any]:
        """Snapshot of current filtered values per question id."""
        return {qid: self._signals[qid].current_value for qid in self._order}

    def timeline_text(self) -> str:
        """Render the :class:`Timeline` as compact human- and LLM-readable text."""
        return self.timeline.to_text()
