"""Record raw answers and replay signals offline.

Signals only depend on answers, so a recording lets you tune hysteresis and
thresholds without sending a single frame again::

    session = Session(VideoFile("lab.mp4"), [...], record="runs/lab.jsonl")
    session.run()

    result = replay("runs/lab.jsonl", options={"down": {"debounce": 1.0, "hysteresis": (0.7, 0.4)}})
    print(result.timeline.to_text())
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any

from .client import FrameResult
from .events import (
    EventFired,
    FrameAnswered,
    SessionEnded,
    SessionEvent,
    SignalEvent,
    WeightChanged,
)
from .signals import EventSignal, SignalSet, signal_for
from .timeline import Timeline
from .watches import Watch, coerce_watch

__all__ = ["FORMAT_VERSION", "Recorder", "Recording", "ReplayResult", "replay"]

FORMAT_VERSION = 1


class Recorder:
    """Writes a session's raw answers to JSON Lines. Use as an event listener."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._file: IO[str] | None = None

    def start(self, *, watches: list[Watch], meta: Mapping[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("w", encoding="utf-8")
        self._write(
            {
                "type": "header",
                "version": FORMAT_VERSION,
                "watches": [w.to_api() for w in watches],
                **meta,
            }
        )

    def __call__(self, event: SessionEvent) -> None:
        if self._file is None:
            return
        if isinstance(event, FrameAnswered):
            self._write(
                {
                    "type": "frame",
                    "t": event.t,
                    "frame_index": event.frame_index,
                    "stream_id": event.stream_id,
                    "model": event.model,
                    "captured_at": event.captured_at,
                    "sent_at": event.sent_at,
                    "answered_at": event.answered_at,
                    "dropped": event.dropped,
                    "result": event.result.model_dump(mode="json"),
                }
            )
        elif isinstance(event, WeightChanged):
            self._write({"type": "weight", "previous": event.previous, "current": event.current})
        elif isinstance(event, SessionEnded):
            self._write({"type": "end", "reason": event.reason})
            self.close()

    def _write(self, row: Mapping[str, Any]) -> None:
        assert self._file is not None
        self._file.write(json.dumps(row, separators=(",", ":")) + "\n")
        self._file.flush()

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


@dataclass
class Recording:
    """A loaded recording: the watches and every answered frame."""

    watches: list[Watch]
    frames: list[FrameAnswered]
    meta: dict[str, Any] = field(default_factory=lambda: dict[str, Any]())

    @classmethod
    def load(cls, path: str | Path) -> Recording:
        watches: list[Watch] = []
        frames: list[FrameAnswered] = []
        meta: dict[str, Any] = {}
        lines = [
            line for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()
        ]
        for idx, line in enumerate(lines):
            try:
                row: dict[str, Any] = json.loads(line)
            except json.JSONDecodeError:
                if idx == len(lines) - 1:
                    logging.getLogger("openwatch").warning(
                        "ignoring truncated final line in recording %s", path
                    )
                    break
                raise
            kind = row.pop("type", None)
            if kind == "header":
                if row.get("version") != FORMAT_VERSION:
                    raise ValueError(f"unsupported recording version {row.get('version')!r}")
                watches = [coerce_watch(w) for w in row.pop("watches")]
                meta = row
            elif kind == "frame":
                frames.append(
                    FrameAnswered(
                        t=row["t"],
                        result=FrameResult.model_validate(row["result"]),
                        frame_index=row["frame_index"],
                        stream_id=row["stream_id"],
                        model=row["model"],
                        captured_at=row["captured_at"],
                        sent_at=row["sent_at"],
                        answered_at=row["answered_at"],
                        dropped=row.get("dropped", 0),
                    )
                )
        if not watches:
            raise ValueError(f"{path} has no header; is it a openwatch recording?")
        return cls(watches=watches, frames=frames, meta=meta)


def _admitted(signals: SignalSet, event: SignalEvent) -> bool:
    signal = signals[event.name]
    if isinstance(event, EventFired) and isinstance(signal, EventSignal):
        return signal.admit(event.t)
    return True


@dataclass
class ReplayResult:
    events: list[SignalEvent]
    timeline: Timeline
    signals: SignalSet


def replay(
    recording: Recording | str | Path,
    *,
    options: Mapping[str, Mapping[str, Any]] | None = None,
) -> ReplayResult:
    """Run signals over a recording offline.

    Each watch uses the signal options stored in the recording, updated with
    ``options[name]`` where given, so you can try new thresholds on old footage.
    """
    rec = recording if isinstance(recording, Recording) else Recording.load(recording)
    options = options or {}
    unknown = set(options) - {w.name for w in rec.watches}
    if unknown:
        raise KeyError(f"no watches named {sorted(unknown)} in the recording")
    recorded: Mapping[str, Mapping[str, Any]] = rec.meta.get("signals", {})
    signals = SignalSet(
        signal_for(w, **{**recorded.get(w.name, {}), **options.get(w.name, {})})
        for w in rec.watches
    )
    timeline = Timeline(max_seconds=None)
    events: list[SignalEvent] = []
    for frame in rec.frames:
        observations, frame_events = signals.process(frame)
        for observation in observations:
            timeline.add_observation(observation)
        events += frame_events
    events += signals.finish()
    events = [e for e in events if _admitted(signals, e)]  # throttles apply at delivery
    for event in events:
        timeline.add_event(event)
    return ReplayResult(events=events, timeline=timeline, signals=signals)
