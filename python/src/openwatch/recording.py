"""Record v2 stream results and replay them through the same offline filter engine."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any, Self

from .events import SignalEvent
from .streaming import FilterEngine
from .timeline import Timeline

FORMAT_VERSION = 2


class Recorder:
    """Write each dict from Stream.results() directly, including errors and client_seq."""

    def __init__(
        self,
        path: str | Path,
        *,
        questions: Sequence[Mapping[str, Any]],
        filters: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> None:
        self.path = Path(path)
        self._header = json.dumps(
            {
                "type": "header",
                "version": FORMAT_VERSION,
                "questions": list(questions),
                "filters": filters or {},
            }
        )
        self._file: IO[str] | None = None

    def __enter__(self) -> Self:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("w", encoding="utf-8", buffering=1)
        self._file.write(self._header + "\n")
        return self

    def write(self, result: Mapping[str, Any]) -> None:
        if self._file is None:
            raise RuntimeError("open the recorder with a with block before writing")
        self._file.write(json.dumps(result, separators=(",", ":")) + "\n")

    def __exit__(self, *args: object) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


@dataclass
class Recording:
    questions: list[dict[str, Any]]
    frames: list[dict[str, Any]]
    filters: dict[str, dict[str, Any]]

    @classmethod
    def load(cls, path: str | Path) -> Self:
        frames: list[dict[str, Any]] = []
        with Path(path).open(encoding="utf-8") as source:
            header = json.loads(source.readline())
            if header.get("type") != "header" or header.get("version") != FORMAT_VERSION:
                raise ValueError("expected an OpenWatch v2 recording")
            for line in source:
                if not line.strip():
                    continue
                try:
                    frame = json.loads(line)
                except json.JSONDecodeError:
                    if line.endswith("\n"):
                        raise
                    logging.getLogger("openwatch").warning("truncated final line in %s", path)
                    break
                frames.append(frame)
        return cls(header["questions"], frames, header.get("filters", {}))


@dataclass
class ReplayResult:
    events: list[SignalEvent]
    timeline: Timeline
    engine: FilterEngine


def replay(
    recording: Recording | str | Path,
    *,
    options: Mapping[str, Mapping[str, Any]] | None = None,
) -> ReplayResult:
    """Reapply the recorded filters with optional overrides keyed by question ID."""
    rec = recording if isinstance(recording, Recording) else Recording.load(recording)
    filters = dict(rec.filters)
    for key, overrides in (options or {}).items():
        filters[key] = {**filters.get(key, {}), **overrides}
    engine = FilterEngine(rec.questions, filters, timeline_max_seconds=None)
    events: list[SignalEvent] = []
    for frame in rec.frames:
        events.extend(engine.process_result(frame))
    events.extend(engine.finish())
    return ReplayResult(events, engine.timeline, engine)
