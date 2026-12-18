from pathlib import Path
from typing import Any

import pytest

from openwatch import FilterEngine, Recorder, Recording, replay


def test_v2_recording_round_trip_and_filter_overrides(tmp_path: Path) -> None:
    path = tmp_path / "frames.jsonl"
    questions = [{"id": "door", "type": "moment", "text": "Opened?"}]
    filters = {"door": {"throttle": 5}}
    engine = FilterEngine(questions, filters)
    frames: list[dict[str, Any]] = [
        {"seq": 0, "t": 0, "answers": [], "error": "model unavailable"},
        *[
            {
                "seq": i,
                "client_seq": i + 3,
                "t": i,
                "answers": [{"question": "door", "value": {"moment": True}, "confidence": 0.8}],
            }
            for i in (1, 2)
        ],
    ]
    with Recorder(path, questions=questions, filters=filters) as recorder:
        for frame in frames:
            recorder.write(frame)
            engine.process_result(frame)
    rec = Recording.load(path)
    assert rec.frames == frames
    assert rec.questions == questions
    assert [e.t for e in replay(rec).events] == [e.t for e in engine.timeline.events()] == [1]
    assert [e.t for e in replay(path, options={"door": {"throttle": 0}}).events] == [1, 2]


def test_legacy_recording_is_rejected(tmp_path: Path) -> None:
    path = tmp_path / "legacy.jsonl"
    path.write_text('{"type":"header","version":1,"watches":[]}', encoding="utf-8")
    with pytest.raises(ValueError, match="v2"):
        Recording.load(path)
