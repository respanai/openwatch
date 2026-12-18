"""Shared signal conformance cases (``spec/signals/*.json``).

Runs all 50 conformance cases against BOTH:
1. v2 :mod:`openwatch.signals` classes directly, and
2. v2 :class:`openwatch.streaming.FilterEngine` (testing question-to-watch mapping,
   filter option parsing, and v2 Answer decoding per S3).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from openwatch.client import Where
from openwatch.events import CountChanged, EventFired, SignalEvent, StateEnded, StateStarted
from openwatch.observations import Observation
from openwatch.signals import CountSignal, EventSignal, LocationSignal, Signal, StateSignal
from openwatch.streaming import FilterEngine, OpenWatchError
from openwatch.watches import coerce_watch

# The cases live at the repository root, shared with the TypeScript SDK.
SPEC_DIR = Path(__file__).resolve().parents[3] / "spec" / "signals"
TOLERANCE = 1e-6

SIGNALS: dict[str, type[Signal]] = {
    "event": EventSignal,
    "state": StateSignal,
    "count": CountSignal,
    "location": LocationSignal,
}

FIELDS: dict[type[SignalEvent], tuple[str, tuple[str, ...]]] = {
    EventFired: ("event_fired", ("t", "name", "source", "conf", "where")),
    StateStarted: (
        "state_started",
        ("t", "name", "source", "id", "value", "previous", "confirmed_t", "conf"),
    ),
    StateEnded: (
        "state_ended",
        ("t", "name", "source", "id", "value", "start_t", "peak_conf", "reason", "duration"),
    ),
    CountChanged: ("count_changed", ("t", "name", "source", "value", "previous")),
}

FINAL: dict[str, tuple[str, ...]] = {
    "event": ("count", "last_fired"),
    "state": ("value", "active", "since"),
    "count": ("value",),
    "location": ("box", "point"),
}


def _plain(value: Any) -> Any:
    if isinstance(value, Where):
        return {"point": _plain(value.point), "box": _plain(value.box)}
    if isinstance(value, tuple | list):
        return [_plain(v) for v in value]  # pyright: ignore[reportUnknownVariableType]
    return value


def event_dict(event: SignalEvent) -> dict[str, Any]:
    kind, fields = FIELDS[type(event)]
    return {"type": kind, **{f: _plain(getattr(event, f)) for f in fields}}


def observation(watch_name: str, watch_type: str, raw: dict[str, Any]) -> Observation:
    where = raw.get("where")
    return Observation(
        t=raw["t"],
        name=watch_name,
        kind=watch_type,
        value=raw.get("value"),
        source=raw.get("source", "span-03-v14"),
        conf=raw.get("conf"),
        where=Where.model_validate(where) if where is not None else None,
        probs=raw.get("probs") or {},
        fired=raw.get("fired"),
        meta={"onset": raw["onset"]} if raw.get("onset") is not None else {},
    )


def run_case(case: dict[str, Any]) -> dict[str, Any]:
    """Run one case through v2 openwatch.signals and return what happened."""
    watch = coerce_watch(case["watch"])
    signal = SIGNALS[case["signal"]](watch, **case.get("options", {}))
    defaults = case.get("defaults", {})
    events: list[SignalEvent] = []
    for raw in case.get("observations", []):
        events += signal.update(observation(watch.name, watch.type, {**defaults, **raw}))
    for reason in case.get("finish", []):
        events += signal.finish(reason)
    if case.get("gate"):
        assert isinstance(signal, EventSignal)
        events = [e for e in events if not isinstance(e, EventFired) or signal.admit(e.t)]
    final = {name: _plain(getattr(signal, name)) for name in FINAL[case["signal"]]}
    return {"events": [event_dict(e) for e in events], "final": final}


def _v2_question_from_watch(watch: dict[str, Any]) -> dict[str, Any]:
    """Map a spec watch dict into a Span-03 v2 Question payload."""
    wtype = watch["type"]
    qid = watch.get("name") or "w"
    text = watch["text"]
    if wtype == "yes_no":
        qtype: Any = "yes_no"
    elif wtype == "choice":
        qtype = {"choice": list(watch["options"])}
    elif wtype == "moment":
        qtype = "moment"
    elif wtype == "number":
        qtype = "count"
    elif wtype == "point":
        qtype = {"points": {"heatmap": False}}
    elif wtype == "box":
        qtype = {"boxes": {"heatmap": False}}
    else:
        qtype = wtype
    return {"id": qid, "text": text, "type": qtype}


def _v2_answer_from_obs(qid: str, watch_type: str, obs: dict[str, Any]) -> dict[str, Any]:
    """Encode a spec observation into a Span-03 v2 Answer dict for FilterEngine."""
    val = obs.get("value")
    if watch_type == "yes_no":
        encoded_val: Any = {"yes_no": val}
    elif watch_type == "choice":
        encoded_val = {"choice": val}
    elif watch_type == "moment":
        fired = obs.get("fired", val)
        encoded_val = {"moment": fired}
    elif watch_type == "number":
        encoded_val = {"count": val}
    elif watch_type == "point":
        if isinstance(val, list) and len(val) == 2:
            encoded_val = {"points": [{"x": val[0], "y": val[1], "score": obs.get("conf", 1.0)}]}
        else:
            encoded_val = {"points": []}
    elif watch_type == "box":
        if isinstance(val, list) and len(val) == 4:
            encoded_val = {
                "boxes": [
                    {
                        "x0": val[0],
                        "y0": val[1],
                        "x1": val[2],
                        "y1": val[3],
                        "score": obs.get("conf", 1.0),
                    }
                ]
            }
        else:
            encoded_val = {"boxes": []}
    else:
        encoded_val = val

    ans: dict[str, Any] = {
        "question": qid,
        "value": encoded_val,
        "source": obs.get("source", "span-03-v14"),
    }
    if "conf" in obs:
        ans["confidence"] = obs["conf"]
    if "probs" in obs:
        ans["probs"] = obs["probs"]
    if "onset" in obs:
        ans["onset"] = obs["onset"]
    if "where" in obs:
        ans["where"] = obs["where"]
    return ans


def run_case_v2_engine(case: dict[str, Any]) -> dict[str, Any]:
    """Run one spec case end-to-end through v2 :class:`FilterEngine` (S3)."""
    watch = case["watch"]
    q = _v2_question_from_watch(watch)
    qid = q["id"]
    opts = dict(case.get("options", {}))
    opts["signal"] = case["signal"]
    gate_events = bool(case.get("gate", False)) if case["signal"] == "event" else True
    engine = FilterEngine([q], {qid: opts}, gate_events=gate_events)

    defaults = case.get("defaults", {})
    events: list[SignalEvent] = []
    for seq, raw in enumerate(case.get("observations", [])):
        merged = {**defaults, **raw}
        ans = _v2_answer_from_obs(qid, watch["type"], merged)
        events += engine.process_result({"seq": seq, "t": merged["t"], "answers": [ans]})
    for reason in case.get("finish", []):
        events += engine.finish(reason)

    sig = engine.signal(qid)
    final = {name: _plain(getattr(sig, name)) for name in FINAL[case["signal"]]}
    return {"events": [event_dict(e) for e in events], "final": final}


def _same(actual: Any, expected: Any) -> bool:
    if isinstance(expected, float | int) and not isinstance(expected, bool):
        return (
            isinstance(actual, float | int)
            and not isinstance(actual, bool)
            and abs(actual - expected) <= TOLERANCE
        )
    if isinstance(expected, list):
        return (
            isinstance(actual, list)
            and len(actual) == len(expected)  # pyright: ignore[reportUnknownArgumentType]
            and all(_same(a, e) for a, e in zip(actual, expected, strict=True))  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]
        )
    if isinstance(expected, dict):
        return (
            isinstance(actual, dict)
            and actual.keys() == expected.keys()  # pyright: ignore[reportUnknownMemberType]
            and all(_same(actual[k], v) for k, v in expected.items())  # pyright: ignore[reportUnknownVariableType]
        )
    return type(actual) is type(expected) and actual == expected


def _cases() -> list[Any]:
    params: list[Any] = []
    for path in sorted(SPEC_DIR.glob("*.json")):
        for case in json.loads(path.read_text())["cases"]:
            params.append(pytest.param(case, id=f"{path.stem}: {case['description']}"))
    return params


@pytest.mark.parametrize("case", _cases())
def test_signal_spec(case: dict[str, Any]) -> None:
    if case.get("raises"):
        with pytest.raises((TypeError, ValueError)):
            run_case(case)
        return
    actual = run_case(case)
    expected = case["expected"]
    assert _same(actual["events"], expected["events"]), actual["events"]
    if "final" in expected:
        assert _same(actual["final"], expected["final"]), actual["final"]


@pytest.mark.parametrize("case", _cases())
def test_signal_spec_v2_filter_engine(case: dict[str, Any]) -> None:
    """S3: Run all 50 spec/signals/*.json cases through v2 FilterEngine."""
    if case.get("raises"):
        with pytest.raises(OpenWatchError):
            run_case_v2_engine(case)
        return
    actual = run_case_v2_engine(case)
    expected = case["expected"]
    assert _same(actual["events"], expected["events"]), actual["events"]
    if "final" in expected:
        assert _same(actual["final"], expected["final"]), actual["final"]
