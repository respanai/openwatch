import asyncio
from typing import Any

import pytest

from openwatch import FilterEngine, OpenWatchError, SignalEvent, StateStarted, Verification
from openwatch.signals.verify import VerifierContext


class Context:
    model = "test"

    async def ask(self, question: Any) -> Any:
        raise RuntimeError("no provider")


def engine(kind: str) -> FilterEngine:
    return FilterEngine(
        [{"id": "door", "type": kind, "text": "Open?"}],
        {"door": {"debounce": 0}} if kind == "yes_no" else {},
    )


def result(kind: str, active: bool = True, t: float = 1) -> dict[str, Any]:
    return {"t": t, "answers": [{"question": "door", "value": {kind: active}, "confidence": 0.99}]}


@pytest.mark.parametrize("kind", ["yes_no", "moment"])
async def test_required_verifier_blocks_publication(kind: str) -> None:
    filters = engine(kind)
    called: list[tuple[str, str]] = []

    async def reject(event: SignalEvent, context: VerifierContext) -> Verification:
        called.append((event.name, context.model))
        return Verification(passed=False, source="check")

    filters.signal("door").verify(reject, require=True)
    assert not await filters.process_verified(result(kind), Context())
    assert filters.values["door"] is None
    assert called == [("door", "test")]
    assert not await filters.process_verified(result(kind, False, 2), Context())
    assert not filters.finish()
    assert not filters.timeline.events()


@pytest.mark.parametrize(("require", "passed"), [(False, False), (True, True)])
async def test_verdict_reaches_timeline(require: bool, passed: bool) -> None:
    filters = engine("yes_no")
    verdict = Verification(passed=passed, source="check")

    async def check(event: SignalEvent, context: VerifierContext) -> Verification:
        return verdict

    filters.signal("door").verify(check, require=require)
    events = await filters.process_verified(result("yes_no"), Context())
    assert isinstance(events[0], StateStarted)
    assert events[0].verification == verdict
    assert filters.timeline.events() == events
    assert len(filters.finish()) == 1


async def test_verification_error_is_visible() -> None:
    filters = engine("yes_no")
    filters.signal("door").verify(
        {"id": "check", "text": "Still open?", "type": "yes_no"}, require=True
    )
    with pytest.raises(OpenWatchError, match="no provider"):
        await filters.process_verified(result("yes_no"), Context())
    assert not filters.timeline.events()


@pytest.mark.parametrize("require", [True, False])
async def test_throttle_counts_only_published_moments(require: bool) -> None:
    filters = FilterEngine(
        [{"id": "door", "type": "moment", "text": "Open?"}], {"door": {"throttle": 5}}
    )
    calls: list[float] = []

    async def check(event: SignalEvent, context: VerifierContext) -> Verification:
        calls.append(event.t)
        return Verification(passed=event.t > 1, source="test")

    filters.signal("door").verify(check, require=require)
    for t in [1, 2, 3, 4, 7]:
        await filters.process_verified(result("moment", bool(t % 2), t), Context())
    assert calls == ([1, 3] if require else [1, 7])
    if require:
        assert filters.values["door"] == 3
    assert [event.t for event in filters.timeline.events()] == ([3] if require else [1, 7])


@pytest.mark.parametrize("invalid", [-0.1, 1.1, float("nan"), float("inf"), True])
def test_invalid_verifier_threshold(invalid: float) -> None:
    check = {"id": "again", "type": "yes_no", "text": "Still open?"}
    with pytest.raises(ValueError, match="min_conf"):
        engine("yes_no").signal("door").verify(check, min_conf=invalid, require=True)


async def test_invalid_verifier_confidence() -> None:
    filters = engine("yes_no")
    check = {"id": "again", "type": "yes_no", "text": "Still open?"}

    class Provider(Context):
        async def ask(self, question: Any) -> Any:
            return {"question": "again", "value": {"yes_no": True}, "confidence": float("nan")}

    filters.signal("door").verify(check, min_conf=0.7, require=True)
    with pytest.raises(OpenWatchError) as exc:
        await filters.process_verified(result("yes_no"), Provider())
    assert exc.value.code == "verification_error"
    assert not filters.timeline.events()


@pytest.mark.parametrize(
    ("answer", "confidence", "accepted"),
    [(True, 0.8, True), (False, 0.9, False), (True, 0.4, False)],
)
async def test_verify_with_v2_question_and_answer(
    answer: bool, confidence: float, accepted: bool
) -> None:
    filters = engine("yes_no")
    check = {"id": "again", "type": "yes_no", "text": "Still open?"}

    class Provider(Context):
        async def ask(self, question: Any) -> Any:
            assert question == check
            return {"question": "again", "value": {"yes_no": answer}, "confidence": confidence}

    filters.signal("door").verify(check, min_conf=0.7, require=True)
    events = await filters.process_verified(result("yes_no"), Provider())
    if not accepted:
        assert not events
        assert not filters.timeline.events()
        assert not filters.finish()
        return
    assert events[0].verification == Verification(
        passed=True, answer=True, conf=0.8, detail="Still open?", source="test ask"
    )


def test_count_does_not_support_onset_verification() -> None:
    with pytest.raises(TypeError, match="state or moment"):
        engine("count").signal("door").verify({"id": "check", "type": "yes_no", "text": "Open?"})


async def test_required_rejection_preserves_off_debounce() -> None:
    filters = FilterEngine([{"id": "door", "type": "yes_no", "text": "Open?"}])
    calls: list[float] = []

    async def reject(event: SignalEvent, context: VerifierContext) -> Verification:
        calls.append(event.t)
        return Verification(passed=False, source="check")

    filters.signal("door").verify(reject, require=True)
    # One negative sample per second must not re-arm a rejected onset.
    for tick in range(100):
        assert not await filters.process_verified(
            result("yes_no", tick % 10 != 9, tick / 10), Context()
        )
        assert filters.values["door"] is None
    assert calls == [0.0]

    for tick in range(100, 130):
        assert not await filters.process_verified(
            result("yes_no", tick >= 115, tick / 10), Context()
        )
    assert calls == [0.0, 11.5]
    assert not filters.timeline.events()


@pytest.mark.parametrize(
    "options",
    [
        {"timeout": -1},
        {"debounce": float("nan")},
        {"min_conf": 1.1},
        {"min_conf": 0.2, "minConf": 0.9},
        {"debounce": [True, 1]},
        {"hysteresis": [0.7, "0"]},
        {"debounce": "12"},
    ],
)
def test_invalid_state_filter(options: dict[str, Any]) -> None:
    with pytest.raises(OpenWatchError):
        FilterEngine([{"id": "door", "text": "Open?", "type": "yes_no"}], {"door": options})


@pytest.mark.parametrize(
    "filters", [[], 5, {"n": 5}, {"n": None}, {"n": {"integer": "false"}}, {"n": {"window": True}}]
)
def test_invalid_filter_shape(filters: Any) -> None:
    with pytest.raises(OpenWatchError) as exc:
        FilterEngine([{"id": "n", "text": "how many?", "type": "count"}], filters)
    assert exc.value.code == "invalid_config"


async def test_rejected_choice_preserves_admitted_state() -> None:
    f = FilterEngine(
        [{"id": "light", "text": "color?", "type": {"choice": ["green", "red"]}}],
        {"light": {"debounce": 0}},
    )

    async def check(event: SignalEvent, context: VerifierContext) -> Verification:
        return Verification(
            passed=isinstance(event, StateStarted) and event.value == "green", source="local"
        )

    f.signal("light").verify(check, require=True)
    for t, color in enumerate(["green", "red", "red"]):
        events = await f.process_verified(
            {
                "t": t,
                "answers": [{"question": "light", "value": {"choice": color}, "confidence": 1}],
            },
            Context(),
        )
        assert len(events) == (1 if t == 0 else 0)
        assert f.values["light"] == "green"
    assert len(f.finish()) == 1
    assert f.values["light"] is None


async def test_rejected_yes_preserves_false_and_requires_sustained_absence() -> None:
    f = FilterEngine(
        [{"id": "door", "type": "yes_no", "text": "Open?"}], {"door": {"debounce": [0, 1]}}
    )
    calls: list[float] = []

    async def verify(event: SignalEvent, context: VerifierContext) -> Verification:
        calls.append(event.t)
        return Verification(passed=len(calls) > 1, source="local")

    f.signal("door").verify(verify, require=True)
    for t, value in [(0, False), (1, True), (1.1, False), (1.2, True), (2, False), (3, False)]:
        assert not await f.process_verified(result("yes_no", value, t), Context())
        assert f.values["door"] is False
    assert len(await f.process_verified(result("yes_no", True, 4), Context())) == 1
    assert calls == [1, 4]


@pytest.mark.parametrize("raises", [False, True])
@pytest.mark.parametrize("required", [False, True])
async def test_finish_discards_late_verification(raises: bool, required: bool) -> None:
    f = engine("yes_no")
    started, release = asyncio.Event(), asyncio.Event()

    async def verify(event: SignalEvent, context: VerifierContext) -> Verification:
        started.set()
        await release.wait()
        if raises:
            raise ValueError("late rejection")
        return Verification(passed=True, source="local")

    f.signal("door").verify(verify, require=required)
    pending = asyncio.create_task(f.process_verified(result("yes_no"), Context()))
    await started.wait()
    assert f.finish() == []
    release.set()
    assert await pending == []
    assert f.values["door"] is None


@pytest.mark.parametrize("cancel", [False, True])
async def test_retry_interrupted_state_verification(cancel: bool) -> None:
    f = engine("yes_no")
    attempts = 0

    async def verify(event: SignalEvent, context: VerifierContext) -> Verification:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            if cancel:
                raise asyncio.CancelledError
            raise RuntimeError("verifier unavailable")
        return Verification(passed=True, source="local")

    f.signal("door").verify(verify, require=True)
    with pytest.raises(asyncio.CancelledError if cancel else OpenWatchError):
        await f.process_verified(result("yes_no"), Context())
    events = await f.process_verified(result("yes_no", True, 2), Context())
    assert attempts == 2
    assert len(events) == 1
    assert events[0].t == 2
    assert f.timeline.events() == events


@pytest.mark.parametrize("reset", [False, True])
async def test_discard_superseded_state_verification(reset: bool) -> None:
    f = engine("yes_no")
    started, release = asyncio.Event(), asyncio.Event()

    async def verify(event: SignalEvent, context: VerifierContext) -> Verification:
        if event.t == 1:
            started.set()
            await release.wait()
        return Verification(passed=True, source="local")

    signal = f.signal("door").verify(verify, require=True)
    pending = asyncio.create_task(f.process_verified(result("yes_no"), Context()))
    await asyncio.wait_for(started.wait(), 1)
    if reset:
        signal.reset()
    else:
        await f.process_verified(result("yes_no", False, 2), Context())
    newer = await f.process_verified(result("yes_no", True, 3), Context())
    release.set()
    assert await pending == []
    assert len(newer) == 1
    assert f.timeline.events() == newer


@pytest.mark.parametrize("kind", ["yes_no", "moment"])
@pytest.mark.parametrize("failure", [True, False])
async def test_reset_discards_late_verdict(kind: str, failure: bool) -> None:
    f = engine(kind)
    started, release = asyncio.Event(), asyncio.Event()

    async def check(event: SignalEvent, context: VerifierContext) -> Verification:
        started.set()
        await release.wait()
        if failure:
            raise ValueError("obsolete check")
        return Verification(passed=True, source="local")

    signal = f.signal("door").verify(check, require=True)
    pending = asyncio.create_task(f.process_verified(result(kind), Context()))
    await asyncio.wait_for(started.wait(), 1)
    signal.reset()
    release.set()
    assert await pending == []
    assert f.values["door"] is None
    assert not f.timeline.events()


async def test_choice_glitch_preserves_rejection() -> None:
    f = FilterEngine([{"id": "light", "text": "color?", "type": {"choice": ["red", "blue"]}}])
    calls: list[float] = []

    async def reject(event: SignalEvent, context: VerifierContext) -> Verification:
        calls.append(event.t)
        return Verification(passed=False, source="local")

    f.signal("light").verify(reject, require=True)
    for t, color in [
        (0, "red"),
        (0.6, "red"),
        (0.7, "blue"),
        (0.8, "red"),
        (1.4, "red"),
        (2, "blue"),
        (2.6, "blue"),
    ]:
        answer = {"question": "light", "value": {"choice": color}, "confidence": 1}
        await f.process_verified({"t": t, "answers": [answer]}, Context())
    assert calls == [0, 2]


async def test_choice_return_uses_on_delay_and_keeps_peak() -> None:
    from openwatch import StateEnded

    f = FilterEngine([{"id": "light", "text": "color?", "type": {"choice": ["green", "red"]}}])
    calls: list[float] = []

    async def check(event: SignalEvent, context: VerifierContext) -> Verification:
        calls.append(event.t)
        return Verification(
            passed=isinstance(event, StateStarted) and event.value == "green", source="test"
        )

    f.signal("light").verify(check, require=True)
    for t, color, confidence in [
        (0, "green", 0.8),
        (0.6, "green", 0.8),
        (1, "red", 1),
        (1.6, "red", 1),
        (1.7, "green", 0.99),
        (2.5, "green", 0.7),
        (2.6, "red", 1),
        (3.2, "red", 1),
    ]:
        answer = {"question": "light", "value": {"choice": color}, "confidence": confidence}
        await f.process_verified({"t": t, "answers": [answer]}, Context())
    ended = f.finish()[0]
    assert isinstance(ended, StateEnded)
    assert ended.peak_conf == 0.99
    assert calls == [0, 1, 2.6]


def test_oversized_count_preserves_level() -> None:
    filters = FilterEngine([{"id": "n", "text": "people?", "type": "count"}])
    filters.process_answer(0, {"question": "n", "value": {"count": 2}})
    assert not filters.process_answer(1, {"question": "n", "value": {"count": 10**400}})
    assert filters.values["n"] == 2


def test_finite_count_median() -> None:
    filters = FilterEngine([{"id": "n", "text": "people?", "type": "count"}])
    for t, value in enumerate([1e308, 1.5e308]):
        filters.process_answer(t, {"question": "n", "value": {"count": value}})
    assert filters.values["n"] == 1.25e308


def test_active_segment_outlives_event_history() -> None:
    filters = FilterEngine(
        [{"id": "door", "type": "yes_no", "text": "open?"}],
        {"door": {"debounce": 0, "timeout": 7200}},
    )
    answer = {"question": "door", "value": {"yes_no": True}, "confidence": 1}
    filters.process_answer(0, answer)
    filters.process_answer(3601, answer)
    assert not filters.timeline.events()
    assert filters.timeline.segments("door") == [(0, None, True)]
    filters.finish()
    assert filters.timeline.segments("door") == [(0, 3601, True)]
    filters.process_answer(7202, answer)
    assert filters.timeline.segments("door") == [(7202, None, True)]
    filters.signal("door").reset()
    assert not filters.timeline.segments("door")
    filters.process_answer(7203, answer)
    filters.signal("door").finish()
    assert not filters.timeline.segments("door")
    filters.finish()
    assert not filters.timeline.segments("door")


def test_timeline_text_limit() -> None:
    filters = engine("yes_no")
    filters.process_result(result("yes_no"))
    filters.finish()
    timeline = filters.timeline
    assert len(timeline.events()) == 2
    assert timeline.to_text(max_lines=0) == "... 2 earlier lines omitted"
    assert timeline.to_text(max_lines=1).splitlines() == [
        "... 1 earlier lines omitted",
        timeline.to_text().splitlines()[-1],
    ]


async def test_follow_up_uses_stream_question_normalization() -> None:
    original = {"id": " check ", "text": " Still open? ", "type": "yes_no"}
    seen: list[Any] = []

    class Provider(Context):
        async def ask(self, question: Any) -> Any:
            seen.append(question)
            return {"question": "check", "value": {"yes_no": True}, "confidence": 0.9}

    filters = engine("yes_no")
    filters.signal("door").verify(original, require=True)
    events = await filters.process_verified(result("yes_no"), Provider())
    assert len(events) == 1
    assert seen == [{"id": "check", "text": "Still open?", "type": "yes_no"}]
    assert original["id"] == " check "
    assert original["text"] == " Still open? "


@pytest.mark.parametrize(
    ("kind", "qid", "value"),
    [
        ("count", "check", {"count": "0"}),
        ("moment", "check", {"moment": False, "yes_no": True}),
        ("yes_no", "other", {"yes_no": True}),
    ],
)
async def test_required_verifier_rejects_malformed_answers(kind: str, qid: str, value: Any) -> None:
    class Provider(Context):
        async def ask(self, question: Any) -> Any:
            return {"question": qid, "value": value, "confidence": 0.9}

    filters = engine("yes_no")
    filters.signal("door").verify({"id": "check", "text": "Check?", "type": kind}, require=True)
    with pytest.raises(OpenWatchError) as caught:
        await filters.process_verified(result("yes_no"), Provider())
    assert caught.value.code == "verification_error"
    assert not filters.timeline.events()


async def test_verifier_keeps_question_private_from_provider() -> None:
    class Provider(Context):
        async def ask(self, question: Any) -> Any:
            assert question["type"]["choice"] == ["on", "off"]
            question["id"] = "provider"
            question["type"]["choice"].clear()
            return {"question": "check", "value": {"choice": "on"}, "confidence": 0.9}

    filters = engine("yes_no")
    filters.signal("door").verify(
        {"id": "check", "text": "Light?", "type": {"choice": ["on", "off"]}},
        require=True,
        accept=lambda answer: answer["value"]["choice"] == "on",
    )
    for t in (1, 3):
        assert len(await filters.process_verified(result("yes_no", t=t), Provider())) == 1
        await filters.process_verified(result("yes_no", False, t + 1), Provider())


async def test_verification_snapshots_coordinates_before_accept() -> None:
    points = [{"x": 1, "y": 2, "score": 0.7}]

    class Provider(Context):
        async def ask(self, question: Any) -> Any:
            return {"question": "check", "value": {"points": points}, "confidence": 0.9}

    def accept(answer: Any) -> bool:
        points[0]["x"] = 99
        return True

    filters = engine("yes_no")
    filters.signal("door").verify(
        {"id": "check", "text": "Where?", "type": {"points": {"heatmap": False}}},
        require=True,
        accept=accept,
    )
    await filters.process_verified(result("yes_no"), Provider())
    points.clear()
    verdict = filters.timeline.events()[0].verification
    assert verdict is not None
    assert verdict.answer == [{"x": 1, "y": 2, "score": 0.7}]
