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


async def test_verify_with_v2_question_and_answer() -> None:
    filters = engine("yes_no")
    check = {"id": "again", "type": "yes_no", "text": "Still open?"}

    class Provider(Context):
        async def ask(self, question: Any) -> Any:
            assert question == check
            return {"question": "again", "value": {"yes_no": True}, "confidence": 0.8}

    filters.signal("door").verify(check, min_conf=0.7, require=True)
    events = await filters.process_verified(result("yes_no"), Provider())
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
    "options", [{"timeout": -1}, {"debounce": float("nan")}, {"min_conf": 1.1}]
)
def test_invalid_state_filter(options: dict[str, float]) -> None:
    with pytest.raises(OpenWatchError):
        FilterEngine([{"id": "door", "text": "Open?", "type": "yes_no"}], {"door": options})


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
