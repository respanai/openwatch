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


def result(kind: str, active: bool = True, t: int = 1) -> dict[str, Any]:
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
    filters.signal("door").verify("yes_no:Still open?", require=True)
    with pytest.raises(OpenWatchError, match="no provider"):
        await filters.process_verified(result("yes_no"), Context())
    assert not filters.timeline.events()
