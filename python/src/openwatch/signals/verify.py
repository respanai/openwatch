"""Verifiers: second opinions on signal events.

A cheap, always-on watch proposes an event and a verifier confirms it before
handlers see it. :class:`AskVerifier` asks Span-03 a follow-up question from
the stream's memory; other models (vision LLMs) provide their own verifiers.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol

from ..client import Answer
from ..events import SignalEvent, Verification
from ..watches import WatchLike, coerce_watch

__all__ = ["AskVerifier", "Verifier", "VerifierContext"]


class VerifierContext(Protocol):
    """Minimal surface required by a verifier (e.g. a :class:`LiveConnection`)."""

    @property
    def model(self) -> str: ...

    async def ask(self, question: WatchLike) -> Any: ...


class Verifier(Protocol):
    """Decides whether a signal event is real."""

    async def __call__(self, event: SignalEvent, context: VerifierContext) -> Verification: ...


def _default_accept(answer: Answer) -> bool:
    return answer.value is True if answer.type in ("yes_no", "moment") else bool(answer.value)


class AskVerifier:
    """Verify by asking Span-03 a follow-up question about the same moment.

    By default a yes/no question passes on "yes". Pass ``accept`` for other
    answer types, e.g. ``accept=lambda a: a.value == "visitor"``.
    """

    def __init__(
        self,
        question: WatchLike,
        *,
        accept: Callable[[Answer], bool] | None = None,
        min_conf: float | None = None,
    ) -> None:
        self.question = coerce_watch(question)
        self.accept = accept or _default_accept
        self.min_conf = min_conf

    async def __call__(self, event: SignalEvent, context: VerifierContext) -> Verification:
        result = await context.ask(self.question)
        answer = result.answer
        passed = self.accept(answer)
        if self.min_conf is not None and answer.conf < self.min_conf:
            passed = False
        return Verification(
            passed=passed,
            source=f"{context.model or 'span-03'} ask",
            answer=answer.value,
            conf=answer.conf,
            detail=self.question.text,
        )

    def __repr__(self) -> str:
        return f"AskVerifier({self.question.text!r})"
