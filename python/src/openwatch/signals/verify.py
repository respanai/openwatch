"""Verifiers: second opinions on signal events.

A signal proposes an event and a verifier confirms it before
handlers see it. :class:`AskVerifier` calls the application-provided context.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any, Protocol

from ..events import SignalEvent, Verification
from ..questions import question_kind

__all__ = ["AskVerifier", "Verifier", "VerifierContext"]


class VerifierContext(Protocol):
    """Minimal surface required by a verifier."""

    @property
    def model(self) -> str: ...

    async def ask(self, question: Mapping[str, Any]) -> Mapping[str, Any]: ...


class Verifier(Protocol):
    """Decides whether a signal event is real."""

    async def __call__(self, event: SignalEvent, context: VerifierContext) -> Verification: ...


def _default_accept(answer: Mapping[str, Any]) -> bool:
    value = answer["value"]
    if "yes_no" in value or "moment" in value:
        return value.get("yes_no", value.get("moment")) is True
    return bool(next(iter(value.values()), None))


class AskVerifier:
    """Verify using the application's follow-up question provider.

    By default a yes/no question passes on "yes". Pass ``accept`` for other
    answer types, e.g. ``accept=lambda a: a["value"]["choice"] == "visitor"``.
    """

    def __init__(
        self,
        question: Mapping[str, Any],
        *,
        accept: Callable[[Mapping[str, Any]], bool] | None = None,
        min_conf: float | None = None,
    ) -> None:
        self.kind = question_kind(question)
        self.question = dict(question)
        self.accept = accept or _default_accept
        self.min_conf = min_conf

    async def __call__(self, event: SignalEvent, context: VerifierContext) -> Verification:
        answer = await context.ask(self.question)
        if answer["question"] != self.question["id"] or self.kind not in answer["value"]:
            raise ValueError("verifier answer does not match the question")
        confidence = float(answer["confidence"])
        passed = self.accept(answer)
        if self.min_conf is not None and confidence < self.min_conf:
            passed = False
        return Verification(
            passed=passed,
            source=f"{context.model or 'span-03'} ask",
            answer=answer["value"][self.kind],
            conf=confidence,
            detail=self.question["text"],
        )

    def __repr__(self) -> str:
        return f"AskVerifier({self.question['text']!r})"
