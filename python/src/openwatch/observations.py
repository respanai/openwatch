"""Observations: model outputs on a shared timeline.

Every model's output becomes an :class:`Observation`: Span-03's per-frame
answers now, and on-demand perceivers (vision LLMs, SAM) later. Signals and the
timeline work on observations, so they do not care which model produced them.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .client import Where
from .events import FrameAnswered

__all__ = ["Observation", "observations_from"]


@dataclass(frozen=True, slots=True, kw_only=True)
class Observation:
    """One model output about one moment.

    ``name`` is the watch (or perceiver prompt) it answers, ``kind`` its answer
    type, ``source`` the model that produced it (``span-03-v14``, ``sam3``, ...).
    ``where`` is in frame fractions. ``conf`` is model-specific and uncalibrated.
    """

    t: float
    name: str
    kind: str
    value: Any
    source: str
    conf: float | None = None
    where: Where | None = None
    probs: Mapping[str, float] = field(default_factory=lambda: dict[str, float]())
    fired: bool | None = None
    meta: Mapping[str, Any] = field(default_factory=lambda: dict[str, Any]())


def observations_from(event: FrameAnswered) -> list[Observation]:
    """Split a frame's answers into one observation per watch."""
    out: list[Observation] = []
    for answer in event.result.answers:
        if answer.name is None:
            continue
        meta: dict[str, Any] = {"stream_id": event.stream_id}
        if answer.type == "moment" and answer.t is not None:
            meta["onset"] = answer.t  # moments report when the event began
        probs = dict(answer.probs)
        if answer.p_yes is not None and "yes" not in probs:
            probs["yes"] = answer.p_yes
        out.append(
            Observation(
                t=event.result.t,
                name=answer.name,
                kind=answer.type,
                value=answer.value,
                source=event.model,
                conf=answer.conf,
                where=answer.where,
                probs=probs,
                fired=answer.fired,
                meta=meta,
            )
        )
    return out
