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

__all__ = ["Observation"]


@dataclass(frozen=True, slots=True, kw_only=True)
class Observation:
    """One model output about one moment.

    ``name`` is the question ID it answers, ``kind`` its answer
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
