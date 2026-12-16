"""Response models for the Span-03 API.

Models accept unknown fields and treat ``null`` as empty for list and dict
fields, because the preview API adds fields often and some weights report
``null`` where others report ``[]``.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

__all__ = [
    "GENERATION",
    "Answer",
    "AskResult",
    "CloseResult",
    "FrameResult",
    "Health",
    "Instance",
    "ModelInfo",
    "ModelList",
    "StreamInfo",
    "StreamToken",
    "VideoAnalysis",
    "VideoStreamDone",
    "VideoStreamHeader",
    "Where",
    "qualify_model",
    "same_weight",
    "strip_generation",
]

GENERATION = "span-03"


class _Model(BaseModel):
    model_config = ConfigDict(extra="allow", protected_namespaces=(), frozen=False)

    @model_validator(mode="before")
    @classmethod
    def _null_means_empty(cls, data: Any) -> Any:
        if isinstance(data, dict):
            empty = {n for n, f in cls.model_fields.items() if f.default_factory is not None}
            items: dict[str, Any] = dict(data)  # pyright: ignore[reportUnknownArgumentType]
            return {k: v for k, v in items.items() if not (k in empty and v is None)}
        return data


class Where(_Model):
    """A location as fractions of the frame: x grows right, y grows down, both in [0, 1]."""

    point: tuple[float, float] | None = None
    box: tuple[float, float, float, float] | None = None

    def box_pixels(self, width: int, height: int) -> tuple[int, int, int, int] | None:
        """The box in pixels of a ``width`` x ``height`` image."""
        if self.box is None:
            return None
        x0, y0, x1, y1 = self.box
        return round(x0 * width), round(y0 * height), round(x1 * width), round(y1 * height)

    def point_pixels(self, width: int, height: int) -> tuple[int, int] | None:
        """The point in pixels of a ``width`` x ``height`` image."""
        if self.point is None:
            return None
        return round(self.point[0] * width), round(self.point[1] * height)


class Instance(_Model):
    """One occurrence on a frame (up to 8). Moments carry ``t``; point/box instances may not."""

    t: float | None = None
    conf: float = 0.0
    where: Where | None = None


class Answer(_Model):
    """One watch's answer on one frame, or the answer to an ``ask``.

    ``value`` depends on ``type``: ``bool`` for ``yes_no`` and ``moment``, one of
    the options for ``choice``, a raw ``float`` for ``number``, ``[x, y]`` for
    ``point`` and ``[x0, y0, x1, y1]`` for ``box``. ``conf`` is uncalibrated:
    use it to rank, and compare it only within one weight.
    """

    type: str
    name: str | None = None
    t: float | None = None
    value: Any = None
    conf: float = 0.0
    p_yes: float | None = None
    where: Where | None = None
    probs: dict[str, float] = Field(default_factory=dict)
    fired: bool | None = None
    instances: list[Instance] = Field(default_factory=list[Instance])

    @property
    def point(self) -> tuple[float, float] | None:
        return self.where.point if self.where else None

    @property
    def box(self) -> tuple[float, float, float, float] | None:
        return self.where.box if self.where else None


class FrameResult(_Model):
    """Answers for one frame, one per watch, in declaration order."""

    frame: int
    t: float
    answers: list[Answer] = Field(default_factory=list[Answer])
    client_seq: int | None = None
    latency_ms: float | None = None
    usage: dict[str, Any] = Field(default_factory=dict)
    timing: dict[str, Any] = Field(default_factory=dict)

    def __getitem__(self, name: str) -> Answer:
        for answer in self.answers:
            if answer.name == name:
                return answer
        raise KeyError(name)

    def __contains__(self, name: object) -> bool:
        return any(answer.name == name for answer in self.answers)

    def iter_answers(self) -> Iterator[Answer]:
        return iter(self.answers)

    def get(self, name: str) -> Answer | None:
        return next((a for a in self.answers if a.name == name), None)

    def values(self) -> dict[str, Any]:
        """``{watch name: value}``."""
        return {a.name: a.value for a in self.answers if a.name is not None}

    @property
    def server_ms(self) -> float | None:
        value = self.timing.get("server_ms")
        return float(value) if isinstance(value, int | float) else None


class AskResult(_Model):
    frame: int
    t: float
    answer: Answer
    usage: dict[str, Any] = Field(default_factory=dict)
    timing: dict[str, Any] = Field(default_factory=dict)


class StreamInfo(_Model):
    stream_id: str
    source: str | None = None
    status: str | None = None
    model: str | None = None
    width: int | None = None
    height: int | None = None
    fps: float | None = None
    model_width: int | None = None
    model_height: int | None = None
    memory_window_secs: float | None = None
    idle_timeout_secs: float | None = None
    max_duration_secs: float | None = None
    watches: list[dict[str, Any]] = Field(default_factory=list[dict[str, Any]])
    frames: list[dict[str, Any]] | int | None = None
    next_frames_cursor: int | None = None
    last_t: float | None = None
    last_active_at: str | None = None
    size_bytes: int | None = None
    close_reason: str | None = None
    error: dict[str, Any] | None = None
    progress: dict[str, Any] | None = None
    probe: dict[str, Any] | None = None
    opened_at: float | None = None
    idle_close_s: float | None = None
    ws_url: str | None = None
    ws_token: str | None = None
    ws_token_expires_at: str | float | None = None


class CloseResult(_Model):
    stream_id: str
    frames: int = 0
    usage: dict[str, Any] = Field(default_factory=dict)
    closed: bool = True


class StreamToken(_Model):
    """Single-use WebSocket token from ``POST /v1/streams`` or ``/v1/streams/{id}/ws-token``."""

    token: str
    ws_url: str | None = None
    ws_token_expires_at: str | float | None = None
    expires_at: float | None = None

    @model_validator(mode="before")
    @classmethod
    def _normalize_ws_token(cls, data: Any) -> Any:
        if isinstance(data, dict):
            items: dict[str, Any] = dict(data)  # pyright: ignore[reportUnknownArgumentType]
            if "token" not in items and "ws_token" in items:
                items["token"] = items["ws_token"]
            return items
        return data

    @property
    def ws_token(self) -> str:
        return self.token


class VideoStreamHeader(_Model):
    """Metadata header for an HTTP existing-video analysis stream."""

    video_id: str
    model: str | None = None
    fps: float | None = None
    width: int | None = None
    height: int | None = None
    duration: float | None = None


class VideoStreamDone(_Model):
    """Terminal summary for an HTTP existing-video analysis stream."""

    video_id: str
    frames: int = 0
    usage: dict[str, Any] = Field(default_factory=dict)


class VideoAnalysis(_Model):
    """Complete result of analysing an existing video over HTTP."""

    video_id: str
    model: str | None = None
    fps: float | None = None
    width: int | None = None
    height: int | None = None
    duration: float | None = None
    frames: list[FrameResult] = Field(default_factory=list[FrameResult])
    usage: dict[str, Any] = Field(default_factory=dict)


class Health(_Model):
    ok: bool = False
    state: str = "unknown"
    model: str | None = None
    streams: int | None = None
    slots_used: int | None = None
    slots: int | None = None
    pointer_date: str | None = None

    @property
    def ready(self) -> bool:
        return self.ok and self.state == "ready"


class ModelInfo(_Model):
    name: str
    weight: str | None = None
    trained: str | None = None
    notes: str | None = None
    max_fps: float | None = None
    fps_allowed: list[float] = Field(default_factory=list[float])
    backend: str | None = None
    slot_cost: int | None = None
    limits: list[str] = Field(default_factory=list[str])


class ModelList(_Model):
    latest: str | None = None
    generation: str = GENERATION
    models: list[ModelInfo] = Field(default_factory=list[ModelInfo])

    def get(self, name: str) -> ModelInfo | None:
        """Entry for a served name: ``span-03``, ``span-03-v14``, ``v14``, ``span-03-v12``, ..."""
        exact = next((m for m in self.models if m.name == name), None)
        if exact is not None:
            return exact
        wanted = qualify_model(name, self.generation)
        return next(
            (m for m in self.models if qualify_model(m.name, self.generation) == wanted), None
        )

    def weight_of(self, name: str) -> str:
        """Weight id behind a name: ``span-03`` -> ``v14``, ``span-03-v12`` -> ``v12-6000``."""
        info = self.get(name)
        if info is not None and info.weight:
            return info.weight
        if name == self.generation and self.latest:
            return self.latest
        return strip_generation(name, self.generation)

    def resolve(self, name: str = GENERATION) -> str:
        """Pinnable name a name points at: ``span-03`` -> ``span-03-v14``."""
        weight = self.weight_of(name)
        names = [
            m.name
            for m in self.models
            if m.name != self.generation and weight in (m.weight, m.name)
        ]
        prefixed = [n for n in names if n.startswith(self.generation)]
        return (prefixed or names or [qualify_model(weight, self.generation)])[0]


def qualify_model(name: str, generation: str = GENERATION) -> str:
    """``v14`` -> ``span-03-v14``. Full names are returned unchanged."""
    if not name or name.startswith(generation):
        return name
    return f"{generation}-{name}"


def strip_generation(name: str, generation: str = GENERATION) -> str:
    """``span-03-v14`` -> ``v14``, the form ``/health`` reports."""
    prefix = f"{generation}-"
    return name.removeprefix(prefix)


def same_weight(a: str | None, b: str | None, generation: str = GENERATION) -> bool:
    if a is None or b is None:
        return False
    return strip_generation(a, generation) == strip_generation(b, generation)
