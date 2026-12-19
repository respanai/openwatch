"""Question validation shared by the v2 client, signals and verifiers."""

from collections.abc import Mapping, Sequence
from typing import Any, cast


def question_kind(question: Mapping[str, Any]) -> str:
    qid = question.get("id")
    text = question.get("text")
    if not isinstance(qid, str) or not qid.strip():
        raise ValueError("question id must not be empty")
    if not isinstance(text, str) or not text.strip():
        raise ValueError(f"question {qid!r} text must not be empty")
    raw = question.get("type")
    if isinstance(raw, str) and raw in ("yes_no", "moment", "count"):
        return raw
    if not isinstance(raw, Mapping):
        raise ValueError(f"unsupported question type {raw!r} for question {qid!r}")
    spec = cast(Mapping[str, Any], raw)
    if len(spec) != 1:
        raise ValueError(f"question {qid!r} needs exactly one type")
    kind, options = next(iter(spec.items()))
    if kind in ("points", "boxes"):
        if not isinstance(options, Mapping) or not isinstance(
            cast(Mapping[str, Any], options).get("heatmap"), bool
        ):
            raise ValueError(f"{kind} question {qid!r} requires a boolean heatmap flag")
        return kind
    if kind == "choice":
        if not isinstance(options, Sequence) or isinstance(options, str | bytes):
            raise ValueError(f"choice question {qid!r} requires a list of options")
        choices = cast(Sequence[Any], options)
        if (
            not 2 <= len(choices) <= 32
            or not all(isinstance(o, str) and o.strip() for o in choices)
            or len(set(choices)) != len(choices)
        ):
            raise ValueError(f"choice question {qid!r} requires 2..=32 unique non-empty options")
        return kind
    raise ValueError(f"unsupported question type {raw!r} for question {qid!r}")


def snapshot_question(question: Mapping[str, Any]) -> tuple[str, dict[str, Any]]:
    """Detach validated options from the caller's mutable question."""
    owned = dict(question)
    kind = question_kind(owned)
    owned["id"] = owned["id"].strip()
    owned["text"] = owned["text"].strip()
    if kind == "choice":
        owned["type"] = {kind: list(owned["type"][kind])}
    elif kind in ("points", "boxes"):
        owned["type"] = {kind: dict(owned["type"][kind])}
    return kind, owned
