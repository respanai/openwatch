"""Translate raw or wrapped v2 answers into signal observations for live and offline use."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

from .client import Where
from .observations import Observation
from .protocol import is_finite_number


def observation_from_answer(
    t: float, qid: str, kind: str, answer: Mapping[str, Any]
) -> Observation | None:
    raw_conf = answer.get("confidence")
    if raw_conf is None:
        conf: float | None = None
    elif is_finite_number(raw_conf):
        conf = float(raw_conf)
    else:
        return None

    source = str(answer.get("source") or "span-03")
    raw_probs = answer.get("probs")
    probs: dict[str, float] = (
        {str(k): float(v) for k, v in cast("Mapping[Any, Any]", raw_probs).items()}
        if isinstance(raw_probs, Mapping)
        else {}
    )
    raw_onset = answer.get("onset")
    meta: dict[str, Any] = {"onset": float(raw_onset)} if raw_onset is not None else {}
    raw_where = answer.get("where")
    explicit_where: Where | None = (
        Where.model_validate(raw_where) if isinstance(raw_where, Mapping) else None
    )

    value: Any = answer.get("value")
    if isinstance(value, Mapping):
        wrapped = cast("Mapping[str, Any]", value)
        if kind not in wrapped:
            return None
        value = wrapped[kind]
    if kind in ("yes_no", "choice"):
        expected = bool if kind == "yes_no" else str
        if value is not None and not isinstance(value, expected):
            return None
        return Observation(
            t=t, name=qid, kind=kind, value=value, source=source, conf=conf, probs=probs
        )
    if kind == "moment":
        if not isinstance(value, bool):
            return None
        return Observation(
            t=t,
            name=qid,
            kind=kind,
            value=value,
            source=source,
            conf=conf,
            where=explicit_where,
            fired=value,
            meta=meta,
        )
    if kind == "count":
        return Observation(t=t, name=qid, kind=kind, value=value, source=source, conf=conf)
    if kind not in ("points", "boxes") or (value is not None and not isinstance(value, list)):
        return None
    items = [
        dict(cast("Mapping[str, Any]", item))
        for item in cast("list[Any]", value or [])
        if isinstance(item, Mapping)
    ]
    where = explicit_where
    if where is None and items:
        first = items[0]
        if kind == "points":
            where = Where(point=(float(first["x"]), float(first["y"])))
        else:
            x0, y0, x1, y1 = (float(first[key]) for key in ("x0", "y0", "x1", "y1"))
            where = Where(box=(x0, y0, x1, y1), point=((x0 + x1) / 2, (y0 + y1) / 2))
    return Observation(t=t, name=qid, kind=kind, value=items, source=source, conf=conf, where=where)
