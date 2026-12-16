"""Watches: plain-English questions with an answer type.

A watch is what Span-03 is asked to track on every frame. Any sentence works;
there is no fixed label set. Watch text may contain ``{placeholders}``::

    Condition("is the gripper holding {thing}").format(thing="the red cup")
"""

from __future__ import annotations

import re
import string
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, ClassVar, Literal, TypeAlias, cast, get_args

__all__ = [
    "Category",
    "Condition",
    "Count",
    "Event",
    "Location",
    "Watch",
    "WatchLike",
    "WatchType",
    "WatchesInput",
    "coerce_watch",
    "coerce_watches",
    "parse_watch",
]

WatchType: TypeAlias = Literal["moment", "yes_no", "choice", "number", "point", "box"]
WATCH_TYPES: tuple[WatchType, ...] = get_args(WatchType)
MIN_OPTIONS, MAX_OPTIONS = 2, 32

_FORMATTER = string.Formatter()


def _slug(text: str, limit: int = 40) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")
    return slug[:limit].rstrip("_") or "watch"


def _fields(text: str) -> set[str]:
    try:
        return {field for _, field, _, _ in _FORMATTER.parse(text) if field}
    except ValueError:  # unbalanced braces are literal text
        return set()


class Watch:
    """A plain-English watch. Prefer the typed subclasses below."""

    kind: ClassVar[WatchType | None] = None
    __slots__ = ("_auto_name", "name", "options", "text", "threshold", "type")

    def __init__(
        self,
        text: str,
        *,
        type: WatchType | None = None,
        name: str | None = None,
        options: Sequence[str] | None = None,
        threshold: float | None = None,
    ) -> None:
        watch_type = self.kind or type
        if watch_type not in WATCH_TYPES:
            raise ValueError(f"watch type must be one of {', '.join(WATCH_TYPES)}; got {type!r}")
        if self.kind is not None and type is not None and type != self.kind:
            raise ValueError(f"{self.__class__.__name__} watches are always {self.kind!r}")
        text = text.strip()
        if not text:
            raise ValueError("watch text must not be empty")
        opts = tuple(o.strip() for o in options) if options is not None else None
        if watch_type == "choice":
            if opts is None or not (MIN_OPTIONS <= len(opts) <= MAX_OPTIONS) or not all(opts):
                raise ValueError(f"choice watches need {MIN_OPTIONS} to {MAX_OPTIONS} options")
        elif opts is not None:
            raise ValueError(f"only choice watches take options, not {watch_type!r}")
        if threshold is not None and not (0.0 <= float(threshold) <= 1.0):
            raise ValueError(f"watch threshold must be between 0 and 1, got {threshold!r}")

        self.type: WatchType = watch_type
        self.text: str = text
        self.options: tuple[str, ...] | None = opts
        self.threshold: float | None = float(threshold) if threshold is not None else None
        self._auto_name = not name
        self.name: str = name or _slug(text)

    # Templates ------------------------------------------------------------

    @property
    def variables(self) -> frozenset[str]:
        """Placeholders still to fill."""
        return frozenset(_fields(self.text) | _fields(self.name))

    def format(self, **values: Any) -> Watch:
        """Fill every placeholder and return a new watch."""
        missing = self.variables - values.keys()
        if missing:
            raise KeyError(f"missing template values: {', '.join(sorted(missing))}")
        text = self.text.format(**values) if _fields(self.text) else self.text
        if self._auto_name:
            name = None
        elif _fields(self.name):
            name = self.name.format(**values)
        else:
            name = self.name
        return self._replace(text=text, name=name)

    def partial(self, **values: Any) -> Watch:
        """Fill some placeholders and keep the rest."""
        keep = {v: "{" + v + "}" for v in self.variables if v not in values}
        return self.format(**values, **keep)

    def renamed(self, name: str) -> Watch:
        return self._replace(name=name)

    def bind_name(self, name: str) -> Watch:
        """Bind a map key ``name``, failing if an explicit different name was already set."""
        clean = name.strip()
        if not clean:
            raise ValueError("watch name must not be empty")
        if not self._auto_name and self.name != clean:
            raise ValueError(f"watch map key {clean!r} conflicts with watch name {self.name!r}")
        return self.renamed(clean)

    def _replace(self, *, text: str | None = None, name: str | None = None) -> Watch:
        return _retype(
            Watch(
                text if text is not None else self.text,
                type=self.type,
                name=name,
                options=self.options,
                threshold=self.threshold,
            ),
            type(self),
        )

    # Wire format ------------------------------------------------------------

    def to_api(self) -> dict[str, Any]:
        """Body of one entry in ``watches`` when opening a stream."""
        if self.variables:
            raise ValueError(
                f"watch {self.name!r} has unfilled placeholders: {sorted(self.variables)}"
            )
        body: dict[str, Any] = {"name": self.name, "type": self.type, "text": self.text}
        if self.options is not None:
            body["options"] = list(self.options)
        if self.threshold is not None:
            body["threshold"] = self.threshold
        return body

    def as_question(self) -> dict[str, Any]:
        """Body of ``POST /ask`` (no name)."""
        body = self.to_api()
        del body["name"]
        return body

    # Dunder ---------------------------------------------------------------

    def _key(self) -> tuple[str, str, str, tuple[str, ...] | None, float | None]:
        return (self.type, self.text, self.name, self.options, self.threshold)

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Watch) and self._key() == other._key()

    def __hash__(self) -> int:
        return hash(self._key())

    def __repr__(self) -> str:
        options = f", options={list(self.options)!r}" if self.options else ""
        cls = self.__class__.__name__
        type_arg = f", type={self.type!r}" if self.kind is None else ""
        return f"{cls}({self.text!r}{type_arg}{options}, name={self.name!r})"


def _retype(watch: Watch, cls: type[Watch]) -> Watch:
    """Return ``watch`` as an instance of the typed subclass ``cls`` (same fields)."""
    if cls is Watch or cls is type(watch):
        return watch
    clone = object.__new__(cls)
    for slot in Watch.__slots__:
        object.__setattr__(clone, slot, getattr(watch, slot))
    return clone


class Event(Watch):
    """Something that happens at a moment: ``Event("a person enters the room")``."""

    kind = "moment"
    __slots__ = ()

    def __init__(
        self, text: str, *, name: str | None = None, threshold: float | None = None
    ) -> None:
        super().__init__(text, name=name, threshold=threshold)


class Condition(Watch):
    """Something that is true or false over time: ``Condition("the door is open")``."""

    kind = "yes_no"
    __slots__ = ()

    def __init__(
        self, text: str, *, name: str | None = None, threshold: float | None = None
    ) -> None:
        super().__init__(text, name=name, threshold=threshold)


class Category(Watch):
    """Which of 2 to 32 options: ``Category("traffic light", ["red", "yellow", "green"])``."""

    kind = "choice"
    __slots__ = ()

    def __init__(
        self,
        text: str,
        options: Sequence[str],
        *,
        name: str | None = None,
        threshold: float | None = None,
    ) -> None:
        super().__init__(text, name=name, options=options, threshold=threshold)


class Count(Watch):
    """How many: ``Count("people in line")``. Values are raw floats."""

    kind = "number"
    __slots__ = ()

    def __init__(
        self, text: str, *, name: str | None = None, threshold: float | None = None
    ) -> None:
        super().__init__(text, name=name, threshold=threshold)


class Location(Watch):
    """Where something is: ``Location("the yellow cup")`` (a box) or ``shape="point"``."""

    __slots__ = ()

    def __init__(
        self,
        text: str,
        *,
        shape: Literal["box", "point"] = "box",
        name: str | None = None,
        threshold: float | None = None,
    ) -> None:
        if shape not in ("box", "point"):
            raise ValueError(f"shape must be 'box' or 'point', got {shape!r}")
        super().__init__(text, type=shape, name=name, threshold=threshold)

    @property
    def shape(self) -> str:
        return self.type

    def __repr__(self) -> str:
        shape = ", shape='point'" if self.type == "point" else ""
        return f"Location({self.text!r}{shape}, name={self.name!r})"


_TYPED: dict[str, type[Watch]] = {
    "moment": Event,
    "yes_no": Condition,
    "choice": Category,
    "number": Count,
    "point": Location,
    "box": Location,
}


def _spec_type(name: str) -> WatchType | None:
    return name if name in WATCH_TYPES else None  # pyright: ignore[reportReturnType]


WatchLike: TypeAlias = Watch | Mapping[str, Any] | str
WatchesInput: TypeAlias = "Iterable[WatchLike] | Mapping[str, WatchLike]"


def parse_watch(spec: str) -> Watch:
    """Parse ``[name=]type:text[|option|option...]``, e.g. ``light=choice:light|red|green``.

    ``type`` must be one of the 6 Span-03 API watch types:
    ``moment``, ``yes_no``, ``choice``, ``number``, ``point``, or ``box``.
    """
    head, sep, rest = spec.partition(":")
    if not sep:
        raise ValueError(f"watch spec must look like 'type:text', got {spec!r}")
    name, _, raw_type = head.rpartition("=")
    watch_type = _spec_type(raw_type.strip())
    if watch_type is None:
        known = ", ".join(WATCH_TYPES)
        raise ValueError(f"unknown watch type {raw_type.strip()!r}; use one of {known}")
    text, *options = rest.split("|")
    watch = Watch(
        text,
        type=watch_type,
        name=name.strip() or None,
        options=[o.strip() for o in options] or None,
    )
    return _retype(watch, _TYPED[watch_type])


def coerce_watch(value: WatchLike, *, default_type: WatchType = "yes_no") -> Watch:
    """Accept a :class:`Watch`, an API-shaped mapping, a spec string or a plain question."""
    if isinstance(value, Watch):
        return value
    if isinstance(value, str):
        head = value.split(":", 1)[0].rpartition("=")[2].strip()
        if ":" in value and _spec_type(head) is not None:
            return parse_watch(value)
        return _retype(Watch(value, type=default_type), _TYPED[default_type])
    data = dict(value)
    watch_type = _spec_type(str(data.pop("type", default_type)))
    if watch_type is None:
        raise ValueError(f"unknown watch type {value.get('type')!r}")
    raw_text = data.pop("text", None)
    if not isinstance(raw_text, str) or not raw_text.strip():
        raise ValueError("watch must include non-empty 'text'")
    watch = Watch(
        raw_text,
        type=watch_type,
        name=data.pop("name", None),
        options=data.pop("options", None),
        threshold=data.pop("threshold", None),
    )
    if data:
        raise ValueError(f"unknown watch fields: {sorted(data)}")
    return _retype(watch, _TYPED[watch_type])


def _coerce_named_watch(name: str, value: WatchLike) -> Watch:
    """Coerce one entry of a name-keyed watch map, binding ``name``."""
    clean_name = name.strip()
    if not clean_name:
        raise ValueError("watch name must not be empty")
    if isinstance(value, Watch):
        return value.bind_name(clean_name)
    if isinstance(value, str):
        return coerce_watch(value).bind_name(clean_name)
    data: dict[str, Any] = dict(value)
    explicit = data.get("name")
    if explicit is not None and str(explicit).strip() != clean_name:
        raise ValueError(f"watch map key {clean_name!r} conflicts with watch name {explicit!r}")
    data["name"] = clean_name
    return coerce_watch(data)


def coerce_watches(values: WatchesInput, *, allow_empty: bool = False) -> list[Watch]:
    """Coerce a list or name-keyed mapping of watches and verify unique names."""
    if isinstance(values, Mapping):
        mapping = cast("Mapping[str, WatchLike]", values)
        watches = [_coerce_named_watch(str(name), raw) for name, raw in mapping.items()]
    else:
        watches = [coerce_watch(v) for v in values]
    if not watches and not allow_empty:
        raise ValueError("at least one watch is required")
    seen: set[str] = set()
    for watch in watches:
        if watch.name in seen:
            raise ValueError(f"watch names must be unique; {watch.name!r} is repeated")
        seen.add(watch.name)
    return watches
