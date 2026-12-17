"""Pure Python Span-03 protocol v2 VP9 streaming client, protocol primitives, and 8-filter engine.

Implements the full Span-03 protocol v2 in pure Python (``asyncio`` + ``httpx`` +
``websockets``/``aiohttp``) with zero native/FFI dependencies:

* VP9 uncompressed header inspection and ``seq:u64 | t_ms:u64 | vp9`` binary framing
* Keyframe-aligned :class:`ReplayBuffer` with GOP-preserving trim and eviction
* Canonical WebSocket close-code classification (:func:`classify_close_code`)
* Client-side 8-filter :class:`FilterEngine` backed by :mod:`openwatch.signals`
  (:class:`StateSignal`, :class:`EventSignal`, :class:`CountSignal`, :class:`LocationSignal`)
  and :class:`~openwatch.timeline.Timeline`
* Async :class:`OpenWatch` and :class:`Stream` with bidirectional acks, keyframe-aligned
  reconnect replay without duplicates, fail-fast on non-retryable close codes, persistent
  ``hold_seconds`` reconnect deadlines, and raw image forwarding via ``send_image()``
* Local VP9 capture helpers (GStreamer primary, FFmpeg fallback)
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import os
import struct
import subprocess
import time
import uuid
from collections import deque
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, replace
from importlib.util import find_spec
from pathlib import Path
from typing import Any, Literal, cast
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

from .client import DEFAULT_BASE_URL, resolve_base_url
from .client.types import Where
from .client.ws import (
    WebSocketClosed,
    WebSocketConnection,
    WebSocketConnector,
    default_ws_connect,
)
from .events import EventFired, SignalEvent, StateEnded, StateStarted, Verification
from .observations import Observation
from .signals import CountSignal, EventSignal, LocationSignal, Signal, StateSignal
from .signals.verify import VerifierContext
from .timeline import Timeline
from .watches import Category, Condition, Count, Event, Location

DEFAULT_GATEWAY_URL = DEFAULT_BASE_URL
DEFAULT_MODEL = "span-03"
FRAME_HEADER_BYTES = 16
MAX_VP9_FRAME_BYTES = 1024 * 1024
DEFAULT_MAX_BUFFER_BYTES = 40 * 1024 * 1024
DEFAULT_MAX_BUFFER_FRAMES = 3_600

# Canonical timeouts and limits per spec/protocol/state_machine.json
HTTP_REQUEST_TIMEOUT_S = 30.0
WS_CONNECT_TIMEOUT_S = 15.0
END_DRAIN_TIMEOUT_S = 5.0
ACK_INTERVAL_S = 1.0
DEFAULT_HOLD_SECONDS = 60.0

MAX_RESULT_QUEUE = 1024
MAX_EVENT_QUEUE = 1024
MAX_OUTBOUND_QUEUE = 1024
EVENT_QUEUE_CAPACITY = MAX_EVENT_QUEUE

HTTP_RETRY_STATUSES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
POST_CREATE_RETRY_STATUSES: frozenset[int] = frozenset({429, 503})

MIN_CHOICE_OPTIONS = 2
MAX_CHOICE_OPTIONS = 32
GDP_HEADER_BYTES = 62
GDP_PAYLOAD_BUFFER = 1
EncoderBackend = Literal["auto", "gstreamer", "ffmpeg"]
StreamState = Literal["connecting", "open", "reconnecting", "closing", "closed", "failed"]
CloseAction = Literal[
    "clean_end",
    "reconnect",
    "fatal_auth",
    "fatal_not_found",
    "fatal_conflict",
    "fatal_protocol",
    "fatal_credits",
    "fatal_error",
]


class OpenWatchError(Exception):
    """Error raised by the Span-03 protocol v2 client, VP9 parser, or media pipeline."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "error",
        status: int | None = None,
        retryable: bool = False,
        error_type: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status = status
        self.retryable = retryable
        self.error_type = error_type or code
        self.retry_after = retry_after


# ---------------------------------------------------------------------------
# VP9 uncompressed header parser & v2 binary framing
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Vp9FrameInfo:
    """Parsed metadata from a raw VP9 frame's uncompressed header."""

    profile: int
    is_keyframe: bool
    show_frame: bool
    width: int | None = None
    height: int | None = None


class _BitReader:
    """MSB-first bit reader over a raw byte buffer."""

    __slots__ = ("_bit_pos", "_data")

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._bit_pos = 0

    def read_bits(self, count: int) -> int | None:
        if count == 0:
            return 0
        if self._bit_pos + count > len(self._data) * 8:
            return None
        out = 0
        for _ in range(count):
            byte = self._data[self._bit_pos >> 3]
            shift = 7 - (self._bit_pos & 7)
            out = (out << 1) | ((byte >> shift) & 1)
            self._bit_pos += 1
        return out

    def read_bit(self) -> int | None:
        return self.read_bits(1)


def parse_vp9_header(data: bytes) -> Vp9FrameInfo:
    """Parse a raw VP9 frame's uncompressed header (VP9 Bitstream Specification).

    Validates ``frame_marker == 2``, valid profile (including profile 3's reserved zero bit),
    and for keyframes the mandatory 3-byte sync code ``0x49 0x83 0x42``.
    """
    if not data:
        raise OpenWatchError("empty VP9 frame", code="invalid_vp9")
    if len(data) > MAX_VP9_FRAME_BYTES:
        raise OpenWatchError(
            f"VP9 frame exceeds {MAX_VP9_FRAME_BYTES} bytes (got {len(data)})",
            code="invalid_vp9",
        )

    r = _BitReader(data)
    frame_marker = r.read_bits(2)
    if frame_marker is None:
        raise OpenWatchError("truncated frame_marker", code="invalid_vp9")
    if frame_marker != 2:
        raise OpenWatchError(
            f"invalid VP9 frame_marker {frame_marker} (expected 2)", code="invalid_vp9"
        )

    profile_low = r.read_bit()
    profile_high = r.read_bit()
    if profile_low is None or profile_high is None:
        raise OpenWatchError("truncated profile", code="invalid_vp9")
    profile = (profile_high << 1) | profile_low

    if profile == 3:
        reserved = r.read_bit()
        if reserved is None:
            raise OpenWatchError("truncated profile reserved bit", code="invalid_vp9")
        if reserved != 0:
            raise OpenWatchError("invalid VP9 profile 3 reserved bit", code="invalid_vp9")

    show_existing_frame = r.read_bit()
    if show_existing_frame is None:
        raise OpenWatchError("truncated show_existing_frame", code="invalid_vp9")
    if show_existing_frame == 1:
        return Vp9FrameInfo(
            profile=profile,
            is_keyframe=False,
            show_frame=True,
            width=None,
            height=None,
        )

    frame_type = r.read_bit()
    show_frame_bit = r.read_bit()
    error_resilient = r.read_bit()
    if frame_type is None or show_frame_bit is None or error_resilient is None:
        raise OpenWatchError("truncated VP9 frame header", code="invalid_vp9")

    is_keyframe = frame_type == 0
    show_frame = show_frame_bit == 1
    if not is_keyframe:
        return Vp9FrameInfo(
            profile=profile,
            is_keyframe=False,
            show_frame=show_frame,
            width=None,
            height=None,
        )

    sync0 = r.read_bits(8)
    sync1 = r.read_bits(8)
    sync2 = r.read_bits(8)
    if sync0 is None or sync1 is None or sync2 is None:
        raise OpenWatchError("truncated keyframe sync code", code="invalid_vp9")
    if (sync0, sync1, sync2) != (0x49, 0x83, 0x42):
        raise OpenWatchError(
            f"invalid VP9 keyframe sync code: 0x{sync0:02x} 0x{sync1:02x} 0x{sync2:02x}",
            code="invalid_vp9",
        )

    # Color config (VP9 spec section 6.2.2) before frame_size().
    if profile >= 2 and r.read_bit() is None:
        raise OpenWatchError("truncated bit_depth", code="invalid_vp9")
    color_space = r.read_bits(3)
    if color_space is None:
        raise OpenWatchError("truncated color_space", code="invalid_vp9")
    if color_space != 7:
        if r.read_bit() is None:  # color_range
            raise OpenWatchError("truncated color_range", code="invalid_vp9")
        if profile in (1, 3) and (
            r.read_bit() is None or r.read_bit() is None or r.read_bit() is None
        ):
            raise OpenWatchError("truncated subsampling", code="invalid_vp9")
    elif profile in (1, 3) and r.read_bit() is None:  # reserved_zero
        raise OpenWatchError("truncated color_config reserved bit", code="invalid_vp9")

    raw_w = r.read_bits(16)
    raw_h = r.read_bits(16)
    if raw_w is None or raw_h is None:
        raise OpenWatchError("truncated keyframe dimensions", code="invalid_vp9")
    width = raw_w + 1
    height = raw_h + 1
    return Vp9FrameInfo(
        profile=profile,
        is_keyframe=True,
        show_frame=show_frame,
        width=width,
        height=height,
    )


def is_vp9_keyframe(data: bytes) -> bool:
    """Return ``True`` if ``data`` is a valid VP9 keyframe, ``False`` for a valid non-keyframe."""
    return parse_vp9_header(data).is_keyframe


def encode_frame(seq: int, vp9_bytes: bytes, t_ms: int = 0) -> bytes:
    """Encode a protocol v2 binary frame as ``seq:u64 BE | t_ms:u64 BE | vp9_bytes``."""
    if seq < 0 or seq >= (1 << 64):
        raise OpenWatchError(f"seq must be in 0..2^64-1, got {seq}", code="invalid_config")
    parse_vp9_header(vp9_bytes)
    if type(t_ms) is not int or not 0 <= t_ms < 1 << 64:
        raise OpenWatchError("t_ms must be an unsigned 64-bit integer", code="invalid_config")
    return struct.pack(">QQ", seq, t_ms) + vp9_bytes


def decode_frame(payload: bytes) -> tuple[int, bytes]:
    """Decode a Span-03 protocol v2 binary WebSocket frame into ``(seq, vp9_bytes)``."""
    if len(payload) <= FRAME_HEADER_BYTES:
        raise OpenWatchError(
            f"binary frame too short ({len(payload)} bytes; expected > {FRAME_HEADER_BYTES})",
            code="invalid_vp9",
        )
    seq, _ = struct.unpack(">QQ", payload[:FRAME_HEADER_BYTES])
    vp9 = payload[FRAME_HEADER_BYTES:]
    parse_vp9_header(vp9)
    return int(seq), vp9


def synthetic_vp9_keyframe(width: int, height: int, extra: bytes = b"") -> bytes:
    """Build a minimal valid VP9 profile 0 keyframe with dimensions ``width x height``."""
    w = max(1, min(int(width), 0x10000))
    h = max(1, min(int(height), 0x10000))
    bits: list[int] = []

    def push_bits(val: int, count: int) -> None:
        for i in range(count - 1, -1, -1):
            bits.append((val >> i) & 1)

    push_bits(0b10, 2)  # frame_marker = 2
    push_bits(0, 2)  # profile 0
    push_bits(0, 1)  # show_existing_frame = 0
    push_bits(0, 1)  # frame_type = 0 (keyframe)
    push_bits(1, 1)  # show_frame = 1
    push_bits(0, 1)  # error_resilient = 0
    push_bits(0x49, 8)
    push_bits(0x83, 8)
    push_bits(0x42, 8)
    push_bits(0, 3)  # color_space = 0
    push_bits(0, 1)  # color_range = 0
    push_bits(w - 1, 16)
    push_bits(h - 1, 16)

    out = bytearray()
    for i in range(0, len(bits), 8):
        chunk = bits[i : i + 8]
        b = 0
        for idx, bit in enumerate(chunk):
            b |= bit << (7 - idx)
        out.append(b)
    if extra:
        out.extend(extra)
    return bytes(out)


def synthetic_vp9_delta(extra: bytes = b"") -> bytes:
    """Build a minimal valid VP9 profile 0 inter (delta) frame."""
    return b"\x86\x00\x00" + extra


# ---------------------------------------------------------------------------
# Keyframe-aligned VP9 ReplayBuffer
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class BufferedFrame:
    """One buffered VP9 frame retained for reconnect replay."""

    seq: int
    is_keyframe: bool
    vp9: bytes
    t_ms: int = 0


class ReplayBuffer:
    """Keyframe-aligned VP9 replay buffer for Span-03 protocol v2 reconnect recovery.

    * Enforces that frame 0 (``seq == 0``) is a VP9 keyframe.
    * Retains frames until acknowledged by ``{"type": "ack", "seq"}``, snapping trims back
      to the preceding keyframe when an ack falls mid-GOP.
    * Replays from the keyframe at or before the server's reconnect ack.
    * Tracks monotonic ``client_ack = max(client_ack, result_seq + 1)``.
    * Evicts whole GOPs when ``max_bytes`` or ``max_frames`` is exceeded so the buffer head
      stays decodable.
    """

    def __init__(
        self,
        *,
        max_bytes: int = DEFAULT_MAX_BUFFER_BYTES,
        max_frames: int = DEFAULT_MAX_BUFFER_FRAMES,
    ) -> None:
        self._frames: deque[BufferedFrame] = deque()
        self._total_bytes = 0
        self._max_bytes = max(1, int(max_bytes))
        self._max_frames = max(1, int(max_frames))
        self._next_seq = 0
        self._server_ack = 0
        self._client_ack = 0
        self._awaiting_keyframe = False

    @property
    def next_seq(self) -> int:
        return self._next_seq

    @property
    def server_ack(self) -> int:
        return self._server_ack

    @property
    def client_ack(self) -> int:
        return self._client_ack

    @property
    def total_bytes(self) -> int:
        return self._total_bytes

    @property
    def seqs(self) -> list[int]:
        return [f.seq for f in self._frames]

    def __len__(self) -> int:
        return len(self._frames)

    def push(self, vp9: bytes, t_ms: int = 0) -> int:
        """Validate and buffer one VP9 frame, returning its assigned ``seq``."""
        info = parse_vp9_header(vp9)
        if self._next_seq == 0 and not info.is_keyframe:
            raise OpenWatchError(
                "the first VP9 frame (seq=0) must be a keyframe",
                code="invalid_vp9",
            )
        seq = self._next_seq
        self._next_seq += 1
        if info.is_keyframe:
            self._awaiting_keyframe = False
        elif self._awaiting_keyframe:
            return seq
        self._total_bytes += len(vp9)
        self._frames.append(
            BufferedFrame(seq=seq, is_keyframe=info.is_keyframe, vp9=vp9, t_ms=t_ms)
        )
        self._enforce_caps()
        return seq

    def record_result_received(self, seq: int) -> None:
        """Advance ``client_ack`` monotonically to ``max(client_ack, seq + 1)``."""
        candidate = seq + 1
        if candidate > self._client_ack:
            self._client_ack = candidate

    def apply_server_ack(self, ack_seq: int) -> None:
        """Trim frames strictly below ``ack_seq``, snapped back to preserve keyframe alignment."""
        if ack_seq > self._server_ack:
            self._server_ack = ack_seq
        trim_before = self._server_ack

        pos: int | None = None
        for idx, frame in enumerate(self._frames):
            if frame.seq >= self._server_ack:
                pos = idx
                break
        if pos is not None and not self._frames[pos].is_keyframe:
            for idx in range(pos - 1, -1, -1):
                if self._frames[idx].is_keyframe:
                    trim_before = self._frames[idx].seq
                    break

        while self._frames and self._frames[0].seq < trim_before:
            removed = self._frames.popleft()
            self._total_bytes = max(0, self._total_bytes - len(removed.vp9))

    def frames_from(self, from_seq: int) -> list[BufferedFrame]:
        """Return buffered frames starting at the keyframe at or before ``from_seq``."""
        if not self._frames:
            return []
        idx: int | None = None
        for i, frame in enumerate(self._frames):
            if frame.seq >= from_seq:
                idx = i
                break
        if idx is None:
            return []
        start_idx = idx
        if not self._frames[idx].is_keyframe:
            for i in range(idx - 1, -1, -1):
                if self._frames[i].is_keyframe:
                    start_idx = i
                    break
        return list(self._frames)[start_idx:]

    def _enforce_caps(self) -> None:
        while (self._total_bytes > self._max_bytes or len(self._frames) > self._max_frames) and len(
            self._frames
        ) > 1:
            next_kf_idx: int | None = None
            for idx in range(1, len(self._frames)):
                if self._frames[idx].is_keyframe:
                    next_kf_idx = idx
                    break
            if next_kf_idx is not None:
                for _ in range(next_kf_idx):
                    removed = self._frames.popleft()
                    self._total_bytes = max(0, self._total_bytes - len(removed.vp9))
            else:
                # P7: A single GOP exceeded the buffer cap. Evicting only its head keyframe
                # would leave undecodable delta frames at the head, so clear the GOP and wait
                # for the next keyframe before buffering again.
                self._frames.clear()
                self._total_bytes = 0
                self._awaiting_keyframe = True
                break


# ---------------------------------------------------------------------------
# WebSocket close-code classification
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CloseDisposition:
    """Canonical handling policy for a Span-03 protocol v2 WebSocket close code."""

    code: int
    action: CloseAction
    retryable: bool
    error_code: str


def classify_close_code(code: int) -> CloseDisposition:
    """Classify a WebSocket close code using ``spec/protocol/close_codes.json``."""
    if code == 1000:
        return CloseDisposition(code=code, action="clean_end", retryable=False, error_code="closed")
    if code in (1001, 1005, 1006, 1011, 1012, 1013):
        return CloseDisposition(
            code=code, action="reconnect", retryable=True, error_code="transport"
        )
    if code == 4029:
        return CloseDisposition(
            code=code, action="reconnect", retryable=True, error_code="rate_limited"
        )
    if code == 4503:
        return CloseDisposition(
            code=code, action="reconnect", retryable=True, error_code="server_error"
        )
    if code == 4001:
        return CloseDisposition(
            code=code, action="fatal_auth", retryable=False, error_code="unauthorized"
        )
    if code == 4004:
        return CloseDisposition(
            code=code, action="fatal_not_found", retryable=False, error_code="not_found"
        )
    if code == 4009:
        return CloseDisposition(
            code=code, action="fatal_conflict", retryable=False, error_code="already_attached"
        )
    if code == 4400:
        return CloseDisposition(
            code=code, action="fatal_protocol", retryable=False, error_code="bad_frame"
        )
    if code == 4402:
        return CloseDisposition(
            code=code, action="fatal_credits", retryable=False, error_code="out_of_credits"
        )
    return CloseDisposition(
        code=code, action="fatal_error", retryable=False, error_code=f"ws_{code}"
    )


# ---------------------------------------------------------------------------
# Pure Python 8-Filter Engine backed by openwatch.signals & Timeline
# ---------------------------------------------------------------------------


def _parse_question_kind(raw_type: Any, qid: str) -> tuple[str, list[str] | None]:
    if isinstance(raw_type, str):
        if raw_type in ("yes_no", "count", "moment", "points", "boxes"):
            return raw_type, None
        raise OpenWatchError(
            f"unsupported question type {raw_type!r} for question {qid!r}",
            code="invalid_config",
        )
    if isinstance(raw_type, Mapping):
        mapping = cast("Mapping[str, Any]", raw_type)
        if "choice" in mapping:
            raw_opts = mapping["choice"]
            if not isinstance(raw_opts, Sequence) or isinstance(raw_opts, str | bytes):
                raise OpenWatchError(
                    f"choice question {qid!r} requires a list of options",
                    code="invalid_config",
                )
            opts = [str(o) for o in cast("Sequence[Any]", raw_opts)]
            if (
                len(opts) < MIN_CHOICE_OPTIONS
                or len(opts) > MAX_CHOICE_OPTIONS
                or any(not o.strip() for o in opts)
                or len(set(opts)) != len(opts)
            ):
                raise OpenWatchError(
                    f"choice question {qid!r} requires "
                    f"{MIN_CHOICE_OPTIONS}..={MAX_CHOICE_OPTIONS} unique non-empty options",
                    code="invalid_config",
                )
            return "choice", opts
        if "points" in mapping:
            return "points", None
        if "boxes" in mapping:
            return "boxes", None
    raise OpenWatchError(
        f"unsupported question type {raw_type!r} for question {qid!r}",
        code="invalid_config",
    )


def _extract_min_conf(opts: Mapping[str, Any]) -> float | None:
    raw = opts.get("min_conf")
    if raw is None:
        raw = opts.get("minConf")
    return float(raw) if raw is not None else None


class FilterEngine:
    """Pure Python client-side 8-filter perception engine backed by :mod:`openwatch.signals`.

    Runs :class:`StateSignal`, :class:`EventSignal`, :class:`CountSignal`, and
    :class:`LocationSignal` over incoming v2 ``FrameResult`` answers, maintaining live
    ``values`` and a :class:`~openwatch.timeline.Timeline`.
    """

    def __init__(
        self,
        questions: Sequence[Mapping[str, Any]],
        filters: Mapping[str, Mapping[str, Any]] | None = None,
        *,
        timeline_max_seconds: float | None = 3600.0,
        gate_events: bool = True,
    ) -> None:
        known_ids: set[str] = set()
        for q in questions:
            qid = str(q.get("id", "")).strip()
            if not qid:
                raise OpenWatchError("question id must not be empty", code="invalid_config")
            if qid in known_ids:
                raise OpenWatchError(f"duplicate question id {qid!r}", code="invalid_config")
            known_ids.add(qid)

        flt_map = dict(filters) if filters else {}
        for key in flt_map:
            if key not in known_ids:
                raise OpenWatchError(
                    f"filter references unknown question id {key!r}",
                    code="invalid_config",
                )

        self._order: list[str] = []
        self._signals: dict[str, Signal] = {}
        self._suppressed: set[tuple[str, str]] = set()
        self._kinds: dict[str, str] = {}
        self._location_values: dict[str, list[dict[str, Any]]] = {}
        self._gate_events = gate_events
        self.timeline = Timeline(max_seconds=timeline_max_seconds)

        _expected_signal_by_kind = {
            "yes_no": "state",
            "choice": "state",
            "moment": "event",
            "count": "count",
            "points": "location",
            "boxes": "location",
        }

        for q in questions:
            qid = str(q["id"]).strip()
            text = str(q.get("text", "")).strip()
            if not text:
                raise OpenWatchError(
                    f"question {qid!r} text must not be empty", code="invalid_config"
                )
            kind, choice_opts = _parse_question_kind(q.get("type"), qid)
            opts = flt_map.get(qid, {})
            declared_signal = opts.get("signal")
            if declared_signal is not None and declared_signal != _expected_signal_by_kind[kind]:
                raise OpenWatchError(
                    f"signal {declared_signal!r} is incompatible with question type {kind!r}",
                    code="invalid_config",
                )
            min_conf = _extract_min_conf(opts)

            try:
                signal: Signal
                if kind == "yes_no":
                    debounce = opts.get("debounce", (0.6, 1.0))
                    hysteresis = opts.get("hysteresis")
                    timeout = float(opts.get("timeout", 3.0))
                    signal = StateSignal(
                        Condition(text, name=qid),
                        debounce=debounce,
                        hysteresis=hysteresis,
                        min_conf=min_conf,
                        timeout=timeout,
                    )
                elif kind == "choice":
                    assert choice_opts is not None
                    debounce = opts.get("debounce", (0.6, 1.0))
                    hysteresis = opts.get("hysteresis")
                    timeout = float(opts.get("timeout", 3.0))
                    signal = StateSignal(
                        Category(text, choice_opts, name=qid),
                        debounce=debounce,
                        hysteresis=hysteresis,
                        min_conf=min_conf,
                        timeout=timeout,
                    )
                elif kind == "moment":
                    throttle = float(opts.get("throttle", 0.0))
                    signal = EventSignal(
                        Event(text, name=qid),
                        throttle=throttle,
                        min_conf=min_conf,
                    )
                elif kind == "count":
                    window = float(opts.get("window", 1.0))
                    deadband = float(opts.get("deadband", 0.6))
                    integer = bool(opts.get("integer", True))
                    signal = CountSignal(
                        Count(text, name=qid),
                        window=window,
                        deadband=deadband,
                        integer=integer,
                        min_conf=min_conf,
                    )
                elif kind == "points":
                    signal = LocationSignal(
                        Location(text, shape="point", name=qid),
                        min_conf=min_conf,
                    )
                    self._location_values[qid] = []
                else:
                    signal = LocationSignal(
                        Location(text, shape="box", name=qid),
                        min_conf=min_conf,
                    )
                    self._location_values[qid] = []
            except (TypeError, ValueError) as exc:
                raise OpenWatchError(str(exc), code="invalid_config") from exc

            self._order.append(qid)
            self._kinds[qid] = kind
            self._signals[qid] = signal

    @property
    def question_kinds(self) -> dict[str, str]:
        """Mapping of question id to canonical v2 question kind."""
        return dict(self._kinds)

    def signal(self, question_id: str) -> Signal:
        """Return the underlying :class:`Signal` for ``question_id``."""
        return self._signals[question_id]

    def process_result(self, frame_result: Mapping[str, Any]) -> list[SignalEvent]:
        """Feed one ``FrameResult`` dict through all matching signals and return emitted events."""
        t = float(frame_result.get("t", 0.0))
        raw_answers = frame_result.get("answers")
        answers: Sequence[Any] = (
            cast("Sequence[Any]", raw_answers)
            if isinstance(raw_answers, Sequence) and not isinstance(raw_answers, str | bytes)
            else ()
        )
        emitted: list[SignalEvent] = []
        for ans in answers:
            if isinstance(ans, Mapping):
                emitted.extend(self.process_answer(t, cast("Mapping[str, Any]", ans)))
        return emitted

    async def process_verified(
        self, frame_result: Mapping[str, Any], context: VerifierContext
    ) -> list[SignalEvent]:
        """Verify onsets in observation order, before either timeline or queue publication."""
        accepted: list[SignalEvent] = []
        t = float(frame_result.get("t", 0))
        for answer in frame_result.get("answers") or ():
            if not isinstance(answer, Mapping):
                continue
            for event in self._observe(t, cast(Mapping[str, Any], answer)):
                if self._hidden_end(event):
                    continue
                if isinstance(event, StateStarted | EventFired):
                    signal = self.signal(event.name)
                    if signal.verifier is not None:
                        try:
                            verdict = await signal.verifier(event, context)
                            if (
                                not isinstance(cast(object, verdict), Verification)
                                or type(verdict.passed) is not bool
                            ):
                                raise TypeError("invalid verification result")
                        except Exception as exc:
                            raise OpenWatchError(
                                f"verification failed for {event.name}: {exc}",
                                code="verification_error",
                            ) from exc
                        if signal.require_verification and not verdict.passed:
                            if isinstance(event, StateStarted):
                                self._suppressed.add((event.name, event.id))
                            continue
                        event = replace(event, verification=verdict)
                self.timeline.add_event(event)
                accepted.append(event)
        return accepted

    def _hidden_end(self, event: SignalEvent) -> bool:
        if isinstance(event, StateEnded) and (event.name, event.id) in self._suppressed:
            self._suppressed.remove((event.name, event.id))
            return True
        return False

    def process_answer(self, t: float, answer: Mapping[str, Any]) -> list[SignalEvent]:
        signal = self._signals.get(str(answer.get("question", "")))
        if signal is not None and signal.verifier is not None:
            raise OpenWatchError(
                "use await process_verified(result, context) with verified signals",
                code="invalid_config",
            )
        events = self._observe(t, answer)
        for event in events:
            self.timeline.add_event(event)
        return events

    def _observe(self, t: float, answer: Mapping[str, Any]) -> list[SignalEvent]:
        """Feed one v2 ``Answer`` dict at video time ``t`` into its signal."""
        qid = str(answer.get("question", ""))
        signal = self._signals.get(qid)
        if signal is None:
            return []

        raw_conf = answer.get("confidence")
        if raw_conf is None:
            conf: float | None = None
        elif _is_finite_number(raw_conf):
            conf = float(raw_conf)
        else:
            return []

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

        raw_val: Any = answer.get("value")
        val_map: Mapping[str, Any] | None = (
            cast("Mapping[str, Any]", raw_val) if isinstance(raw_val, Mapping) else None
        )
        obs: Observation | None = None
        loc_items: list[dict[str, Any]] | None = None

        if isinstance(signal, StateSignal):
            if signal.watch.type == "yes_no":
                if val_map is not None and "yes_no" in val_map:
                    v = val_map["yes_no"]
                    if not (isinstance(v, bool) or v is None):
                        return []
                    val: Any = v
                elif isinstance(raw_val, bool) or raw_val is None:
                    val = raw_val
                else:
                    return []
                obs = Observation(
                    t=t,
                    name=qid,
                    kind="yes_no",
                    value=val,
                    source=source,
                    conf=conf,
                    probs=probs,
                )
            else:
                if val_map is not None and "choice" in val_map:
                    v = val_map["choice"]
                    if not (isinstance(v, str) or v is None):
                        return []
                    val = v
                elif isinstance(raw_val, str) or raw_val is None:
                    val = raw_val
                else:
                    return []
                obs = Observation(
                    t=t,
                    name=qid,
                    kind="choice",
                    value=val,
                    source=source,
                    conf=conf,
                    probs=probs,
                )
        elif isinstance(signal, EventSignal):
            if val_map is not None and "moment" in val_map:
                v = val_map["moment"]
                if not isinstance(v, bool):
                    return []
                fired = v
            elif isinstance(raw_val, bool):
                fired = raw_val
            else:
                return []
            obs = Observation(
                t=t,
                name=qid,
                kind="moment",
                value=fired,
                source=source,
                conf=conf,
                where=explicit_where,
                fired=fired,
                meta=meta,
            )
        elif isinstance(signal, CountSignal):
            raw_count: Any = (
                val_map["count"]
                if val_map is not None and "count" in val_map
                else cast("Any", raw_val)
            )
            obs = Observation(
                t=t, name=qid, kind="number", value=raw_count, source=source, conf=conf
            )
        elif isinstance(signal, LocationSignal):
            if signal.watch.type == "point":
                raw_pts: Any = (
                    val_map["points"]
                    if val_map is not None and "points" in val_map
                    else cast("Any", raw_val)
                )
                if raw_pts is None:
                    loc_items = []
                elif isinstance(raw_pts, list):
                    loc_items = [
                        dict(cast("Mapping[str, Any]", p))
                        for p in cast("list[Any]", raw_pts)
                        if isinstance(p, Mapping)
                    ]
                else:
                    return []
                where = explicit_where
                if where is None and loc_items:
                    where = Where(point=(float(loc_items[0]["x"]), float(loc_items[0]["y"])))
                obs = Observation(
                    t=t,
                    name=qid,
                    kind="point",
                    value=loc_items,
                    source=source,
                    conf=conf,
                    where=where,
                )
            else:
                raw_bxs: Any = (
                    val_map["boxes"]
                    if val_map is not None and "boxes" in val_map
                    else cast("Any", raw_val)
                )
                if raw_bxs is None:
                    loc_items = []
                elif isinstance(raw_bxs, list):
                    loc_items = [
                        dict(cast("Mapping[str, Any]", b))
                        for b in cast("list[Any]", raw_bxs)
                        if isinstance(b, Mapping)
                    ]
                else:
                    return []
                where = explicit_where
                if where is None and loc_items:
                    x0 = float(loc_items[0]["x0"])
                    y0 = float(loc_items[0]["y0"])
                    x1 = float(loc_items[0]["x1"])
                    y1 = float(loc_items[0]["y1"])
                    where = Where(box=(x0, y0, x1, y1), point=((x0 + x1) / 2.0, (y0 + y1) / 2.0))
                obs = Observation(
                    t=t,
                    name=qid,
                    kind="box",
                    value=loc_items,
                    source=source,
                    conf=conf,
                    where=where,
                )

        if obs is None:
            return []

        self.timeline.add_observation(obs)
        if isinstance(signal, LocationSignal):
            if loc_items is not None and (
                signal.min_conf is None or (conf or 0.0) >= signal.min_conf
            ):
                self._location_values[qid] = loc_items
            signal.update(obs)
            return []

        emitted = signal.update(obs)
        if isinstance(signal, EventSignal) and self._gate_events:
            emitted = [e for e in emitted if not isinstance(e, EventFired) or signal.admit(e.t)]
        return emitted

    def finish(self, reason: str = "stream_ended") -> list[SignalEvent]:
        """Close any active states and record their :class:`StateEnded` events."""
        emitted: list[SignalEvent] = []
        for qid in self._order:
            for ev in self._signals[qid].finish(reason):
                if self._hidden_end(ev):
                    continue
                self.timeline.add_event(ev)
                emitted.append(ev)
        return emitted

    @property
    def values(self) -> dict[str, Any]:
        """Snapshot of current filtered values per question id."""
        out: dict[str, Any] = {}
        for qid in self._order:
            sig = self._signals[qid]
            if isinstance(sig, StateSignal):
                out[qid] = sig.value
            elif isinstance(sig, EventSignal):
                out[qid] = sig.last_fired
            elif isinstance(sig, CountSignal):
                out[qid] = sig.value
            elif isinstance(sig, LocationSignal):
                out[qid] = list(self._location_values.get(qid, []))
        return out

    def timeline_text(self) -> str:
        """Render the :class:`Timeline` as compact human- and LLM-readable text."""
        return self.timeline.to_text()


# ---------------------------------------------------------------------------
# HTTP error parsing, config validation, and WS URL construction
# ---------------------------------------------------------------------------


def _http_error_type(status: int) -> tuple[str, bool]:
    """Return canonical ``(error_type, retryable)`` per ``spec/protocol/http_errors.json``."""
    if status in (400, 422):
        return "invalid_request", False
    if status in (401, 403):
        return "auth", False
    if status == 402:
        return "out_of_credits", False
    if status == 404:
        return "not_found", False
    if status == 409:
        return "conflict", False
    if status == 429:
        return "rate_limited", True
    if status >= 500:
        return "server_error", True
    return "unknown", False


def _canonical_api_code(raw_code: str, status: int | None) -> str:
    mapping = {
        "unauthorized": "unauthorized",
        "forbidden": "forbidden",
        "not_found": "not_found",
        "no_such_stream": "not_found",
        "unknown_stream": "not_found",
        "no_room": "no_room",
        "too_many_streams": "no_room",
        "capacity_exceeded": "rate_limited",
        "unknown_model": "unknown_model",
        "out_of_credits": "out_of_credits",
        "already_attached": "already_attached",
        "bad_frame": "bad_frame",
        "seq_gap": "bad_frame",
        "bad_request": "bad_request",
        "invalid_request": "invalid_request",
        "validation_error": "invalid_request",
        "internal_error": "server_error",
        "bad_gateway": "server_error",
        "service_unavailable": "server_error",
        "gateway_timeout": "server_error",
    }
    if raw_code:
        return mapping.get(raw_code, raw_code)
    if status is not None:
        error_type, _ = _http_error_type(status)
        if status == 401:
            return "unauthorized"
        return error_type
    return "unknown"


def classify_http_error(
    status: int,
    body: str = "",
    *,
    retry_after: float | None = None,
) -> OpenWatchError:
    """Map an HTTP status + response body to a :class:`OpenWatchError` per ``http_errors.json``."""
    error_type, retryable = _http_error_type(status)
    try:
        parsed: Any = json.loads(body) if body else None
    except ValueError:
        parsed = None

    if isinstance(parsed, dict):
        parsed_dict = cast("dict[str, Any]", parsed)
        err_val: Any = parsed_dict.get("error")
        if isinstance(err_val, str):
            msg = str(parsed_dict.get("message") or err_val)
            return OpenWatchError(
                msg,
                code=_canonical_api_code(err_val, status),
                status=status,
                retryable=retryable,
                error_type=error_type,
                retry_after=retry_after,
            )
        if isinstance(err_val, dict):
            err_dict = cast("dict[str, Any]", err_val)
            raw_code = str(err_dict.get("code") or "")
            msg = str(err_dict.get("message") or body)
            return OpenWatchError(
                msg,
                code=_canonical_api_code(raw_code, status),
                status=status,
                retryable=retryable,
                error_type=error_type,
                retry_after=retry_after,
            )

    trimmed = body.strip()
    message = trimmed[:300] if trimmed else f"HTTP {status}"
    return OpenWatchError(
        message,
        code=_canonical_api_code("", status),
        status=status,
        retryable=retryable,
        error_type=error_type,
        retry_after=retry_after,
    )


def _error_from_http(status: int, body: str, *, retry_after: float | None = None) -> OpenWatchError:
    return classify_http_error(status, body, retry_after=retry_after)


def _parse_retry_after(headers: Mapping[str, str] | None) -> float | None:
    if not headers:
        return None
    raw = headers.get("retry-after") or headers.get("Retry-After")
    if not raw:
        return None
    try:
        val = float(raw.strip())
    except ValueError:
        return None
    if math.isfinite(val) and val >= 0.0:
        return val
    return None


def _build_stream_config(
    config: Mapping[str, Any] | None,
    *,
    questions: Sequence[Mapping[str, Any]] | None,
    model: str,
    fps: int,
    res: int,
    answers_per_s: Mapping[str, int] | None,
    metadata: Mapping[str, Any] | None,
) -> dict[str, Any]:
    if config is not None:
        payload: dict[str, Any] = dict(config)
        payload.setdefault("model", model)
        payload.pop("fps", None)
        payload.setdefault("res", res)
        payload.setdefault("answers_per_s", answers_per_s)
        if questions is not None:
            payload["questions"] = [dict(q) for q in questions]
        if metadata is not None:
            payload["metadata"] = dict(metadata)
    else:
        payload = {
            "model": model,
            "res": res,
            "questions": [dict(q) for q in (questions or [])],
            "answers_per_s": answers_per_s,
        }
        if metadata:
            payload["metadata"] = dict(metadata)

    model_str = str(payload.get("model", "")).strip()
    if not model_str:
        raise OpenWatchError("model must not be empty", code="invalid_config")
    payload["model"] = model_str

    rates = payload.get("answers_per_s")
    if rates is None:
        payload.pop("answers_per_s", None)
    elif not isinstance(rates, Mapping) or any(
        kind not in {"yes_no", "count", "choice", "points", "boxes", "moment"}
        or type(rate) is not int
        or not 0 <= rate <= 255
        for kind, rate in cast(Mapping[str, Any], rates).items()
    ):
        raise OpenWatchError("invalid per-kind rates", code="invalid_config")
    else:
        payload["answers_per_s"] = dict(cast(Mapping[str, int], rates))

    res_val = int(payload.get("res", 0))
    if res_val <= 0:
        raise OpenWatchError("res must be > 0", code="invalid_config")
    payload["res"] = res_val

    raw_questions = payload.get("questions")
    if (
        not isinstance(raw_questions, Sequence)
        or isinstance(raw_questions, str | bytes)
        or not raw_questions
    ):
        raise OpenWatchError("at least one question is required", code="invalid_config")

    seen: set[str] = set()
    validated_questions: list[dict[str, Any]] = []
    for raw_q in cast("Sequence[Any]", raw_questions):
        if not isinstance(raw_q, Mapping):
            raise OpenWatchError("each question must be a mapping", code="invalid_config")
        q = dict(cast("Mapping[str, Any]", raw_q))
        qid = str(q.get("id", "")).strip()
        if not qid:
            raise OpenWatchError("question id must not be empty", code="invalid_config")
        if qid in seen:
            raise OpenWatchError(f"duplicate question id {qid!r}", code="invalid_config")
        seen.add(qid)
        text = str(q.get("text", "")).strip()
        if not text:
            raise OpenWatchError(f"question {qid!r} text must not be empty", code="invalid_config")
        _parse_question_kind(q.get("type"), qid)
        q["id"] = qid
        q["text"] = text
        validated_questions.append(q)
    payload["questions"] = validated_questions
    return payload


def _build_ws_attach_url(
    ws_url: str, token: str, ack: int, image_base: int = 0, image_elapsed_ms: int = 0
) -> str:
    parts = urlsplit(ws_url)
    if parts.scheme not in ("ws", "wss"):
        raise OpenWatchError(f"invalid ws_url {ws_url!r}", code="invalid_config")
    # PY2: replace any existing token/ack query params rather than duplicating them.
    existing = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if k not in ("token", "ack", "image_base", "image_elapsed_ms")
    ]
    query = [*existing, ("token", token), ("ack", str(ack))]
    if image_base:
        query.extend([("image_base", str(image_base)), ("image_elapsed_ms", str(image_elapsed_ms))])
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def _is_finite_number(val: Any) -> bool:
    return isinstance(val, int | float) and not isinstance(val, bool) and math.isfinite(val)


def _is_non_neg_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val >= 0


def _validate_answer(ans: Any, question_kinds: Mapping[str, str]) -> dict[str, Any]:
    if not isinstance(ans, dict):
        raise OpenWatchError("server answer entry must be a JSON object", code="protocol_error")
    ans_dict = cast("dict[str, Any]", ans)
    qid = ans_dict.get("question")
    if not isinstance(qid, str) or not qid.strip():
        raise OpenWatchError("server answer missing valid 'question' id", code="protocol_error")
    if (
        "confidence" in ans_dict
        and ans_dict["confidence"] is not None
        and not _is_finite_number(ans_dict["confidence"])
    ):
        raise OpenWatchError(
            f"invalid confidence {ans_dict['confidence']!r} for question {qid!r}",
            code="protocol_error",
        )
    if "probs" in ans_dict and ans_dict["probs"] is not None:
        raw_probs = ans_dict["probs"]
        if not isinstance(raw_probs, dict):
            raise OpenWatchError(
                f"invalid probs {raw_probs!r} for question {qid!r}",
                code="protocol_error",
            )
        for pk, pv in cast("dict[Any, Any]", raw_probs).items():
            if not isinstance(pk, str) or not _is_finite_number(pv):
                raise OpenWatchError(
                    f"invalid probs entry {pk!r}: {pv!r} for question {qid!r}",
                    code="protocol_error",
                )
    if (
        "onset" in ans_dict
        and ans_dict["onset"] is not None
        and not _is_finite_number(ans_dict["onset"])
    ):
        raise OpenWatchError(
            f"invalid onset {ans_dict['onset']!r} for question {qid!r}",
            code="protocol_error",
        )
    if "where" in ans_dict and ans_dict["where"] is not None:
        raw_where = ans_dict["where"]
        if not isinstance(raw_where, dict):
            raise OpenWatchError(
                f"invalid where {raw_where!r} for question {qid!r}",
                code="protocol_error",
            )
        try:
            parsed_where = Where.model_validate(raw_where)
        except (ValueError, TypeError) as exc:
            raise OpenWatchError(
                f"invalid where for question {qid!r}: {exc}",
                code="protocol_error",
            ) from exc
        if parsed_where.point is not None and not all(
            _is_finite_number(c) for c in parsed_where.point
        ):
            raise OpenWatchError(
                f"invalid where.point coordinates for question {qid!r}",
                code="protocol_error",
            )
        if parsed_where.box is not None and not all(_is_finite_number(c) for c in parsed_where.box):
            raise OpenWatchError(
                f"invalid where.box coordinates for question {qid!r}",
                code="protocol_error",
            )
    if "value" not in ans_dict or ans_dict["value"] is None:
        raise OpenWatchError(
            f"server answer for question {qid!r} has missing or null value",
            code="protocol_error",
        )
    raw_val: Any = ans_dict["value"]
    kind = question_kinds.get(qid)
    if kind is not None:
        val_map = cast("dict[str, Any]", raw_val) if isinstance(raw_val, dict) else None
        raw_any: Any = cast("Any", raw_val)
        if kind == "yes_no":
            v: Any = val_map["yes_no"] if (val_map is not None and "yes_no" in val_map) else raw_any
            if not isinstance(v, bool):
                raise OpenWatchError(
                    f"expected bool for yes_no question {qid!r}, got {v!r}",
                    code="protocol_error",
                )
        elif kind == "choice":
            v = val_map["choice"] if (val_map is not None and "choice" in val_map) else raw_any
            if not isinstance(v, str):
                raise OpenWatchError(
                    f"expected str for choice question {qid!r}, got {v!r}",
                    code="protocol_error",
                )
        elif kind == "moment":
            v = val_map["moment"] if (val_map is not None and "moment" in val_map) else raw_any
            if not isinstance(v, bool):
                raise OpenWatchError(
                    f"expected bool for moment question {qid!r}, got {v!r}",
                    code="protocol_error",
                )
        elif kind == "count":
            v = val_map["count"] if (val_map is not None and "count" in val_map) else raw_any
            if not _is_finite_number(v):
                raise OpenWatchError(
                    f"expected number for count question {qid!r}, got {v!r}",
                    code="protocol_error",
                )
        elif kind == "points":
            pts: Any = (
                val_map["points"] if (val_map is not None and "points" in val_map) else raw_any
            )
            if not isinstance(pts, list):
                raise OpenWatchError(
                    f"expected list for points question {qid!r}, got {pts!r}",
                    code="protocol_error",
                )
            for pt in cast("list[Any]", pts):
                if not isinstance(pt, dict):
                    raise OpenWatchError(
                        f"expected object point item for question {qid!r}",
                        code="protocol_error",
                    )
                pt_dict = cast("dict[str, Any]", pt)
                if not (
                    _is_finite_number(pt_dict.get("x")) and _is_finite_number(pt_dict.get("y"))
                ):
                    raise OpenWatchError(
                        f"invalid point coordinates for question {qid!r}",
                        code="protocol_error",
                    )
        elif kind == "boxes":
            bxs: Any = val_map["boxes"] if (val_map is not None and "boxes" in val_map) else raw_any
            if not isinstance(bxs, list):
                raise OpenWatchError(
                    f"expected list for boxes question {qid!r}, got {bxs!r}",
                    code="protocol_error",
                )
            for bx in cast("list[Any]", bxs):
                if not isinstance(bx, dict):
                    raise OpenWatchError(
                        f"expected object box item for question {qid!r}",
                        code="protocol_error",
                    )
                bx_dict = cast("dict[str, Any]", bx)
                if not all(_is_finite_number(bx_dict.get(k)) for k in ("x0", "y0", "x1", "y1")):
                    raise OpenWatchError(
                        f"invalid box coordinates for question {qid!r}",
                        code="protocol_error",
                    )
    return ans_dict


def _validate_server_message(
    raw_in: str | bytes,
    question_kinds: Mapping[str, str],
) -> tuple[str, dict[str, Any]]:
    """Strictly validate an incoming server WebSocket JSON message (P2/PY2)."""
    if not isinstance(raw_in, str):
        raise OpenWatchError("expected JSON text message from server", code="protocol_error")
    try:
        parsed: Any = json.loads(raw_in)
    except ValueError as exc:
        raise OpenWatchError(f"malformed server JSON: {exc}", code="protocol_error") from exc
    if not isinstance(parsed, dict):
        raise OpenWatchError("server message must be a JSON object", code="protocol_error")
    payload = cast("dict[str, Any]", parsed)
    mtype = payload.get("type")
    if not isinstance(mtype, str) or not mtype.strip():
        raise OpenWatchError(
            f"missing or invalid server message type: {mtype!r}", code="protocol_error"
        )
    if mtype == "ack":
        if "seq" not in payload or not _is_non_neg_int(payload["seq"]):
            raise OpenWatchError(f"invalid ack seq: {payload.get('seq')!r}", code="protocol_error")
        return "ack", payload
    if mtype == "ended":
        return "ended", payload
    if mtype == "dropped":
        count = payload.get("count")
        if not _is_non_neg_int(count) or not count or not isinstance(payload.get("reason"), str):
            raise OpenWatchError("invalid dropped notification", code="protocol_error")
        return "dropped", payload
    if mtype != "result":
        # N7: forward-compatible — ignore valid JSON objects with unrecognized string type.
        return "ignored", payload
    if "client_seq" in payload and not _is_non_neg_int(payload["client_seq"]):
        raise OpenWatchError("invalid client_seq", code="protocol_error")
    # mtype == "result"
    if "seq" not in payload or not _is_non_neg_int(payload["seq"]):
        raise OpenWatchError(
            f"result message missing or invalid 'seq': {payload.get('seq')!r}",
            code="protocol_error",
        )
    raw_answers = payload.get("answers")
    if not isinstance(raw_answers, list):
        raise OpenWatchError("result message 'answers' must be a list", code="protocol_error")
    if (
        "latency_ms" in payload
        and payload["latency_ms"] is not None
        and not _is_finite_number(payload["latency_ms"])
    ):
        raise OpenWatchError(
            f"invalid latency_ms: {payload['latency_ms']!r}",
            code="protocol_error",
        )
    for ans in cast("list[Any]", raw_answers):
        _validate_answer(ans, question_kinds)
    return "result", payload


# ---------------------------------------------------------------------------
# Async Stream & OpenWatch
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _OutboundFrame:
    seq: int | None
    encoded: bytes


@dataclass(frozen=True, slots=True)
class _OutboundEnd:
    done: asyncio.Event


_OutboundCmd = _OutboundFrame | _OutboundEnd


@dataclass(frozen=True, slots=True)
class _DefaultVerifierContext:
    model: str

    async def ask(self, question: Any) -> Any:
        raise OpenWatchError(
            "question verification needs a verifier_context with ask()", code="invalid_config"
        )


class Stream:
    """Async pure-Python Span-03 protocol v2 WebSocket stream.

    Features:
    * Explicit state machine (``connecting`` -> ``open`` / ``reconnecting`` -> ``closing``
      -> ``closed`` | ``failed``)
    * VP9 header validation and keyframe-first enforcement on :meth:`send_vp9`
    * Raw JPEG/PNG/WebP forwarding for edge transcoders via :meth:`send_image`
    * Keyframe-aligned :class:`ReplayBuffer` and periodic (~1 s) client acks
    * Reconnect replay without duplicating queued frames (H4) or duplicate results (P4)
    * Persistent ``hold_seconds`` reconnect deadline (P3) and fail-fast on fatal close codes (H5)
    * Bounded queues (1024) preserving terminal ``StateEnded`` events and errors (P8, P14)
    * Integrated 8-filter :class:`FilterEngine` exposing :meth:`receive`, :meth:`events`,
      :meth:`receive_event`, :attr:`values`, and :attr:`timeline`
    """

    def __init__(
        self,
        *,
        client: OpenWatch,
        ws: WebSocketConnection,
        created: dict[str, Any],
        fps: int,
        engine: FilterEngine,
        verifier_context: VerifierContext | None = None,
        replay: ReplayBuffer,
        ws_connect: WebSocketConnector,
        ack_interval_s: float = ACK_INTERVAL_S,
        ws_connect_timeout_s: float = WS_CONNECT_TIMEOUT_S,
    ) -> None:
        self._client = client
        self._created = created
        self.stream_id: str = str(created["id"])
        self.fps: int = max(1, int(fps))
        self._engine = engine
        self._verifier_context = (
            verifier_context
            if verifier_context is not None
            else _DefaultVerifierContext(self.model)
        )
        self._replay = replay
        self._dropped_frames: dict[str, int] = {}
        self._ws_connect = ws_connect
        self._ack_interval_s = max(0.05, float(ack_interval_s))
        self._ws_connect_timeout_s = max(0.05, float(ws_connect_timeout_s))
        self._next_image_seq = 0
        self._image_base = 0
        self._started_ns = time.monotonic_ns()
        self._last_ms = -1
        self._timestamps: dict[int, int] = {}
        self._max_fps: float | None = None
        self._last_paced: float | None = None
        self._state: StreamState = "open"
        self._error: OpenWatchError | None = None
        self._closed = False
        self._delete_requested = False
        self._close_event = asyncio.Event()
        self._terminal_event = asyncio.Event()
        self._results_done = False
        self._events_done = False
        self._event_queue_drained = False
        self._terminal_events: deque[SignalEvent] = deque()
        self._end_pending: asyncio.Event | None = None
        self._cmd_queue: asyncio.Queue[_OutboundCmd] = asyncio.Queue(maxsize=MAX_OUTBOUND_QUEUE)
        self._result_queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(
            maxsize=MAX_RESULT_QUEUE
        )
        self._event_queue: asyncio.Queue[SignalEvent | None] = asyncio.Queue(
            maxsize=MAX_EVENT_QUEUE
        )
        self._worker: asyncio.Task[None] = asyncio.create_task(
            self._run_ws_loop(ws),
            name=f"openwatch-v2-{self.stream_id}",
        )

    @property
    def state(self) -> StreamState:
        """Current state (``open``, ``reconnecting``, ``closing``, ``closed``, ``failed``)."""
        return self._state

    @property
    def error(self) -> OpenWatchError | None:
        """Terminal :class:`OpenWatchError` if the stream entered ``failed``, else ``None``."""
        return self._error

    @property
    def server_ack(self) -> int:
        return self._replay.server_ack

    @property
    def dropped_frames(self) -> dict[str, int]:
        """Cumulative image drops reported by ingress, grouped by reason."""
        return self._dropped_frames.copy()

    @property
    def client_ack(self) -> int:
        return self._replay.client_ack

    @property
    def values(self) -> dict[str, Any]:
        """Snapshot of current filtered values per question id."""
        return self._engine.values

    @property
    def timeline(self) -> Timeline:
        """Client-side :class:`~openwatch.timeline.Timeline` of observations and events."""
        return self._engine.timeline

    def timeline_text(self) -> str:
        """Compact human- and LLM-readable timeline summary."""
        return self._engine.timeline_text()

    def _set_state(self, state: StreamState) -> None:
        self._state = state

    def _fail(self, err: OpenWatchError) -> None:
        if self._error is None:
            self._error = err
        self._set_state("failed")
        self._closed = True
        self._close_event.set()
        self._terminal_event.set()

    def _mark_closed(self) -> None:
        if self._state != "failed":
            self._set_state("closed")
        self._closed = True
        self._close_event.set()
        self._terminal_event.set()

    def _require_sendable(self) -> None:
        if self._state == "failed":
            raise self._error or OpenWatchError("stream failed", code="transport")
        if self._state in ("closing", "closed") or self._closed:
            raise OpenWatchError("stream is closed", code="closed")

    def set_max_fps(self, max_fps: float | None) -> None:
        if max_fps is not None:
            val = float(max_fps)
            if not math.isfinite(val) or val <= 0.0:
                raise OpenWatchError(
                    f"max_fps must be finite and > 0, got {max_fps!r}",
                    code="invalid_config",
                )
            self._max_fps = val
        else:
            self._max_fps = None

    def should_send(self) -> bool:
        """Advisory pacing check: returns ``True`` when the next frame may be encoded/sent."""
        if self._max_fps is None or self._last_paced is None:
            return True
        return (time.monotonic() - self._last_paced) >= (1.0 / self._max_fps) - 1e-6

    async def _enqueue_cmd(self, cmd: _OutboundFrame) -> None:
        if not self._cmd_queue.full():
            self._cmd_queue.put_nowait(cmd)
            return
        put_task = asyncio.create_task(self._cmd_queue.put(cmd))
        term_task = asyncio.create_task(self._terminal_event.wait())
        try:
            done, _ = await asyncio.wait(
                {put_task, term_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if put_task not in done:
                put_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await put_task
                self._require_sendable()
        finally:
            if not term_task.done():
                term_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await term_task

    def signal(self, question_id: str) -> Signal:
        """Configure a signal before sending the first frame."""
        return self._engine.signal(question_id)

    @property
    def model(self) -> str:
        return str(self._created.get("model") or DEFAULT_MODEL)

    def _elapsed_ms(self) -> int:
        return (time.monotonic_ns() - self._started_ns) // 1_000_000

    def _record_time(self, seq: int, t_ms: int) -> None:
        self._last_ms = t_ms
        self._timestamps[seq] = t_ms
        self._timestamps.pop(seq - DEFAULT_MAX_BUFFER_FRAMES, None)

    async def send_vp9(self, vp9_bytes: bytes, t_ms: int | None = None) -> int:
        """Push one raw VP9 frame (frame 0 must be a keyframe).

        Returns assigned ``seq``. Never silently drops already-encoded VP9 frames
        (which would break the VP9 reference chain); callers wanting rate limiting
        should check :meth:`should_send` before encoding.
        """
        self._require_sendable()
        if t_ms is None:
            t_ms = max(self._last_ms + 1, self._elapsed_ms())
        if type(t_ms) is not int or not self._last_ms < t_ms < 1 << 64:
            raise OpenWatchError(
                "t_ms must strictly increase and fit in uint64", code="invalid_config"
            )
        seq = self._replay.push(vp9_bytes, t_ms)
        self._record_time(seq, t_ms)
        encoded = encode_frame(seq, vp9_bytes, t_ms)
        self._last_paced = time.monotonic()
        await self._enqueue_cmd(_OutboundFrame(seq=seq, encoded=encoded))
        return seq

    async def send_image(self, image_bytes: bytes) -> int | None:
        """Push one raw JPEG/PNG/WebP image frame to an image-capable gateway.

        Skips local VP9 header validation so the edge container transcodes to VP9.
        """
        if not image_bytes:
            raise OpenWatchError("image payload must not be empty", code="invalid_config")
        self._require_sendable()
        if not self.should_send():
            return None
        seq = self._next_image_seq
        self._next_image_seq += 1
        self._record_time(seq, self._elapsed_ms())
        self._last_paced = time.monotonic()
        await self._enqueue_cmd(_OutboundFrame(seq=None, encoded=image_bytes))
        return seq

    async def receive(self, *, wait_s: float | None = None) -> dict[str, Any] | None:
        """Wait for the next raw ``FrameResult`` dict, or ``None`` on timeout/clean end.

        Raises the stream's terminal :class:`OpenWatchError` on failure (preserved across calls).
        """
        if self._results_done:
            if self._error is not None:
                raise self._error
            return None
        try:
            if wait_s is None:
                item = await self._result_queue.get()
            else:
                item = await asyncio.wait_for(self._result_queue.get(), timeout=max(0.0, wait_s))
        except TimeoutError:
            return None
        if item is None:
            self._results_done = True
            # N18: re-enqueue sentinel so all concurrent receive() waiters wake up.
            if self._result_queue.empty():
                with contextlib.suppress(asyncio.QueueFull):
                    self._result_queue.put_nowait(None)
            if self._error is not None:
                raise self._error
            return None
        return item

    async def results(self) -> AsyncIterator[dict[str, Any]]:
        """Yield raw ``FrameResult`` dicts until the stream ends."""
        while True:
            res = await self.receive()
            if res is None:
                return
            yield res

    async def receive_event(self, *, wait_s: float | None = None) -> SignalEvent | None:
        """Wait for the next filtered :class:`SignalEvent`, or ``None`` on timeout/end."""
        if self._events_done:
            return None
        if self._event_queue_drained:
            if self._terminal_events:
                return self._terminal_events.popleft()
            self._events_done = True
            return None
        try:
            if wait_s is None:
                item = await self._event_queue.get()
            else:
                item = await asyncio.wait_for(self._event_queue.get(), timeout=max(0.0, wait_s))
        except TimeoutError:
            return None
        if item is None:
            self._event_queue_drained = True
            # N18: re-enqueue sentinel so all concurrent receive_event() waiters wake up.
            if self._event_queue.empty():
                with contextlib.suppress(asyncio.QueueFull):
                    self._event_queue.put_nowait(None)
            if self._terminal_events:
                return self._terminal_events.popleft()
            self._events_done = True
            return None
        return item

    async def events(self) -> AsyncIterator[SignalEvent]:
        """Yield filtered :class:`SignalEvent` objects until the stream ends."""
        while True:
            ev = await self.receive_event()
            if ev is None:
                return
            yield ev

    def _enqueue_result(self, item: dict[str, Any] | None) -> None:
        if self._result_queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self._result_queue.get_nowait()
        self._result_queue.put_nowait(item)

    def _enqueue_event(self, ev: SignalEvent | None) -> None:
        if self._event_queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self._event_queue.get_nowait()
        self._event_queue.put_nowait(ev)

    async def _sleep_or_close(self, delay: float) -> bool:
        """Sleep up to ``delay`` seconds; returns ``True`` if closed during sleep."""
        if delay <= 0.0:
            return self._closed
        try:
            await asyncio.wait_for(self._close_event.wait(), timeout=delay)
            return True
        except TimeoutError:
            return self._closed

    async def _reconnect(
        self,
        *,
        deadline: float,
        replayed_up_to: int | None,
    ) -> tuple[WebSocketConnection | None, int | None, bool, OpenWatchError | None, int | None]:
        """Attempt reconnect + keyframe replay until ``deadline`` or fatal close code (H4/H5/P12).

        Returns ``(new_ws, new_replayed_up_to, clean_ended, fatal_err, reattach_ack_seq)``.
        """
        attempt = 0
        ws_url = str(self._created["ws_url"])
        token = str(self._created["token"])
        question_kinds = self._engine.question_kinds

        while time.monotonic() < deadline and not self._closed:
            attempt += 1
            backoff = min(0.1 * (1 << min(attempt - 1, 5)), 3.0)
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                break
            if await self._sleep_or_close(min(backoff, remaining)):
                return None, replayed_up_to, True, None, None
            remaining = deadline - time.monotonic()
            if remaining <= 0.0 or self._closed:
                break

            url = _build_ws_attach_url(
                ws_url, token, self._replay.client_ack, self._image_base, self._elapsed_ms()
            )
            connect_timeout = min(self._ws_connect_timeout_s, remaining)
            try:
                new_ws = await asyncio.wait_for(
                    self._ws_connect(url, {}, []),
                    timeout=connect_timeout,
                )
            except WebSocketClosed as closed:
                disp = classify_close_code(closed.code)
                if disp.action == "clean_end":
                    return None, replayed_up_to, True, None, None
                if not disp.retryable:
                    err_msg = closed.reason or f"WebSocket closed with code {closed.code}"
                    return (
                        None,
                        replayed_up_to,
                        False,
                        OpenWatchError(err_msg, code=disp.error_code, status=closed.http_status),
                        None,
                    )
                continue
            except Exception:
                continue

            # Wait for the server's initial ack (or ended / close code) within remaining deadline.
            ack_wait_deadline = min(deadline, time.monotonic() + self._ws_connect_timeout_s)
            msg_type = ""
            msg: dict[str, Any] = {}
            got_message = False
            while True:
                wait_limit = ack_wait_deadline - time.monotonic()
                if wait_limit <= 0.0:
                    with contextlib.suppress(Exception):
                        await new_ws.close()
                    break
                try:
                    raw_msg = await asyncio.wait_for(new_ws.recv(), timeout=wait_limit)
                except WebSocketClosed as closed:
                    with contextlib.suppress(Exception):
                        await new_ws.close()
                    disp = classify_close_code(closed.code)
                    if disp.action == "clean_end":
                        return None, replayed_up_to, True, None, None
                    if not disp.retryable:
                        msg_str = closed.reason or f"WebSocket closed with code {closed.code}"
                        return (
                            None,
                            replayed_up_to,
                            False,
                            OpenWatchError(
                                msg_str, code=disp.error_code, status=closed.http_status
                            ),
                            None,
                        )
                    break
                except Exception:
                    with contextlib.suppress(Exception):
                        await new_ws.close()
                    break

                try:
                    msg_type, msg = _validate_server_message(raw_msg, question_kinds)
                except OpenWatchError as proto_err:
                    with contextlib.suppress(Exception):
                        await new_ws.close()
                    return None, replayed_up_to, False, proto_err, None

                if msg_type == "ignored":
                    continue
                got_message = True
                break

            if not got_message:
                continue

            if msg_type == "ended":
                with contextlib.suppress(Exception):
                    await new_ws.close()
                return None, replayed_up_to, True, None, None

            if msg_type == "ack":
                ack_seq = int(msg["seq"])
                self._replay.apply_server_ack(ack_seq)
                frames = self._replay.frames_from(ack_seq)
                max_seq = frames[-1].seq if frames else None
                send_ok = True
                for frame in frames:
                    try:
                        await new_ws.send_bytes(encode_frame(frame.seq, frame.vp9, frame.t_ms))
                    except Exception:
                        send_ok = False
                        break
                if send_ok:
                    if max_seq is not None:
                        replayed_up_to = (
                            max(replayed_up_to, max_seq) if replayed_up_to is not None else max_seq
                        )
                    return new_ws, replayed_up_to, False, None, ack_seq

            with contextlib.suppress(Exception):
                await new_ws.close()

        if self._closed:
            return None, replayed_up_to, True, None, None
        return (
            None,
            replayed_up_to,
            False,
            OpenWatchError(
                "failed to reconnect within hold_seconds", code="transport", retryable=True
            ),
            None,
        )

    async def _run_ws_loop(self, initial_ws: WebSocketConnection) -> None:
        ws: WebSocketConnection = initial_ws
        last_sent_ack = 0
        ending_event: asyncio.Event | None = None
        reconnecting = False
        reconnect_deadline: float | None = None
        last_attached_at = time.monotonic()
        pre_drop_client_ack = 0
        pre_drop_server_ack = 0
        replayed_up_to: int | None = None
        hold_seconds = max(0.05, float(self._created.get("hold_seconds", DEFAULT_HOLD_SECONDS)))
        question_kinds = self._engine.question_kinds
        cmd_queue = self._cmd_queue
        unsent: list[asyncio.Task[_OutboundCmd]] = []
        ack_interval_s = self._ack_interval_s

        try:
            while True:
                if reconnecting:
                    self._set_state("reconnecting")
                    with contextlib.suppress(Exception):
                        await ws.close()
                    now = time.monotonic()
                    if reconnect_deadline is not None and (now - last_attached_at) >= hold_seconds:
                        # N4: clear stale deadline after stream stayed attached for >= hold_seconds.
                        reconnect_deadline = None
                    if reconnect_deadline is None:
                        # P3: capture first-drop deadline and pre-drop progress markers.
                        reconnect_deadline = now + hold_seconds
                        pre_drop_client_ack = self._replay.client_ack
                        pre_drop_server_ack = self._replay.server_ack
                    (
                        new_ws,
                        replayed_up_to,
                        clean_ended,
                        fatal_err,
                        reattach_ack_seq,
                    ) = await self._reconnect(
                        deadline=reconnect_deadline,
                        replayed_up_to=replayed_up_to,
                    )
                    if fatal_err is not None:
                        self._fail(fatal_err)
                        break
                    if clean_ended or new_ws is None:
                        self._mark_closed()
                        break
                    ws = new_ws
                    last_attached_at = time.monotonic()
                    self._set_state("open")
                    # P3: only reset hold deadline if server_ack actually advanced past pre-drop.
                    if reattach_ack_seq is not None and reattach_ack_seq > pre_drop_server_ack:
                        reconnect_deadline = None
                    reconnecting = False

                recv_task: asyncio.Task[str | bytes] = asyncio.create_task(ws.recv())
                cmd_task: asyncio.Task[_OutboundCmd] | None = (
                    (unsent.pop() if unsent else asyncio.create_task(cmd_queue.get()))
                    if ending_event is None
                    else None
                )
                ack_task: asyncio.Task[None] = asyncio.create_task(asyncio.sleep(ack_interval_s))
                should_exit_outer = False

                try:
                    while True:
                        if (
                            ending_event is None
                            and self._end_pending is not None
                            and self._cmd_queue.empty()
                            and (cmd_task is None or not cmd_task.done())
                        ):
                            ending_event = self._end_pending
                            self._end_pending = None
                            try:
                                await ws.send_text(json.dumps({"type": "end"}))
                            except Exception:
                                self._fail(OpenWatchError("failed to send end", code="transport"))
                                should_exit_outer = True
                                break

                        pending: set[asyncio.Task[Any]] = {recv_task, ack_task}
                        if cmd_task is not None:
                            pending.add(cmd_task)
                        done, _ = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)

                        if recv_task in done:
                            try:
                                raw_in = recv_task.result()
                            except WebSocketClosed as closed:
                                if cmd_task is not None and cmd_task in done:
                                    maybe_cmd = cmd_task.result()
                                    if isinstance(maybe_cmd, _OutboundEnd):
                                        ending_event = maybe_cmd.done
                                disp = classify_close_code(closed.code)
                                if disp.action == "clean_end":
                                    self._mark_closed()
                                    should_exit_outer = True
                                elif ending_event is not None or self._closed:
                                    self._fail(
                                        OpenWatchError(
                                            f"WebSocket closed during drain ({closed.code})",
                                            code="transport",
                                        )
                                    )
                                    should_exit_outer = True
                                elif disp.retryable:
                                    reconnecting = True
                                else:
                                    msg = (
                                        closed.reason or f"WebSocket closed with code {closed.code}"
                                    )
                                    self._fail(
                                        OpenWatchError(
                                            msg,
                                            code=disp.error_code,
                                            status=closed.http_status,
                                        )
                                    )
                                    should_exit_outer = True
                                break
                            except Exception:
                                if ending_event is not None or self._closed:
                                    self._fail(
                                        OpenWatchError(
                                            "connection lost during drain", code="transport"
                                        )
                                    )
                                    should_exit_outer = True
                                else:
                                    reconnecting = True
                                break

                            try:
                                mtype, payload = _validate_server_message(raw_in, question_kinds)
                            except OpenWatchError as proto_err:
                                self._fail(proto_err)
                                should_exit_outer = True
                                break

                            if mtype == "ack":
                                ack_seq = int(payload["seq"])
                                self._replay.apply_server_ack(ack_seq)
                                if reconnect_deadline is not None and ack_seq > pre_drop_server_ack:
                                    reconnect_deadline = None
                            elif mtype == "dropped":
                                reason = payload["reason"]
                                self._dropped_frames[reason] = (
                                    self._dropped_frames.get(reason, 0) + payload["count"]
                                )
                            elif mtype == "result":
                                seq = int(payload["seq"])
                                # P4: drop duplicate results before filters & delivery.
                                if seq >= self._replay.client_ack:
                                    t = (
                                        self._timestamps.get(
                                            payload.get("client_seq", seq), self._elapsed_ms()
                                        )
                                        / 1000
                                    )
                                    raw_err: Any = payload.get("error")
                                    err_str: str | None = (
                                        None
                                        if raw_err is None
                                        else (
                                            raw_err
                                            if isinstance(raw_err, str)
                                            else json.dumps(raw_err)
                                        )
                                    )
                                    fr: dict[str, Any] = {
                                        "seq": seq,
                                        "t": t,
                                        "answers": payload["answers"],
                                        "error": err_str,
                                        "latency_ms": float(payload.get("latency_ms") or 0.0),
                                    }
                                    if "client_seq" in payload:
                                        fr["client_seq"] = payload["client_seq"]
                                    # P2: validate & process result BEFORE advancing client_ack.
                                    try:
                                        emitted = await self._engine.process_verified(
                                            fr, self._verifier_context
                                        )
                                    except OpenWatchError as proto_err:
                                        self._fail(proto_err)
                                        should_exit_outer = True
                                        break
                                    except (ValueError, TypeError, KeyError) as exc:
                                        self._fail(
                                            OpenWatchError(
                                                f"malformed server result payload: {exc}",
                                                code="protocol_error",
                                            )
                                        )
                                        should_exit_outer = True
                                        break
                                    if (
                                        reconnect_deadline is not None
                                        and seq >= pre_drop_client_ack
                                    ):
                                        reconnect_deadline = None
                                    self._replay.record_result_received(seq)
                                    for ev in emitted:
                                        self._enqueue_event(ev)
                                    self._enqueue_result(fr)
                            elif mtype == "ended":
                                self._mark_closed()
                                should_exit_outer = True
                                break
                            # mtype == "ignored": N7 forward-compatible unknown server message.

                            recv_task = asyncio.create_task(ws.recv())

                        if cmd_task is not None and cmd_task in done:
                            cmd = cmd_task.result()
                            cmd_task = None
                            if isinstance(cmd, _OutboundEnd):
                                ending_event = cmd.done
                                try:
                                    await ws.send_text(json.dumps({"type": "end"}))
                                except Exception:
                                    self._fail(
                                        OpenWatchError("failed to send end", code="transport")
                                    )
                                    should_exit_outer = True
                                    break
                            else:
                                # H4: skip queued frames already sent by reconnect replay.
                                if (
                                    cmd.seq is not None
                                    and replayed_up_to is not None
                                    and cmd.seq <= replayed_up_to
                                ):
                                    pass
                                else:
                                    try:
                                        if cmd.seq is None:
                                            self._image_base += 1
                                        await ws.send_bytes(cmd.encoded)
                                    except Exception:
                                        reconnecting = True
                                        break
                                cmd_task = asyncio.create_task(cmd_queue.get())

                        if ack_task in done:
                            cur_ack = self._replay.client_ack
                            if cur_ack > last_sent_ack:
                                try:
                                    await ws.send_text(json.dumps({"type": "ack", "seq": cur_ack}))
                                    last_sent_ack = cur_ack
                                except Exception:
                                    reconnecting = True
                                    break
                            ack_task = asyncio.create_task(asyncio.sleep(ack_interval_s))
                finally:
                    # A simultaneous socket failure and queue read must preserve the
                    # first unsent frame ahead of any images added during reconnect.
                    if reconnecting and cmd_task is not None and cmd_task.done():
                        unsent.append(cmd_task)
                    tasks: list[asyncio.Task[Any]] = [
                        task for task in (recv_task, cmd_task, ack_task) if task is not None
                    ]
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)

                if should_exit_outer:
                    break
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._fail(OpenWatchError(f"internal stream loop error: {exc}", code="transport"))
        finally:
            with contextlib.suppress(Exception):
                await ws.close()
            if self._state not in ("closed", "failed"):
                self._mark_closed()
            # P8: store terminal StateEnded events in dedicated deque so they are never evicted.
            for ev in self._engine.finish("stream_ended"):
                self._terminal_events.append(ev)
            self._enqueue_event(None)
            self._enqueue_result(None)
            if ending_event is not None:
                ending_event.set()
            if self._end_pending is not None:
                self._end_pending.set()

    async def close(self) -> None:
        """Gracefully send ``{"type": "end"}``, finalize states, and delete the remote stream."""
        if self._delete_requested:
            return
        self._delete_requested = True
        if self._state not in ("closed", "failed"):
            self._state = "closing"
        self._closed = True
        self._close_event.set()
        self._terminal_event.set()
        done = asyncio.Event()
        if not self._worker.done():
            try:
                self._cmd_queue.put_nowait(_OutboundEnd(done=done))
            except asyncio.QueueFull:
                self._end_pending = done
            done_waiter = asyncio.create_task(done.wait())
            try:
                await asyncio.wait(
                    {done_waiter, self._worker},
                    timeout=END_DRAIN_TIMEOUT_S,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                if not done_waiter.done():
                    done_waiter.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await done_waiter
        if not self._worker.done():
            self._worker.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._worker
        if self._state != "failed":
            self._state = "closed"
        with contextlib.suppress(Exception):
            await self._client.delete_stream_best_effort(self.stream_id)

    async def __aenter__(self) -> Stream:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()


class OpenWatch:
    """Async pure-Python Span-03 protocol v2 HTTP + WebSocket client (``/v1/streams``)."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        base_url: str | None = None,
        timeout: float = HTTP_REQUEST_TIMEOUT_S,
        ws_connect_timeout_s: float = WS_CONNECT_TIMEOUT_S,
        max_http_retries: int = 3,
        http_client: httpx.AsyncClient | None = None,
        ws_connect: WebSocketConnector | None = None,
    ) -> None:
        self._api_key = (
            api_key
            if api_key is not None
            else next(
                (
                    value.strip()
                    for name in ("RESPAN_API_KEY", "OPENWATCH_API_KEY", "SPAN03_API_KEY")
                    if (value := os.getenv(name, "")).strip()
                ),
                "",
            )
        ).strip()
        if self._api_key.startswith("op://"):
            raise OpenWatchError("resolve the API key before connecting", code="invalid_config")
        if not self._api_key and not (
            (base_url or "").strip() or os.getenv("OPENWATCH_BASE_URL", "").strip()
        ):
            raise OpenWatchError(
                "set RESPAN_API_KEY or configure an authenticating proxy", code="invalid_config"
            )
        base = resolve_base_url(base_url)
        if not base.startswith(("http://", "https://")):
            raise OpenWatchError(
                f"base_url must start with http:// or https://, got {base!r}",
                code="invalid_config",
            )
        self.base_url = base
        self._timeout = float(timeout)
        self._ws_connect_timeout_s = max(0.05, float(ws_connect_timeout_s))
        self._max_http_retries = max(0, int(max_http_retries))
        self._owns_http = http_client is None
        self._http = (
            http_client if http_client is not None else httpx.AsyncClient(timeout=self._timeout)
        )
        self._ws_connect: WebSocketConnector = ws_connect or default_ws_connect
        self._closed = False

    def _require_open(self) -> None:
        if self._closed:
            raise OpenWatchError("OpenWatch is closed", code="closed")

    def _headers(self) -> dict[str, str]:
        if self._api_key:
            return {"Authorization": f"Bearer {self._api_key}"}
        return {}

    async def _request_with_retry(
        self,
        method: str,
        url: str,
        *,
        json_body: Mapping[str, Any] | None = None,
        extra_headers: Mapping[str, str] | None = None,
        ignore_404: bool = False,
        retry_statuses: frozenset[int] | None = None,
        retry_transport_errors: bool = True,
        allow_retry: bool = True,
        request_timeout_s: float | None = None,
    ) -> httpx.Response:
        """Execute an HTTP request with retry/backoff on allowed retryable statuses (P9/N3)."""
        attempts = (self._max_http_retries + 1) if allow_retry else 1
        allowed_statuses = retry_statuses if retry_statuses is not None else HTTP_RETRY_STATUSES
        headers = self._headers()
        if extra_headers:
            headers.update(extra_headers)
        req_timeout = (
            request_timeout_s if request_timeout_s is not None else httpx.USE_CLIENT_DEFAULT
        )
        last_err: OpenWatchError | None = None
        for attempt in range(attempts):
            try:
                resp = await self._http.request(
                    method,
                    url,
                    json=dict(json_body) if json_body is not None else None,
                    headers=headers,
                    timeout=req_timeout,
                )
            except httpx.HTTPError as exc:
                last_err = OpenWatchError(str(exc), code="transport", retryable=True)
                if allow_retry and retry_transport_errors and attempt + 1 < attempts:
                    await asyncio.sleep(min(0.1 * (2**attempt), 2.0))
                    continue
                raise last_err from exc

            if resp.status_code < 400 or (ignore_404 and resp.status_code == 404):
                return resp

            retry_after = _parse_retry_after(resp.headers)
            err = _error_from_http(resp.status_code, resp.text, retry_after=retry_after)
            if allow_retry and resp.status_code in allowed_statuses and attempt + 1 < attempts:
                delay = (
                    min(retry_after, 5.0)
                    if retry_after is not None
                    else min(0.1 * (2**attempt), 2.0)
                )
                await asyncio.sleep(delay)
                continue
            raise err
        assert last_err is not None
        raise last_err

    async def create_stream(
        self,
        config: Mapping[str, Any] | None = None,
        *,
        questions: Sequence[Mapping[str, Any]] | None = None,
        model: str = DEFAULT_MODEL,
        fps: int = 5,
        res: int = 640,
        answers_per_s: Mapping[str, int] | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """``POST /v1/streams`` — create a v2 stream and obtain its WebSocket URL and token."""
        self._require_open()
        payload = _build_stream_config(
            config,
            questions=questions,
            model=model,
            fps=fps,
            res=res,
            answers_per_s=answers_per_s,
            metadata=metadata,
        )
        return await self._post_stream(payload)

    async def _post_stream(self, payload: dict[str, Any]) -> dict[str, Any]:
        # N3: attach UUID4 Idempotency-Key and only retry HTTP 429/503 (never 500/502/504/timeout).
        resp = await self._request_with_retry(
            "POST",
            f"{self.base_url}/v1/streams",
            json_body=payload,
            extra_headers={"Idempotency-Key": str(uuid.uuid4())},
            retry_statuses=POST_CREATE_RETRY_STATUSES,
            retry_transport_errors=False,
        )
        try:
            data = resp.json()
        except ValueError as exc:
            raise OpenWatchError(f"invalid create_stream JSON: {exc}", code="transport") from exc
        if not isinstance(data, dict):
            raise OpenWatchError("invalid create_stream response payload", code="transport")
        return dict(cast("dict[str, Any]", data))

    async def get_stream(self, stream_id: str) -> dict[str, Any]:
        """``GET /v1/streams/{id}`` — inspect stream status, seq counters, and delay."""
        self._require_open()
        resp = await self._request_with_retry("GET", f"{self.base_url}/v1/streams/{stream_id}")
        try:
            data = resp.json()
        except ValueError as exc:
            raise OpenWatchError(f"invalid get_stream JSON: {exc}", code="transport") from exc
        if not isinstance(data, dict):
            raise OpenWatchError("invalid get_stream response payload", code="transport")
        return dict(cast("dict[str, Any]", data))

    async def delete_stream(self, stream_id: str) -> None:
        """``DELETE /v1/streams/{id}`` — end the stream (404 is treated as already deleted)."""
        self._require_open()
        await self._request_with_retry(
            "DELETE",
            f"{self.base_url}/v1/streams/{stream_id}",
            ignore_404=True,
        )

    async def delete_stream_best_effort(self, stream_id: str) -> None:
        """Single best-effort DELETE with short timeout (<= 5s, no retries), even after aclose()."""
        short_timeout = min(self._timeout, END_DRAIN_TIMEOUT_S)
        if not self._closed:
            await self._request_with_retry(
                "DELETE",
                f"{self.base_url}/v1/streams/{stream_id}",
                ignore_404=True,
                allow_retry=False,
                request_timeout_s=short_timeout,
            )
            return
        async with httpx.AsyncClient(timeout=short_timeout) as fallback:
            resp = await fallback.delete(
                f"{self.base_url}/v1/streams/{stream_id}",
                headers=self._headers(),
            )
            if resp.status_code >= 400 and resp.status_code != 404:
                raise _error_from_http(resp.status_code, resp.text)

    async def connect(
        self,
        config: Mapping[str, Any] | None = None,
        *,
        questions: Sequence[Mapping[str, Any]] | None = None,
        filters: Mapping[str, Mapping[str, Any]] | None = None,
        model: str = DEFAULT_MODEL,
        fps: int = 5,
        res: int = 640,
        answers_per_s: Mapping[str, int] | None = None,
        metadata: Mapping[str, Any] | None = None,
        verifier_context: VerifierContext | None = None,
        max_fps: float | None = None,
        max_buffer_bytes: int = DEFAULT_MAX_BUFFER_BYTES,
        max_buffer_frames: int = DEFAULT_MAX_BUFFER_FRAMES,
        ack_interval_s: float = ACK_INTERVAL_S,
        ws_connect_timeout_s: float | None = None,
    ) -> Stream:
        """Create a stream and wait for its initial WebSocket acknowledgement."""
        self._require_open()
        payload = _build_stream_config(
            config,
            questions=questions,
            model=model,
            fps=fps,
            res=res,
            answers_per_s=answers_per_s,
            metadata=metadata,
        )
        engine = FilterEngine(payload["questions"], filters)
        created = await self._post_stream(payload)
        stream_id = str(created["id"])
        attach_url = _build_ws_attach_url(str(created["ws_url"]), str(created["token"]), 0)
        connect_timeout = (
            max(0.05, float(ws_connect_timeout_s))
            if ws_connect_timeout_s is not None
            else self._ws_connect_timeout_s
        )
        ws: WebSocketConnection | None = None
        try:
            ws = await asyncio.wait_for(
                self._ws_connect(attach_url, {}, []),
                timeout=connect_timeout,
            )
            # P5: wait for ws_initial_ack before transitioning connecting -> open.
            ack_deadline = time.monotonic() + connect_timeout
            while True:
                remaining_init = ack_deadline - time.monotonic()
                if remaining_init <= 0.0:
                    raise TimeoutError("timed out waiting for initial ack")
                raw_init = await asyncio.wait_for(ws.recv(), timeout=remaining_init)
                msg_type, init_msg = _validate_server_message(raw_init, engine.question_kinds)
                if msg_type == "ignored":
                    continue
                if msg_type == "ended":
                    raise OpenWatchError("stream ended before initial ack", code="closed")
                if msg_type != "ack":
                    raise OpenWatchError(
                        f"expected initial 'ack' message from server, got {msg_type!r}",
                        code="protocol_error",
                    )
                initial_ack_seq = int(init_msg["seq"])
                break
        except WebSocketClosed as closed:
            if ws is not None:
                with contextlib.suppress(Exception):
                    await ws.close()
            with contextlib.suppress(Exception):
                await self.delete_stream_best_effort(stream_id)
            disp = classify_close_code(closed.code)
            msg = closed.reason or f"WebSocket closed with code {closed.code}"
            raise OpenWatchError(
                msg,
                code=disp.error_code,
                status=closed.http_status,
                retryable=disp.retryable,
            ) from closed
        except OpenWatchError:
            if ws is not None:
                with contextlib.suppress(Exception):
                    await ws.close()
            with contextlib.suppress(Exception):
                await self.delete_stream_best_effort(stream_id)
            raise
        except Exception as exc:
            if ws is not None:
                with contextlib.suppress(Exception):
                    await ws.close()
            with contextlib.suppress(Exception):
                await self.delete_stream_best_effort(stream_id)
            raise OpenWatchError(
                f"WebSocket connect failed: {exc}",
                code="transport",
                retryable=True,
            ) from exc

        replay = ReplayBuffer(max_bytes=max_buffer_bytes, max_frames=max_buffer_frames)
        replay.apply_server_ack(initial_ack_seq)
        created.setdefault("model", payload["model"])
        stream = Stream(
            client=self,
            ws=ws,
            created=created,
            fps=fps,
            engine=engine,
            verifier_context=verifier_context,
            replay=replay,
            ws_connect=self._ws_connect,
            ack_interval_s=ack_interval_s,
            ws_connect_timeout_s=connect_timeout,
        )
        if max_fps is not None:
            stream.set_max_fps(max_fps)
        return stream

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> OpenWatch:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()


# ---------------------------------------------------------------------------
# Media capture / VP9 encoding helpers (GStreamer primary, FFmpeg fallback)
# ---------------------------------------------------------------------------


def parse_ivf_frames(ivf_bytes: bytes) -> list[bytes]:
    """Extract raw VP9 frame payloads from an IVF byte stream (FFmpeg ``-f ivf``)."""
    if len(ivf_bytes) < 32 or ivf_bytes[:4] != b"DKIF":
        raise OpenWatchError("invalid IVF container header", code="invalid_vp9")
    pos = 32
    frames: list[bytes] = []
    while pos + 12 <= len(ivf_bytes):
        (frame_size,) = struct.unpack("<I", ivf_bytes[pos : pos + 4])
        pos += 12
        if pos + frame_size > len(ivf_bytes):
            break
        frames.append(ivf_bytes[pos : pos + frame_size])
        pos += frame_size
    return frames


def parse_gdp_frames(gdp_bytes: bytes) -> list[bytes]:
    """Extract raw VP9 frame payloads from a GStreamer Data Protocol (``gdppay``) byte stream."""
    pos = 0
    frames: list[bytes] = []
    total_len = len(gdp_bytes)
    while pos + GDP_HEADER_BYTES <= total_len:
        payload_type = struct.unpack(">H", gdp_bytes[pos + 4 : pos + 6])[0]
        payload_len = struct.unpack(">I", gdp_bytes[pos + 6 : pos + 10])[0]
        end = pos + GDP_HEADER_BYTES + payload_len
        if end > total_len:
            break
        if payload_type == GDP_PAYLOAD_BUFFER and payload_len > 0:
            frames.append(gdp_bytes[pos + GDP_HEADER_BYTES : end])
        pos = end
    return frames


def build_gstreamer_vp9_args(
    source: str,
    *,
    fps: int = 5,
    res: int = 640,
    keyint: int | None = None,
) -> list[str]:
    """Legacy GDP diagnostic arguments. Vp9Source uses the native GStreamer API worker."""
    gop = keyint if keyint is not None else max(1, fps * 2)
    if source.startswith("rtsp://"):
        src_part = [
            "rtspsrc",
            f"location={source}",
            "protocols=tcp",
            "latency=100",
            "!",
            "decodebin",
        ]
    elif source == "videotestsrc":
        src_part = ["videotestsrc", "num-buffers=15"]
    else:
        src_part = ["filesrc", f"location={source}", "!", "decodebin"]
    return [
        "-q",
        *src_part,
        "!",
        "videorate",
        "!",
        f"video/x-raw,framerate={fps}/1",
        "!",
        "videoconvert",
        "!",
        "videoscale",
        "!",
        f"video/x-raw,width={res}",
        "!",
        "vp9enc",
        "deadline=1",
        "cpu-used=8",
        f"keyframe-max-dist={gop}",
        "!",
        "gdppay",
        "!",
        "fdsink",
        "fd=1",
    ]


class Vp9Source:
    """Read raw VP9 from a file or RTSP. Use aclosing(frames()) when breaking early.

    The optional openwatch-gst-vp9 worker calls GStreamer directly. Auto may try
    FFmpeg only before yielding a frame. Restarting later would replay the input.
    """

    def __init__(
        self,
        source: str,
        *,
        fps: int = 5,
        res: int = 640,
        keyint: int | None = None,
        backend: EncoderBackend = "auto",
        gst_bin: str = "openwatch-gst-vp9",
        ffmpeg_bin: str = "ffmpeg",
    ) -> None:
        if not source or "\0" in source or backend not in ("auto", "gstreamer", "ffmpeg"):
            raise ValueError("invalid video source or backend")
        if not 1 <= fps <= 240 or not 64 <= res <= 8192:
            raise ValueError("fps must be 1..240 and res must be 64..8192")
        self.source = source
        self.fps = fps
        self.res = res
        self.keyint = keyint if keyint is not None else fps * 2
        if not 1 <= self.keyint <= 65535:
            raise ValueError("keyint must be 1..65535")
        if gst_bin == "openwatch-gst-vp9":
            override = os.getenv("OPENWATCH_MEDIA_BIN")
            if override:
                gst_bin = override
            elif (spec := find_spec("openwatch_media")) and spec.origin:
                exe = "openwatch-gst-vp9.exe" if os.name == "nt" else "openwatch-gst-vp9"
                gst_bin = str(Path(spec.origin).parent / "bin" / exe)
        self._gst_bin = gst_bin
        self._ffmpeg_bin = ffmpeg_bin
        self._mode: EncoderBackend = backend
        self.backend: Literal["gstreamer", "ffmpeg"] = (
            "ffmpeg" if backend == "ffmpeg" else "gstreamer"
        )

    def _command(self) -> list[str]:
        if self.backend == "gstreamer":
            return [self._gst_bin, str(self.fps), str(self.res), str(self.keyint), self.source]
        source = (
            ["-rtsp_transport", "tcp", "-timeout", "15000000", "-i", self.source]
            if self.source.startswith(("rtsp://", "rtsps://"))
            else ["-i", "file:" + self.source]
        )
        scale = (
            f"fps={self.fps},scale='min({self.res},iw)':'min({self.res},ih)'"
            ":force_original_aspect_ratio=decrease:force_divisible_by=2"
        )
        return [
            self._ffmpeg_bin,
            "-nostdin",
            "-v",
            "error",
            *source,
            "-an",
            "-vf",
            scale,
            "-pix_fmt",
            "yuv420p",
            "-c:v",
            "libvpx-vp9",
            "-g",
            str(self.keyint),
            "-deadline",
            "realtime",
            "-cpu-used",
            "8",
            "-lag-in-frames",
            "0",
            "-auto-alt-ref",
            "0",
            "-flush_packets",
            "1",
            "-f",
            "ivf",
            "pipe:1",
        ]

    async def frames(self) -> AsyncGenerator[bytes]:
        """Yield complete frames in order. Explicit backend selections never fall back."""
        emitted = False
        modes: tuple[Literal["gstreamer", "ffmpeg"], ...] = (
            ("gstreamer", "ffmpeg") if self._mode == "auto" else (self._mode,)
        )
        for mode in modes:
            self.backend = mode
            try:
                async with contextlib.aclosing(self._capture()) as frames:
                    async for frame in frames:
                        emitted = True
                        yield frame
                return
            except (OSError, TimeoutError, asyncio.IncompleteReadError, OpenWatchError) as exc:
                if emitted or mode == modes[-1]:
                    raise OpenWatchError(
                        f"{mode} capture failed. Check the input, decoder and VP9 encoder.",
                        code="encode_failed",
                    ) from exc

    async def _capture(self) -> AsyncGenerator[bytes]:
        proc = await asyncio.create_subprocess_exec(
            *self._command(),
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        assert proc.stdout is not None
        reader = proc.stdout
        first = True
        try:
            header = await asyncio.wait_for(reader.readexactly(32), 20)
            if header[:12] != b"DKIF\x00\x00\x20\x00VP90":
                raise OpenWatchError("invalid VP9 IVF header", code="invalid_vp9")
            while True:
                async with asyncio.timeout(20):
                    start = await reader.read(1)
                    if not start:
                        if await proc.wait() != 0 or first:
                            raise OpenWatchError("unexpected encoder exit", code="encode_failed")
                        return
                    packet = start + await reader.readexactly(11)
                    size = int.from_bytes(packet[:4], "little")
                    if not 0 < size <= MAX_VP9_FRAME_BYTES:
                        raise OpenWatchError("invalid IVF frame size", code="invalid_vp9")
                    frame = await reader.readexactly(size)
                if not parse_vp9_header(frame).is_keyframe and first:
                    raise OpenWatchError("expected initial VP9 keyframe", code="invalid_vp9")
                first = False
                yield frame
        finally:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
                # A paused StreamReader with unread data can otherwise block wait().
                while await reader.read(65536):
                    pass
            await proc.wait()


# Compatibility with the original public name. gst_bin now points at the native worker.
GStreamerVp9Source = Vp9Source


def encode_video_to_vp9_frames(
    source_args: list[str],
    *,
    fps: int = 5,
    res: int = 640,
    keyint: int | None = None,
    ffmpeg_bin: str = "ffmpeg",
) -> list[bytes]:
    """Run local FFmpeg ``libvpx-vp9`` to produce raw VP9 frames with a 2s keyframe cadence."""
    gop = keyint if keyint is not None else max(1, fps * 2)
    cmd = [
        ffmpeg_bin,
        "-hide_banner",
        "-loglevel",
        "error",
        *source_args,
        "-vf",
        f"fps={fps},scale='if(gte(iw,ih),min({res},iw),-2)':'if(lt(iw,ih),min({res},ih),-2)'",
        "-c:v",
        "libvpx-vp9",
        "-g",
        str(gop),
        "-keyint_min",
        str(gop),
        "-deadline",
        "realtime",
        "-cpu-used",
        "8",
        "-f",
        "ivf",
        "-",
    ]
    proc = subprocess.run(cmd, capture_output=True, check=False)
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace").strip()
        raise OpenWatchError(f"ffmpeg libvpx-vp9 failed: {err}", code="encode_failed")
    return parse_ivf_frames(proc.stdout)
