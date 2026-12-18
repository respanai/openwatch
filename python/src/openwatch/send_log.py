"""Track one input sequence per stream, including reconnect replay timestamps."""

import time

from .errors import OpenWatchError
from .vp9 import DEFAULT_MAX_BUFFER_FRAMES, ReplayBuffer, pack_frame


class SendLog:
    def __init__(self, replay: ReplayBuffer) -> None:
        self.replay = replay
        self._next_image_seq = 0
        self._started_ns = time.monotonic_ns()
        self._last_ms = -1
        self._timestamps: dict[int, int] = {}

    def elapsed_ms(self) -> int:
        return (time.monotonic_ns() - self._started_ns) // 1_000_000

    def _record_time(self, seq: int, t_ms: int) -> None:
        self._last_ms = t_ms
        self._timestamps[seq] = t_ms
        self._timestamps.pop(seq - DEFAULT_MAX_BUFFER_FRAMES, None)

    def vp9(self, vp9_bytes: bytes, t_ms: int | None) -> tuple[int, bytes]:
        if self._next_image_seq:
            raise OpenWatchError("cannot mix images and VP9 on one stream", code="invalid_config")
        if t_ms is None:
            t_ms = max(self._last_ms + 1, self.elapsed_ms())
        if type(t_ms) is not int or not self._last_ms < t_ms < 1 << 64:
            raise OpenWatchError(
                "t_ms must strictly increase and fit in uint64", code="invalid_config"
            )
        seq = self.replay.push(vp9_bytes, t_ms)
        self._record_time(seq, t_ms)
        encoded = pack_frame(seq, vp9_bytes, t_ms)
        return seq, encoded

    def image(self) -> int:
        if not self._next_image_seq and self._timestamps:
            raise OpenWatchError("cannot mix images and VP9 on one stream", code="invalid_config")
        seq = self._next_image_seq
        self._next_image_seq += 1
        self._record_time(seq, self.elapsed_ms())
        return seq

    def result_time(self, seq: int) -> float:
        return self._timestamps.get(seq, self.elapsed_ms()) / 1000
