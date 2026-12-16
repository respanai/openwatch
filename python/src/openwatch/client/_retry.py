"""Retry decisions shared by the async and sync clients.

The policy is pure: given what went wrong, it returns how long to wait or
re-raises. The clients only sleep and resend.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal, TypeAlias

import httpx

from .errors import (
    EngineStartingError,
    ModelBusyError,
    ServerError,
    Span03Error,
    TooManyStreamsError,
    TransportError,
)

__all__ = ["RetryPolicy", "Wait", "WaitHook", "WaitReason"]

WaitReason: TypeAlias = Literal[
    "engine_starting", "no_free_slot", "model_busy", "transport", "server"
]


@dataclass(frozen=True, slots=True)
class Wait:
    """A pause before a retry, reported to ``on_wait`` hooks."""

    reason: WaitReason
    seconds: float
    error: Exception | None = None


WaitHook: TypeAlias = Callable[[Wait], None]


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """When to retry.

    * ``503 engine_starting`` (GPU cold start, 1 to 4 minutes): wait ``retry_after``
      and retry until ``cold_start_timeout``.
    * ``429`` on stream open (no free slot): wait and retry until ``busy_timeout``.
    * Transport errors: retried for idempotent requests. A frame upload is retried
      only if the request never reached the server, so a frame is never sent twice.
    * ``502``/``504``: retried for idempotent requests.
    """

    cold_start_timeout: float = 300.0
    busy_timeout: float = 300.0
    max_retries: int = 4
    backoff_base: float = 0.5
    backoff_max: float = 30.0

    def backoff(self, attempt: int) -> float:
        delay = min(self.backoff_max, self.backoff_base * 2 ** (attempt - 1))
        return delay * (0.8 + 0.4 * random.random())


class RetryState:
    """Per-request retry bookkeeping."""

    def __init__(
        self,
        policy: RetryPolicy,
        *,
        idempotent: bool,
        retry_busy: bool,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._policy = policy
        self._idempotent = idempotent
        self._retry_busy = retry_busy
        self._clock = clock
        self._attempts = 0
        self._cold_deadline: float | None = None
        self._busy_deadline: float | None = None

    def on_transport_error(self, exc: httpx.TransportError, what: str) -> Wait:
        never_sent = isinstance(exc, httpx.ConnectError | httpx.ConnectTimeout)
        self._attempts += 1
        if self._attempts > self._policy.max_retries or not (self._idempotent or never_sent):
            raise TransportError(f"{what}: {exc!r}") from exc
        return Wait("transport", self._policy.backoff(self._attempts), None)

    def on_error(self, err: Span03Error) -> Wait:
        """Return the wait before retrying, or raise ``err``."""
        now = self._clock()
        if isinstance(err, EngineStartingError):
            if self._cold_deadline is None:
                self._cold_deadline = now + self._policy.cold_start_timeout
            if now >= self._cold_deadline:
                raise err
            wait = min(err.retry_after or 15.0, max(self._cold_deadline - now, 1.0))
            return Wait("engine_starting", wait, err)
        if isinstance(err, TooManyStreamsError | ModelBusyError) and self._retry_busy:
            if self._busy_deadline is None:
                self._busy_deadline = now + self._policy.busy_timeout
            if now >= self._busy_deadline:
                raise err
            wait = min(err.retry_after or 10.0, max(self._busy_deadline - now, 1.0))
            reason: WaitReason = "model_busy" if isinstance(err, ModelBusyError) else "no_free_slot"
            return Wait(reason, wait, err)
        if isinstance(err, ServerError) and err.status in (502, 504) and self._idempotent:
            self._attempts += 1
            if self._attempts > self._policy.max_retries:
                raise err
            return Wait("server", self._policy.backoff(self._attempts), err)
        raise err
