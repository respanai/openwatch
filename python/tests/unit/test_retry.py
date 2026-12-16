from __future__ import annotations

import httpx
import pytest

from openwatch.client import (
    BadRequestError,
    EngineStartingError,
    RetryPolicy,
    ServerError,
    TooManyStreamsError,
    TransportError,
)
from openwatch.client._retry import RetryState


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_cold_start_waits_until_deadline() -> None:
    clock = Clock()
    state = RetryState(
        RetryPolicy(cold_start_timeout=40), idempotent=False, retry_busy=False, clock=clock
    )
    err = EngineStartingError("starting", retry_after=15)
    waits = []
    while True:
        try:
            wait = state.on_error(err)
        except EngineStartingError:
            break
        waits.append(wait.seconds)
        clock.now += wait.seconds
    assert waits == [15, 15, 10]
    assert clock.now == 40


def test_busy_only_retried_when_allowed() -> None:
    err = TooManyStreamsError("full", retry_after=30)
    with pytest.raises(TooManyStreamsError):
        RetryState(RetryPolicy(), idempotent=False, retry_busy=False).on_error(err)
    wait = RetryState(RetryPolicy(), idempotent=False, retry_busy=True).on_error(err)
    assert (wait.reason, wait.seconds) == ("no_free_slot", 30)


def test_frame_upload_not_resent_after_read_timeout() -> None:
    state = RetryState(RetryPolicy(), idempotent=False, retry_busy=False)
    with pytest.raises(TransportError):
        state.on_transport_error(httpx.ReadTimeout("slow"), "POST /frames")


def test_connect_errors_are_safe_to_retry() -> None:
    state = RetryState(RetryPolicy(max_retries=2), idempotent=False, retry_busy=False)
    assert state.on_transport_error(httpx.ConnectError("refused"), "x").reason == "transport"
    state.on_transport_error(httpx.ConnectError("refused"), "x")
    with pytest.raises(TransportError):
        state.on_transport_error(httpx.ConnectError("refused"), "x")


def test_gateway_errors_retried_only_when_idempotent() -> None:
    err = ServerError("bad gateway", status=502)
    assert (
        RetryState(RetryPolicy(), idempotent=True, retry_busy=False).on_error(err).reason
        == "server"
    )
    with pytest.raises(ServerError):
        RetryState(RetryPolicy(), idempotent=False, retry_busy=False).on_error(err)


def test_other_errors_raise() -> None:
    with pytest.raises(BadRequestError):
        RetryState(RetryPolicy(), idempotent=True, retry_busy=True).on_error(BadRequestError("x"))
