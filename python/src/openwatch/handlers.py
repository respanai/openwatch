"""SessionEvent handlers: sync or async functions routed by event type.

Async handlers run as their own tasks, so slow async I/O (an LLM call, a webhook)
never holds up the frame loop. Plain synchronous ``def`` functions run inline on
the event loop (keep them fast, or use ``async def`` / ``asyncio.to_thread`` for
blocking I/O). A handler that raises is reported as a
:class:`~openwatch.events.HandlerFailed` event and the session continues.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from typing import Any, Literal, TypeAlias

from .events import CustomEvent, HandlerFailed, SessionEvent
from .signals import EventSelector

__all__ = ["Handler", "HandlerMode", "HandlerRegistry", "Target"]

log = logging.getLogger("openwatch")

HandlerMode: TypeAlias = Literal["parallel", "serial", "skip_if_busy"]
HandlerFn: TypeAlias = Callable[[Any], object] | Callable[[Any], Awaitable[object]]
Target: TypeAlias = "EventSelector[Any] | type[SessionEvent] | str"


def _matches(target: Target, event: SessionEvent) -> bool:
    if isinstance(target, EventSelector):
        return target.matches(event)
    if isinstance(target, str):
        return isinstance(event, CustomEvent) and event.name == target
    return isinstance(event, target)


@dataclass
class Handler:
    """A registered handler.

    ``mode`` decides what happens when events arrive faster than it finishes:
    ``"parallel"`` runs every call concurrently, ``"serial"`` queues calls and
    runs them one at a time, ``"skip_if_busy"`` drops events while it runs.
    """

    fn: HandlerFn
    targets: tuple[Target, ...]
    mode: HandlerMode = "parallel"
    name: str = ""
    busy: bool = field(default=False, init=False)
    warned_slow: bool = field(default=False, init=False)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock, init=False)

    def matches(self, event: SessionEvent) -> bool:
        return any(_matches(target, event) for target in self.targets)


class HandlerRegistry:
    """Matches events to handlers and runs them as tracked tasks."""

    def __init__(self, report: Callable[[SessionEvent], None]) -> None:
        self._handlers: list[Handler] = []
        self._tasks: set[asyncio.Task[None]] = set()
        self._report = report

    def add(self, fn: HandlerFn, targets: tuple[Target, ...], mode: HandlerMode) -> Handler:
        if not targets:
            raise ValueError("on() needs at least one event selector, event type or name")
        if not callable(fn):
            raise TypeError(f"handler {fn!r} must be callable")
        name = getattr(fn, "__qualname__", repr(fn))
        handler = Handler(fn=fn, targets=targets, mode=mode, name=name)
        self._handlers.append(handler)
        return handler

    def __call__(self, event: SessionEvent) -> None:
        """SessionEvent-hub listener: start every matching handler."""
        if isinstance(event, HandlerFailed):
            return
        for handler in self._handlers:
            if not handler.matches(event):
                continue
            if handler.mode == "skip_if_busy":
                if handler.busy:
                    continue
                handler.busy = True
            self.spawn(self._run(handler, event), name=f"handler:{handler.name}")

    def spawn(self, coro: Coroutine[Any, Any, None], *, name: str) -> None:
        """Run ``coro`` as a task that :meth:`drain` waits for."""
        task = asyncio.get_running_loop().create_task(coro, name=name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _invoke(self, handler: Handler, event: SessionEvent) -> None:
        started = time.monotonic()
        result = handler.fn(event)
        if inspect.isawaitable(result):
            await result
            return
        elapsed = time.monotonic() - started
        if elapsed > 0.1 and not handler.warned_slow:
            handler.warned_slow = True
            log.warning(
                "sync handler %s blocked the event loop for %.0fms; "
                "use `async def` or `asyncio.to_thread()` for blocking I/O",
                handler.name,
                elapsed * 1000.0,
            )

    async def _run(self, handler: Handler, event: SessionEvent) -> None:
        handler.busy = True
        try:
            if handler.mode == "serial":
                async with handler.lock:
                    await self._invoke(handler, event)
            else:
                await self._invoke(handler, event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("handler %s failed on %s", handler.name, type(event).__name__)
            self._report(HandlerFailed(t=event.t, handler=handler.name, error=exc, trigger=event))
        finally:
            handler.busy = False

    @property
    def pending(self) -> int:
        return len(self._tasks)

    async def drain(self, max_wait: float | None) -> None:
        """Wait for running handlers (including ones they trigger), then cancel stragglers."""
        loop = asyncio.get_running_loop()
        deadline = None if max_wait is None else loop.time() + max_wait
        while self._tasks:
            remaining = None if deadline is None else max(0.0, deadline - loop.time())
            _, pending = await asyncio.wait(set(self._tasks), timeout=remaining)
            if pending and deadline is not None and loop.time() >= deadline:
                log.warning("cancelling %d handlers still running at session end", len(pending))
                for task in pending:
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.gather(*pending, return_exceptions=True)
                return
