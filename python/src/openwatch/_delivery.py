import asyncio
from collections import deque
from collections.abc import Iterable
from typing import Generic, TypeVar

from .errors import OpenWatchError

_T = TypeVar("_T")


class DeliveryQueue(Generic[_T]):
    """Bound the live backlog and drain final events before surfacing terminal errors."""

    def __init__(self, capacity: int) -> None:
        self.maxsize = capacity
        self._items: deque[_T] = deque()
        self._ready = asyncio.Event()
        self._closed = False
        self._error: OpenWatchError | None = None

    def qsize(self) -> int:
        return len(self._items)

    def push(self, item: _T) -> None:
        if self._closed:
            return
        if len(self._items) == self.maxsize:
            self._items.popleft()
        self._items.append(item)
        self._ready.set()

    def close(self, error: OpenWatchError | None, final: Iterable[_T] = ()) -> None:
        if self._closed:
            return
        # Final events are bounded by the active signals. Keep the live backlog intact.
        self._items.extend(final)
        self._closed = True
        self._error = error
        self._ready.set()

    async def receive(self, wait_s: float | None) -> _T | None:
        if not self._items and not self._closed and wait_s == 0:
            raise TimeoutError("receive timed out")
        async with asyncio.timeout(wait_s):
            while not self._items and not self._closed:
                self._ready.clear()
                await self._ready.wait()
        if self._items:
            return self._items.popleft()
        if self._error is not None:
            raise self._error
        return None
