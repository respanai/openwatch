from __future__ import annotations

from collections.abc import AsyncIterator, Iterator

import pytest

from fakes.span03 import API_KEY, FakeSpan03
from openwatch.client import AsyncSpan03, Span03, Wait


@pytest.fixture
def fake() -> FakeSpan03:
    return FakeSpan03()


@pytest.fixture
def waits() -> list[Wait]:
    return []


@pytest.fixture
def sleeps() -> list[float]:
    return []


@pytest.fixture
def sync_client(fake: FakeSpan03, waits: list[Wait], sleeps: list[float]) -> Iterator[Span03]:
    client = Span03(API_KEY, http_client=fake.sync_client(), on_wait=waits.append)
    client._sleep = sleeps.append
    yield client
    client.close()


@pytest.fixture
async def async_client(
    fake: FakeSpan03, waits: list[Wait], sleeps: list[float]
) -> AsyncIterator[AsyncSpan03]:
    client = AsyncSpan03(API_KEY, http_client=fake.async_client(), on_wait=waits.append)

    async def no_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    client._sleep = no_sleep
    yield client
    await client.aclose()
