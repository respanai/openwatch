import pytest
from respan.span03.api import AsyncSpan, Span
from respan.span03.errors import SpanError
from respan.span03.stream import Stream as RespanStream

from openwatch import AsyncOpenWatch, OpenWatch, OpenWatchError, Stream


def test_client_and_error_compatibility() -> None:
    assert issubclass(OpenWatch, AsyncOpenWatch)
    assert OpenWatch.watch is Span.watch
    assert AsyncOpenWatch.watch is AsyncSpan.watch
    assert OpenWatchError is SpanError
    assert Stream is RespanStream


async def test_openwatch_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RESPAN_GATEWAY_URL", "https://respan.invalid")
    monkeypatch.setenv("OPENWATCH_BASE_URL", " https://watch.invalid/proxy/ ")
    monkeypatch.delenv("RESPAN_API_KEY", raising=False)
    monkeypatch.setenv("OPENWATCH_API_KEY", "watch")
    monkeypatch.setenv("SPAN03_API_KEY", "fallback")
    async with AsyncOpenWatch() as client:
        assert client.base_url == "https://watch.invalid/proxy"
        assert client._api_key == "watch"
    async with OpenWatch("explicit", base_url="https://explicit.invalid") as sync:
        assert sync.base_url == "https://explicit.invalid"
        assert sync._api_key == "explicit"
    monkeypatch.delenv("OPENWATCH_BASE_URL")
    async with AsyncOpenWatch() as default:
        assert default.base_url == "https://gateway.respan.ai"
    with pytest.raises(OpenWatchError, match="authenticating proxy"):
        AsyncOpenWatch("")
