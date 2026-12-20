"""Video capture and lifetime of a single watch iterator."""

from __future__ import annotations

import asyncio
import json
import os
import struct
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import aclosing, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import httpx

from ._inputs import MAX_IMAGE, MAX_UNIT, Unit, bad, inputs
from ._uploads import Results, VideoUpload, invalid
from ._websocket import WebSocketClosed, WebSocketConnector
from .errors import OpenWatchError
from .media import Vp9Source
from .transport import StreamCredentials

if TYPE_CHECKING:
    from .api import OpenWatch


class WatchSession:
    """Let client shutdown interrupt a blocked read without cancelling the caller's task."""

    def __init__(self, results: AsyncGenerator[dict[str, Any]]) -> None:
        self._results = results
        self._pending: asyncio.Future[dict[str, Any] | None] | None = None
        self._closing: asyncio.Task[None] | None = None

    async def read(self) -> dict[str, Any] | None:
        if self._closing is not None:
            return None
        self._pending = asyncio.ensure_future(anext(self._results, None))
        try:
            return await self._pending
        except asyncio.CancelledError:
            caller = asyncio.current_task()
            if self._closing is not None and caller and not caller.cancelling():
                return None
            raise
        finally:
            self._pending = None

    async def aclose(self) -> None:
        if self._closing is None:
            self._closing = asyncio.create_task(self._close())
        await asyncio.shield(self._closing)

    async def _close(self) -> None:
        if self._pending is not None:
            self._pending.cancel()
            await asyncio.gather(self._pending, return_exceptions=True)
        await self._results.aclose()


@dataclass(frozen=True, slots=True)
class WatchGateway:
    upload: VideoUpload
    connector: WebSocketConnector
    cleanup: Callable[[str], Awaitable[None]]


async def _relay(
    client: OpenWatch,
    first: Unit,
    source: AsyncIterator[Unit | bytes | Path],
    config: dict[str, Any],
    results: Results,
    gateway: WatchGateway,
) -> AsyncGenerator[dict[str, Any]]:
    """One outstanding compressed input. Output ACKs have their own cursor."""
    creds = StreamCredentials(await client.create_stream(config))
    ws = None
    try:
        url = (
            creds.attach_url(0).partition("#")[0]
            + f"&encoding={first.encoding}&fps={results.fps}&res={config['res']}"
        )
        async with asyncio.timeout(20):
            ws = await gateway.connector(url)
            kind, ack = results.accept(await ws.recv())
        if (
            kind != "ack"
            or ack.get("seq") != 0
            or ack.get("encoding") != first.encoding
            or type(ack.get("input_next")) is not int
            or ack.get("input_next") != 0
        ):
            raise OpenWatchError(
                "gateway does not accept " + first.encoding, code="unsupported_encoding"
            )
        # One unit in flight. Keep consuming late results even while the
        # camera pauses or the next playlist segment is still downloading.
        index = 0
        sending: asyncio.Future[Unit | bytes | Path | None] | None = (
            asyncio.get_running_loop().create_future()
        )
        sending.set_result(first)
        receiving = asyncio.create_task(ws.recv())
        ending = False
        try:
            while True:
                waiting: set[asyncio.Future[Any]] = {receiving}
                if sending is not None:
                    waiting.add(sending)
                async with asyncio.timeout(30):
                    ready, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
                if receiving in ready:
                    kind, msg = results.accept(receiving.result())
                    if kind == "ended":
                        if not ending:
                            raise invalid("premature end of stream")
                        return
                    if msg.get("type") == "input_ack":
                        if (
                            sending is not None
                            or ending
                            or type(msg.get("next")) is not int
                            or msg.get("next") != index
                        ):
                            raise invalid("invalid input ACK")
                        sending = asyncio.ensure_future(anext(source, None))
                    elif kind == "result":
                        async with asyncio.timeout(30):
                            await ws.send_text(json.dumps({"type": "ack", "seq": results.next}))
                        yield msg
                    receiving = asyncio.create_task(ws.recv())
                if sending is not None and sending in ready:
                    item = sending.result()
                    sending = None
                    async with asyncio.timeout(30):
                        if item is None:
                            ending = True
                            await ws.send_text('{"type":"end"}')
                        else:
                            if (
                                not isinstance(item, Unit)
                                or item.encoding != first.encoding
                                or not 0 < len(item.data) <= MAX_UNIT
                            ):
                                raise bad("invalid or changing stream format")
                            await ws.send_bytes(
                                struct.pack(">QQB", index, item.timestamp, item.flags) + item.data
                            )
                            index += 1
        finally:
            tasks: list[asyncio.Future[Any]] = [receiving]
            if sending is not None:
                tasks.append(sending)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        if ws is not None:
            with suppress(Exception):
                async with asyncio.timeout(2):
                    await ws.close()
        with suppress(Exception):
            await gateway.cleanup(creds["id"])


async def _send(
    client: OpenWatch,
    config: dict[str, Any],
    frames: AsyncIterator[bytes | Unit | Path],
    first: bytes,
    *,
    video_fps: int | None = None,
    live: bool = False,
) -> AsyncGenerator[dict[str, Any]]:
    async with await client.connect(config) as stream:
        frame: bytes | Unit | Path | None = first
        index = 0
        while frame is not None:
            if not isinstance(frame, bytes):
                raise bad("input changed format")
            if video_fps is not None:
                await stream.send_vp9(frame, t_ms=None if live else index * 1000 // video_fps)
            else:
                if len(frame) > MAX_IMAGE:
                    raise bad("image exceeds 4 MiB")
                await stream.send_image(frame)
            async with asyncio.timeout(30):
                while True:
                    try:
                        result = await stream.receive(wait_s=0.5)
                        break
                    except TimeoutError:
                        if stream.dropped_frames:
                            raise invalid("image dropped") from None
            if result is None:
                raise invalid("stream ended before the last result")
            yield result
            index += 1
            frame = await anext(frames, None)


async def watch_video(
    client: OpenWatch,
    source: Any,
    config: dict[str, Any],
    fps: int,
    local: bool,
    gateway: WatchGateway,
) -> AsyncGenerator[dict[str, Any]]:
    if type(fps) is not int or not 1 <= fps <= 240 or type(local) is not bool:
        raise bad("fps must be 1..240 and encode_locally must be a boolean")
    results = Results(config, fps)
    try:
        if local:
            if not isinstance(source, (str, os.PathLike)):
                raise bad("expected video path or RTSP URL")
            path = os.fspath(cast(str | os.PathLike[str], source))
            live = path.startswith(("rtsp://", "rtsps://"))
            if not live and "://" in path:
                raise bad("local encoding requires a file or RTSP URL")
            capture = Vp9Source(path, fps=fps, res=config["res"])
            async with aclosing(capture.frames()) as frames:
                start = await anext(frames, None)
                if start is None:
                    raise bad("empty video")
                async with aclosing(
                    _send(client, config, frames, start, video_fps=fps, live=live)
                ) as local_rows:
                    async for row in local_rows:
                        yield row
            return
        async with aclosing(inputs(source)) as items:
            first = await anext(items, None)
            if first is None:
                return
            if isinstance(first, Path):
                rows = gateway.upload.run(first, config, results)
            elif isinstance(first, Unit):
                rows = _relay(client, first, items, config, results, gateway)
            else:
                rows = _send(client, config, items, first)
            async with aclosing(rows):
                async for row in rows:
                    yield row
    except (
        OSError,
        httpx.HTTPError,
        httpx.InvalidURL,
        WebSocketClosed,
        asyncio.IncompleteReadError,
    ) as exc:
        failure = OpenWatchError(f"watch transport failed ({type(exc).__name__})", code="transport")
    else:
        return
    raise failure
