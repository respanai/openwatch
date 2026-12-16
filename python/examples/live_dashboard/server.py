"""A live page showing each answered frame together with its answers.

Streams frames from a live camera into ``OpenWatch().live.connect(...)`` and
serves http://localhost:8765 via Server-Sent Events.

    pip install -e ".[examples]"
    RESPAN_API_KEY=... python examples/live_dashboard/server.py
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
from collections import OrderedDict
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from aiohttp import web

from openwatch import LiveStream, OpenWatch, RingBuffer
from openwatch.watches import coerce_watches

FREMONT_ST = "https://wzmedia.dot.ca.gov/D4/W80_at_Fremont_St_Ofr.stream/playlist.m3u8"
PAGE = Path(__file__).with_name("index.html")
KEEP_FRAMES = 8

WATCHES: dict[str, dict[str, Any]] = {
    "vehicles": {"type": "number", "text": "vehicles on the road"},
    "traffic": {
        "type": "choice",
        "text": "how heavy the traffic is",
        "options": ["light", "moderate", "heavy"],
    },
    "stopped": {"type": "yes_no", "text": "a vehicle is stopped on the road or shoulder"},
}


class Page:
    """Keeps the last answered frames and pushes each one's answers to browsers."""

    def __init__(self, camera: str) -> None:
        self.camera = camera
        self.frames: OrderedDict[int, bytes] = OrderedDict()
        self.clients: set[asyncio.Queue[dict[str, Any]]] = set()
        self.state = "idle"
        self.last: dict[str, Any] | None = None
        self.count = 0
        self.watches_api = [w.to_api() for w in coerce_watches(WATCHES)]

    def push(self, payload: dict[str, Any]) -> None:
        for queue in self.clients:
            if queue.full():
                queue.get_nowait()
            queue.put_nowait(payload)

    def on_state(self, state: str) -> None:
        self.state = state
        self.push({"type": "state", "state": self.state})

    def on_result(self, frame_bytes: bytes, t: float, model: str, answers: list[Any]) -> None:
        self.count += 1
        self.frames[self.count] = frame_bytes
        while len(self.frames) > KEEP_FRAMES:
            self.frames.popitem(last=False)
        self.last = {
            "type": "frame",
            "id": self.count,
            "t": t,
            "model": model,
            "answers": [
                {
                    "name": a.name,
                    "type": a.type,
                    "value": a.value,
                    "conf": a.conf,
                    "fired": a.fired,
                }
                for a in answers
            ],
        }
        self.push(self.last)

    def hello(self) -> dict[str, Any]:
        return {
            "type": "hello",
            "camera": self.camera,
            "state": self.state,
            "watches": self.watches_api,
        }


def routes(page: Page) -> web.RouteTableDef:
    r = web.RouteTableDef()

    @r.get("/")
    async def index(request: web.Request) -> web.FileResponse:
        return web.FileResponse(PAGE)

    @r.get("/frames/{id}.jpg")
    async def frame(request: web.Request) -> web.Response:
        data = page.frames.get(int(request.match_info["id"]))
        if data is None:
            raise web.HTTPNotFound()
        return web.Response(body=data, content_type="image/jpeg")

    @r.get("/events")
    async def events(request: web.Request) -> web.StreamResponse:
        response = web.StreamResponse(
            headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache"}
        )
        await response.prepare(request)
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=50)
        page.clients.add(queue)
        if page.last is not None:
            queue.put_nowait(page.last)
        try:
            payload: dict[str, Any] = page.hello()
            while True:
                await response.write(f"data: {json.dumps(payload, default=str)}\n\n".encode())
                payload = await queue.get()
        except (ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            page.clients.discard(queue)
        return response

    return r


def make_app(url: str, client: OpenWatch, minutes: float | None, out: Path) -> web.Application:
    page = Page(url)
    app = web.Application()
    app.add_routes(routes(page))

    async def runner() -> None:
        ring = RingBuffer(seconds=15.0)
        async with client.live.connect(
            watches=WATCHES,
            record=out / "answers.jsonl",
            on_state=lambda s, _p, _r: page.on_state(s.value),
        ) as conn:

            async def consume() -> None:
                async for result in conn:
                    matched = ring.at(result.t)
                    if matched is not None:
                        page.on_result(matched.data, result.t, conn.model, result.answers)

            consumer = asyncio.create_task(consume())
            try:
                async for f in LiveStream(url).frames(fps=5.0):
                    ring.add(f)
                    await conn.send(f)
            finally:
                await conn.close()
                await consumer

    async def lifecycle(app: web.Application) -> AsyncIterator[None]:
        task = asyncio.create_task(runner())
        if minutes:
            asyncio.get_running_loop().call_later(minutes * 60, task.cancel)
        yield
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
        await client.aclose()

    app.cleanup_ctx.append(lifecycle)
    return app


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Live OpenWatch dashboard.")
    parser.add_argument("--url", default=FREMONT_ST, help="HLS or RTSP camera URL")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--key-file", type=Path, help="read the API key from this file")
    parser.add_argument("--minutes", type=float, default=30, help="stop the stream after N minutes")
    parser.add_argument("--out", type=Path, default=Path("runs/dashboard"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    key = args.key_file.read_text().strip() if args.key_file else None
    web.run_app(make_app(args.url, OpenWatch(key), args.minutes, args.out), port=args.port)
