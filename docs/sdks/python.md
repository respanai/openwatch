# OpenWatch for Python

Use Python 3.11–3.14. Set `RESPAN_API_KEY` on the server.

```sh
python -m pip install "openwatch==0.1.0a12"
```

## Watch a video

Save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4`. The SDK uploads the original file and yields the elapsed time in seconds and answers for each processed frame.

```python
from openwatch import OpenWatch

with OpenWatch() as client:
    for result in client.watch("wildlife.mp4", "Is an animal visible?"):
        print(result.t, result.answers)
```

A string asks a yes/no question. For several questions, pass a list of dictionaries with distinct IDs. Here the two counts come from each frame of `wildlife.mp4`. The `question` field tells you which count is which.

```python
from openwatch import OpenWatch

questions = [
    {"id": "people", "text": "How many people are visible?", "type": "count"},
    {"id": "cars", "text": "How many cars are visible?", "type": "count"},
]

with OpenWatch() as client:
    for result in client.watch("wildlife.mp4", questions):
        for answer in result.answers:
            print(result.t, answer["question"], answer["value"]["count"])
```

For type hints, you can also import `Question` from `openwatch` and use `Question.count("How many people are visible?", id="people")`. The six helpers are `yes_no`, `count`, `moment`, `choice`, `points` and `boxes`.

Unnamed questions get `q1`, `q2` and so on, skipping IDs you supply. Use `heatmap=True` to request heatmaps for points or boxes. Each `FrameResult` still supports `result["t"]`, `result["answers"]` and JSON serialization. If you stop early, the `with` block closes the watch. Use `contextlib.closing` on an individual watch if the client stays open.

## Async applications

```python
import asyncio
from openwatch import AsyncOpenWatch

async def main():
    async with AsyncOpenWatch() as client:
        async for result in client.watch("wildlife.mp4", "Is an animal visible?"):
            print(result.t, result.answers)

asyncio.run(main())
```

Existing `async with OpenWatch()` code still works. Choose either `for` or `async for` for each watch. Use the async API for `connect()` and manual frame delivery.

For a local file or RTSP camera, pass `encode_locally=True` to sample and encode VP9 locally. Compressed live forwarding requires a gateway that confirms the input encoding.

## Sending a snapshot

Pass `"door.jpg"` to `watch()` to ask the same questions about a photo. If you already have a capture loop, use `connect()` and send each image yourself. This example reads `door.jpg` from the working directory.

```python
import asyncio
from pathlib import Path
from openwatch import AsyncOpenWatch

async def main():
    questions = [{"id": "door", "text": "Is the door open?", "type": "yes_no"}]
    async with AsyncOpenWatch() as client, await client.connect(questions=questions) as stream:
        await stream.send_image(Path("door.jpg").read_bytes())
        print(await stream.receive(wait_s=15))

asyncio.run(main())
```

`await stream.send_vp9(packet, t_ms=731)` sends one raw VP9 frame. `async for result in stream.results()` consumes responses continuously. The default stream returns raw results only. To read changes with `stream.events()`, include the question ID in `filters` when connecting. Set `OpenWatch(base_url=...)` to override the environment.

The API root defaults to `https://gateway.respan.ai`. Set `OPENWATCH_BASE_URL` to use another gateway. Omit `/v1` from the base URL.

See [local VP9 capture](../guides/vp9-source.md), [filters](../concepts/filters.md) and the [migration guide](../quickstart.md#upgrading-to-alpha12).
