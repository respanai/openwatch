# OpenWatch for Python

Use Python 3.11 or newer. Set `RESPAN_API_KEY` on the server.

```sh
python -m pip install "openwatch==0.1.0a9"
```

## Watch a video

Place `wildlife.mp4` in your working directory. `watch()` uploads the original file and returns answers for each processed frame. The time `t` is in seconds.

```python
import asyncio
from openwatch import OpenWatch

questions = [
    {"id": "animals", "text": "How many animals are visible?", "type": "count"},
    {"id": "arrival", "text": "An animal enters the scene", "type": "moment"},
]

async def main():
    async with OpenWatch() as client:
        async for result in client.watch("wildlife.mp4", questions=questions):
            print(result["t"], result["answers"])

asyncio.run(main())
```

For a local file or RTSP camera, pass `encode_locally=True` to `watch()` to sample and encode VP9 locally. Compressed live forwarding requires a gateway that confirms the input encoding.

## Sending a snapshot

Pass `"door.jpg"` to `watch()` to ask the same questions about a photo. If you already have a capture loop, use `connect()` and send each image yourself. This example reads `door.jpg` from the working directory.

```python
import asyncio
from pathlib import Path
from openwatch import OpenWatch

async def main():
    questions = [{"id": "door", "text": "Is the door open?", "type": "yes_no"}]
    async with OpenWatch() as client, await client.connect(questions=questions) as stream:
        await stream.send_image(Path("door.jpg").read_bytes())
        print(await stream.receive(wait_s=15))

asyncio.run(main())
```

Use Python 3.11 or newer. `await stream.send_vp9(packet, t_ms=731)` sends one raw VP9 frame. `async for result in stream.results()` consumes responses continuously. The default stream returns raw results only. To read changes with `stream.events()`, include the question ID in `filters` when connecting. Set `OpenWatch(base_url=...)` to override the environment.

The API root defaults to `https://gateway.respan.ai`. Set `OPENWATCH_BASE_URL` to use another gateway. Omit `/v1` from the base URL.

See [local VP9 capture](../guides/vp9-source.md), [filters](../concepts/filters.md) and the [migration guide](../quickstart.md#upgrading-to-alpha9).
