# OpenWatch for Python

For files and RTSP cameras, start with [the source preview setup](../quickstart.md) for this checkout. Set `RESPAN_API_KEY` on the server. The SDK forwards original video files by default. Use `encode_locally=True` for local VP9 from a file or RTSP camera. Compressed live forwarding requires a gateway that confirms the input encoding.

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

## Sending a snapshot with alpha.8

The published alpha.8 package supports `connect()`. The `watch()` example above requires the development checkout. To send a JPEG without a local encoder, use a gateway with image transcoding enabled and put `door.jpg` in your working directory.

```sh
python -m pip install openwatch==0.1.0a8
```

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

Use Python 3.11 or newer. `await stream.send_vp9(packet, t_ms=731)` sends one raw VP9 frame. `async for result in stream.results()` consumes responses continuously. On the development branch, the default stream returns raw results only. To read changes with `stream.events()`, include the question ID in `filters` when connecting. Set `OpenWatch(base_url=...)` to override the environment.

The API root defaults to `https://gateway.respan.ai`. Set `OPENWATCH_BASE_URL` to use another gateway. Omit `/v1` from the base URL.

See [local VP9 capture](../guides/vp9-source.md), [filters](../concepts/filters.md) and the [migration guide](../quickstart.md#upgrading-from-alpha6).
