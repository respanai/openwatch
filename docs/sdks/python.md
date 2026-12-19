# OpenWatch for Python

Use a gateway with Span-03 protocol v2 and image transcoding enabled. Set `RESPAN_API_KEY` in your server environment and put a JPEG named `door.jpg` in your working directory.

```sh
python -m pip install openwatch==0.1.0a7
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
