import asyncio
import os
from pathlib import Path

import pytest

from openwatch import OpenWatch


@pytest.mark.live
async def test_protocol_v2_image() -> None:
    path = os.getenv("OPENWATCH_LIVE_IMAGE")
    if not path or not os.getenv("OPENWATCH_BASE_URL") or not os.getenv("RESPAN_API_KEY"):
        pytest.skip("set the live test image, gateway and credentials")
    data = await asyncio.to_thread(Path(path).read_bytes)
    questions = [{"id": "door", "type": "yes_no", "text": "Is the door open?"}]
    async with OpenWatch() as client, await client.connect(questions=questions) as stream:
        await stream.send_image(data)
        result = await stream.receive(wait_s=30)
        assert result is not None
        assert not result.get("error")
        assert result.get("answers")
