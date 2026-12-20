"""Exercise the SDK against a local gateway and source only."""

import asyncio
import json
import sys
from urllib.parse import urlsplit

from openwatch import OpenWatch


async def main(base_url: str, source: str) -> None:
    for value in (base_url, source):
        if urlsplit(value).hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ValueError("watch_loopback requires loopback URLs")
    questions = [{"id": "door", "text": "door open?", "type": "yes_no"}]
    count = 0
    async with OpenWatch(base_url=base_url, api_key="test") as client:
        async for row in client.watch(source, questions=questions, model="span-03"):
            count += 1
            print(json.dumps({"seq": row["seq"], "t": row["t"]}), flush=True)
    print(json.dumps({"count": count}), flush=True)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
