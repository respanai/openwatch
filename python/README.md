# OpenWatch for Python

The real-time video streaming runtime for AI, in Python. Push frames from OpenCV, Pillow, PyAV or FFmpeg, and get typed events, debounced states and a queryable timeline back from Span-03, Respan's real-time video understanding model.

> **Status:** alpha pre-release (`0.1.0a4`). The API is stabilizing.

## Install

```bash
pip install openwatch==0.1.0a4       # Python 3.11+
```

For RTSP cameras and video files, add the optional capture runtime: `pip install "openwatch[media]==0.1.0a4"`.

## Quickstart

Set `RESPAN_API_KEY`, then:

```python
import asyncio
import cv2
from openwatch import OpenWatch

watches = {
    "door_open": {"type": "yes_no", "text": "the door is open"},
    "queue_len": {"type": "number", "text": "people waiting in line"},
}


async def main() -> None:
    cap = cv2.VideoCapture(0)
    async with OpenWatch() as client, client.live.connect(watches=watches, max_fps=5.0) as stream:
        for _ in range(50):
            ok, bgr = await asyncio.to_thread(cap.read)
            if not ok:
                break
            if await stream.send(
                bgr
            ):  # also accepts PIL.Image, PyAV VideoFrame, bytes, Path, Frame
                result = await stream.receive()
                print(result.t, result.values())
    cap.release()


asyncio.run(main())
```

## Documentation

- [Full Python guide](https://openwatch.dev/docs/sdks/python/): every option, input and example
- [Quickstart](https://openwatch.dev/docs/quickstart/), [Watches](https://openwatch.dev/docs/concepts/watches/), [Events and values](https://openwatch.dev/docs/concepts/events/) and [Filters](https://openwatch.dev/docs/concepts/filters/)
- [Capture RTSP cameras and files with Vp9Source](https://openwatch.dev/docs/guides/vp9-source/)
- Source of these docs: [`docs/`](https://github.com/respanai/openwatch/tree/main/docs) in respanai/openwatch

## Development

See [CONTRIBUTING.md](https://github.com/respanai/openwatch/blob/main/python/CONTRIBUTING.md).

## License

Apache-2.0
