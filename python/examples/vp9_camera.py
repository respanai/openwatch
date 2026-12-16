"""Send locally encoded webcam frames. Requires OpenCV and FFmpeg with libvpx-vp9."""

import asyncio
import importlib
import os

from openwatch import DEFAULT_V3_BASE_URL, V3Client, V3Stream, Vp9FrameEncoder


async def print_results(stream: V3Stream) -> None:
    while (result := await stream.receive()) is not None:
        print(result["seq"], result["answers"])


async def main() -> None:
    cv2 = importlib.import_module("cv2")
    if not os.getenv("RESPAN_API_KEY"):
        raise SystemExit("Set RESPAN_API_KEY before starting the camera")
    camera = cv2.VideoCapture(0)
    try:
        if not camera.isOpened():
            raise SystemExit("Could not open camera 0")
        async with (
            V3Client(base_url=os.getenv("OPENWATCH_BASE_URL") or DEFAULT_V3_BASE_URL) as client,
            asyncio.TaskGroup() as tasks,
            await client.connect(
                questions=[{"id": "door", "text": "Is the door open?", "type": "yes_no"}],
                fps=5,
                res=640,
                max_fps=5,
            ) as stream,
            Vp9FrameEncoder(fps=5) as encoder,
        ):
            tasks.create_task(print_results(stream))
            while True:
                ok, frame = await asyncio.to_thread(camera.read)
                if not ok:
                    break
                if not stream.should_send():
                    continue
                # Crop, annotate or resize here, keeping the output size fixed.
                scale = min(1.0, 640 / max(frame.shape[:2]))
                if scale < 1:
                    frame = cv2.resize(frame, None, fx=scale, fy=scale)
                await stream.send_vp9(await encoder.encode(frame))
    finally:
        camera.release()


if __name__ == "__main__":
    asyncio.run(main())
