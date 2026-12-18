from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from fakes.images import PNG, jpeg
from openwatch.sources import Frame, FrameBus, Images, JpegSplitter, RingBuffer, image_size


def frame(t: float, size: int = 10) -> Frame:
    return Frame(jpeg() + b"\x00" * size, t=t, index=int(t * 10))


def test_image_size_reads_headers() -> None:
    assert image_size(jpeg(640, 360)) == (640, 360)
    png = PNG[:16] + (320).to_bytes(4, "big") + (240).to_bytes(4, "big")
    assert image_size(png) == (320, 240)
    with pytest.raises(ValueError, match="image size"):
        image_size(b"nope")


def test_jpeg_splitter_handles_arbitrary_chunking() -> None:
    images = [jpeg(10 * i, 10) for i in range(1, 4)]
    stream = b"garbage" + b"".join(images)
    splitter = JpegSplitter()
    out: list[bytes] = []
    for i in range(0, len(stream), 7):
        out += splitter.feed(stream[i : i + 7])
    assert out == images


def test_ring_buffer_window_and_eviction() -> None:
    ring = RingBuffer(seconds=1.0)
    for i in range(30):
        ring.add(frame(i / 10))
    assert ring.span == (1.9, 2.9)
    assert [f.t for f in ring.window(2.0, 2.2)] == [2.0, 2.1, 2.2]
    at = ring.at(2.55)
    assert at is not None
    assert at.t == 2.5
    ring.add(frame(1.0))  # out of order is ignored
    assert ring.latest is not None
    assert ring.latest.t == 2.9


def test_ring_buffer_byte_cap() -> None:
    ring = RingBuffer(seconds=100, max_bytes=3 * len(frame(0).data))
    for i in range(10):
        ring.add(frame(i))
    assert len(ring) == 3


async def test_ring_clip_waits_for_future_frames() -> None:
    ring = RingBuffer()
    ring.add(frame(1.0))
    waiter = asyncio.create_task(ring.clip(0.5, 1.2))
    await asyncio.sleep(0)
    assert not waiter.done()
    ring.add(frame(1.1))
    await asyncio.sleep(0)
    assert not waiter.done()
    ring.add(frame(1.3))
    assert [f.t for f in await waiter] == [1.0, 1.1]
    assert [f.t for f in await ring.clip(0, 5, max_wait=0.01)] == [1.0, 1.1, 1.3]
    pending = asyncio.create_task(ring.clip(0, 9))
    await asyncio.sleep(0)
    ring.close()
    assert len(await pending) == 3


async def test_bus_latest_subscription_drops_and_all_subscription_keeps_everything() -> None:
    bus = FrameBus(Images([jpeg()] * 20), fps=10)
    latest = bus.subscribe("latest")
    every = bus.subscribe("all", maxsize=2)
    slow = bus.subscribe("all", fps=2)
    seen: list[Frame] = []
    bus.add_listener(seen.append)

    async def drain(sub: object) -> list[float]:
        out: list[float] = []
        while (f := await sub.get()) is not None:  # type: ignore[attr-defined]
            out.append(f.t)
        return out

    task = asyncio.create_task(bus.run())
    results = await asyncio.gather(drain(every), drain(slow))
    await task
    assert len(results[0]) == 20
    assert results[1] == [0.0, 0.5, 1.0, 1.5]
    assert len(seen) == 20
    got = await drain(latest)
    assert got == [1.9]  # only the newest survived; the rest were dropped
    assert latest.dropped_total == 19


async def test_bus_source_errors_reach_subscribers() -> None:
    def broken() -> object:
        yield jpeg()
        raise OSError("camera unplugged")

    bus = FrameBus(Images(broken()), fps=5)  # type: ignore[arg-type]
    sub = bus.subscribe("all")
    task = asyncio.create_task(bus.run())
    assert await sub.get() is not None
    with pytest.raises(OSError, match="unplugged"):
        await sub.get()
    with pytest.raises(OSError, match="unplugged"):
        await task


async def test_poll_releases_producer_when_all_queue_is_full() -> None:
    sub = FrameBus(Images([jpeg()]), fps=5).subscribe("all", maxsize=2)
    await sub.deliver(frame(0))
    await sub.deliver(frame(1))
    producer = asyncio.create_task(sub.deliver(frame(2)))
    await asyncio.sleep(0)
    assert not producer.done()
    newest = sub.poll()
    assert newest is not None
    assert newest.t == 1
    assert sub.take_dropped() == 1
    await asyncio.wait_for(producer, 1)
    resumed = sub.poll()
    assert resumed is not None
    assert resumed.t == 2


async def test_bus_closes_the_source_when_cancelled() -> None:
    closed: list[bool] = []

    class Endless:
        live = True

        async def frames(self, fps: float):  # type: ignore[no-untyped-def]
            try:
                while True:
                    yield frame(0.0)
                    await asyncio.sleep(0.001)
            finally:
                closed.append(True)

    bus = FrameBus(Endless(), fps=5)  # type: ignore[arg-type]
    bus.subscribe("latest")
    task = asyncio.create_task(bus.run())
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert closed == [True]


def test_live_stream_input_args() -> None:
    from openwatch.sources import LiveStream, redact_url

    hls = LiveStream("https://example.com/cam.stream/playlist.m3u8?token=abc")._input_args()
    assert hls[-2:] == ["-i", "https://example.com/cam.stream/playlist.m3u8?token=abc"]
    assert "-live_start_index" in hls
    assert "-re" in hls
    assert "-rw_timeout" in hls
    assert "-fflags" not in hls  # HLS paces segments cleanly

    rtsp = LiveStream("rtsp://admin:secret@192.168.1.10:554/Streaming/Channels/101")._input_args()
    assert "-rtsp_transport" in rtsp
    assert "tcp" in rtsp
    assert "-timeout" in rtsp
    assert "-fflags" in rtsp
    assert "-flags" in rtsp
    assert "secret" not in repr(LiveStream("rtsp://admin:secret@192.168.1.10:554/stream1"))
    assert redact_url("rtsp://admin:secret@192.168.1.10:554/stream1") == (
        "rtsp://***@192.168.1.10:554/stream1"
    )

    rtsps = LiveStream("rtsps://unifi.local:7441/abc123?enableSrtp", rtsp_transport="udp")
    rtsps_args = rtsps._input_args()
    assert "-rtsp_transport" in rtsps_args
    assert "udp" in rtsps_args
    assert "-timeout" in rtsps_args

    mjpeg = LiveStream(
        "http://192.168.1.20/axis-cgi/mjpg/video.cgi",
        headers={"Authorization": "Bearer tok_123"},
    )._input_args()
    assert "-headers" in mjpeg
    assert "Authorization: Bearer tok_123\r\n" in mjpeg
    assert "-reconnect" in mjpeg
    assert "-reconnect_streamed" in mjpeg
    assert "-rw_timeout" in mjpeg

    rtmp = LiveStream("rtmp://ingest.example/live/drone1")._input_args()
    assert "-rw_timeout" in rtmp
    assert "-timeout" not in rtmp  # -timeout on rtmp implies listen mode

    udp = LiveStream("udp://239.0.0.1:5004")._input_args()
    assert "-overrun_nonfatal" in udp
    assert "-timeout" in udp
    assert "-flags" in udp

    srt = LiveStream("srt://camera.local:9000?mode=caller")._input_args()
    assert "-fflags" in srt
    assert "-flags" in srt

    out_args = LiveStream("rtsp://cam/1")._output_args(5.0)
    assert "-an" in out_args
    assert "-sn" in out_args
    assert "-dn" in out_args
    assert "format=yuvj420p" in out_args[out_args.index("-vf") + 1]

    secret_stream = LiveStream("rtsp://admin:topsecret@10.0.0.5:554/stream1")
    redacted = secret_stream._sanitize_stderr(
        "rtsp://admin:topsecret@10.0.0.5:554/stream1: Connection refused"
    )
    assert "topsecret" not in redacted
    assert redacted == "rtsp://***@10.0.0.5:554/stream1: Connection refused"

    with pytest.raises(ValueError, match="CR or LF"):
        LiveStream("https://cam/live", headers={"X-Test": "bad\r\nInjected: 1"})


async def test_live_stream_reconnects_after_a_drop(monkeypatch: pytest.MonkeyPatch) -> None:
    from openwatch.sources import LiveStream

    runs: list[int] = []

    async def images(self: LiveStream, fps: float):  # type: ignore[no-untyped-def]
        runs.append(1)
        yield jpeg()
        if len(runs) == 1:
            raise RuntimeError("ffmpeg exited with 1: connection reset")

    async def no_sleep(seconds: float) -> None:
        return None

    monkeypatch.setattr(LiveStream, "_images", images)
    monkeypatch.setattr(asyncio, "sleep", no_sleep)
    source = LiveStream("https://example.com/cam.m3u8")
    frames = []
    async for f in source.frames(5):
        frames.append(f)
        if len(frames) == 3:
            break
    assert len(runs) == 3
    assert source.reconnects == 2
    assert [f.index for f in frames] == [0, 1, 2]
    assert frames[0].t < frames[1].t < frames[2].t


async def test_live_stream_that_never_starts_fails_fast(monkeypatch: pytest.MonkeyPatch) -> None:
    from openwatch.sources import LiveStream

    async def images(self: LiveStream, fps: float):  # type: ignore[no-untyped-def]
        raise RuntimeError("ffmpeg exited with 1: 404 Not Found")
        yield b""  # pragma: no cover

    monkeypatch.setattr(LiveStream, "_images", images)
    with pytest.raises(RuntimeError, match="404"):
        _ = [f async for f in LiveStream("https://example.com/missing.m3u8").frames(5)]


async def test_encode_frame_bytes_supports_bytes_path_pil_pyav_and_opencv(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from openwatch import OpenCVSource, encode_frame_bytes
    from openwatch.sources import encode as encode_mod

    sample = jpeg(32, 24)
    assert encode_frame_bytes(sample) == (sample, "image/jpeg")
    assert encode_frame_bytes(bytearray(sample)) == (sample, "image/jpeg")
    assert encode_frame_bytes(memoryview(sample)) == (sample, "image/jpeg")

    img_path = tmp_path / "shot.jpg"
    img_path.write_bytes(sample)
    assert encode_frame_bytes(img_path) == (sample, "image/jpeg")

    # Duck-typed Pillow PIL.Image.Image (including RGBA -> RGB conversion)
    class FakePilImage:
        def __init__(self, mode: str = "RGBA") -> None:
            self.mode = mode
            self.size = (32, 24)
            self.converted = False

        def convert(self, mode: str) -> FakePilImage:
            out = FakePilImage(mode)
            out.converted = True
            return out

        def save(self, buf: Any, *, format: str, quality: int) -> None:
            assert format == "JPEG"
            assert quality == 85
            buf.write(sample)

    pil_img = FakePilImage("RGBA")
    assert encode_frame_bytes(pil_img) == (sample, "image/jpeg")

    # Duck-typed PyAV / LiveKit VideoFrame
    class FakeVideoFrame:
        def to_image(self) -> FakePilImage:
            return FakePilImage("RGB")

    assert encode_frame_bytes(FakeVideoFrame()) == (sample, "image/jpeg")

    # Duck-typed OpenCV / NumPy ndarray + fake cv2 module
    class FakeArray:
        shape = (24, 32, 3)
        dtype = "uint8"

        def tobytes(self) -> bytes:
            return sample

    class FakeCv2:
        IMWRITE_JPEG_QUALITY = 1
        COLOR_RGB2BGR = 4

        @staticmethod
        def cvtColor(arr: Any, code: int) -> Any:
            return arr

        @staticmethod
        def imencode(ext: str, img: Any, params: list[int]) -> tuple[bool, Any]:
            assert ext == ".jpg"
            return True, FakeArray()

    def fake_optional(name: str) -> Any | None:
        return FakeCv2() if name == "cv2" else None

    monkeypatch.setattr(encode_mod, "_optional_module", fake_optional)
    assert encode_frame_bytes(FakeArray()) == (sample, "image/jpeg")

    # OpenCVSource with a duck-typed cv2.VideoCapture
    class FakeCap:
        def __init__(self) -> None:
            self.reads = 0
            self.released = False

        def read(self) -> tuple[bool, Any]:
            self.reads += 1
            if self.reads <= 2:
                return True, FakeArray()
            return False, None

        def release(self) -> None:
            self.released = True

    cap = FakeCap()
    cv_frames = [f async for f in OpenCVSource(cap, live=False).frames(fps=1000.0)]
    assert len(cv_frames) == 2
    assert cv_frames[0].data == sample
    assert cap.released is False  # caller retains ownership of passed cap


async def test_close_unblocks_all_producers_without_enqueuing_more_frames() -> None:
    sub = FrameBus(Images([jpeg()]), fps=5).subscribe("all", maxsize=1)
    first = frame(0)
    await sub.deliver(first)
    producer = asyncio.create_task(sub.deliver(frame(1)))
    await asyncio.sleep(0)
    assert not producer.done()
    await sub.aclose()
    await asyncio.wait_for(producer, 1)
    assert await sub.get() is first
    assert await sub.get() is None


@pytest.mark.parametrize(
    ("system", "backend", "device"),
    [
        ("Darwin", "avfoundation", "0:none"),
        ("Windows", "dshow", "video=0"),
        ("Linux", "v4l2", "/dev/video0"),
    ],
)
def test_webcam_uses_local_capture_arguments(
    monkeypatch: pytest.MonkeyPatch, system: str, backend: str, device: str
) -> None:
    from openwatch.sources import Webcam

    monkeypatch.setattr("platform.system", lambda: system)
    camera = Webcam(capture_fps=24)
    assert camera._input_args() == [
        "-f",
        backend,
        "-framerate",
        "24",
        "-fflags",
        "nobuffer",
        "-i",
        device,
    ]
