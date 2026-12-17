"""VP9 source contract. The optional fixture is the same two-second MP4 for all SDKs."""

import os
import shutil
import struct
from pathlib import Path

import pytest

from openwatch.streaming import (
    GStreamerVp9Source,
    OpenWatchError,
    Vp9Source,
    parse_vp9_header,
    synthetic_vp9_keyframe,
)


def test_invalid_settings() -> None:
    assert GStreamerVp9Source is Vp9Source
    with pytest.raises(ValueError, match="fps"):
        Vp9Source("test.mp4", fps=0)


@pytest.mark.parametrize("mode", ["auto", "ffmpeg", "gstreamer"])
async def test_source_file(mode: str) -> None:
    path = os.getenv("OPENWATCH_TEST_VIDEO")
    if not path:
        pytest.skip("optional media integration fixture")
    assert mode in ("auto", "ffmpeg", "gstreamer")
    source = Vp9Source(path, backend=mode)
    frames = [frame async for frame in source.frames()]
    assert source.backend == ("ffmpeg" if mode == "ffmpeg" else "gstreamer")
    assert len(frames) == 10
    info = parse_vp9_header(frames[0])
    assert info.is_keyframe
    assert (info.width, info.height) == (640, 360)


async def test_source_fallback_before_first_frame(tmp_path: Path) -> None:
    if shutil.which("ffmpeg") is None:
        pytest.skip("optional ffmpeg")
    path = os.getenv("OPENWATCH_TEST_VIDEO")
    if not path:
        pytest.skip("optional media integration fixture")
    broken = tmp_path / "worker"
    broken.write_text("#!/bin/sh\nexit 1\n")
    broken.chmod(0o700)
    source = Vp9Source(path, gst_bin=str(broken))
    assert len([f async for f in source.frames()]) == 10
    assert source.backend == "ffmpeg"
    with pytest.raises(OpenWatchError, match="gstreamer"):
        await anext(Vp9Source(path, gst_bin=str(broken), backend="gstreamer").frames())


@pytest.mark.parametrize("tail", [b"", b"\0\0", struct.pack("<IQ", 16777217, 0)])
async def test_never_restart_after_first_frame(tmp_path: Path, tail: bytes) -> None:
    frame = synthetic_vp9_keyframe(640, 360)
    header = b"DKIF\x00\x00\x20\x00VP90".ljust(32, b"\0")
    data = tmp_path / "frames.ivf"
    data.write_bytes(header + struct.pack("<IQ", len(frame), 0) + frame + tail)
    worker = tmp_path / "worker"
    worker.write_text('#!/bin/sh\ncat "$4"\nexit 1\n')
    worker.chmod(0o700)
    source = Vp9Source(str(data), gst_bin=str(worker), ffmpeg_bin="must-not-launch")
    frames = source.frames()
    assert await anext(frames) == frame
    with pytest.raises(OpenWatchError, match="gstreamer"):
        await anext(frames)
    assert source.backend == "gstreamer"
