"""Video sources decoded by the ``ffmpeg`` binary (no OpenCV dependency)."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import platform
import shutil
import time
from collections.abc import AsyncGenerator, Mapping, Sequence
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit, urlunsplit

from .base import Frame

__all__ = ["LIVE_SCHEMES", "JpegSplitter", "LiveStream", "VideoFile", "Webcam", "redact_url"]

log = logging.getLogger("openwatch")

_READ_CHUNK = 1 << 16

#: URL schemes that are always live streams (never static video files).
LIVE_SCHEMES: frozenset[str] = frozenset(
    {"rtsp", "rtsps", "rtmp", "rtmps", "srt", "udp", "rtp", "mms", "mmsh", "mmst"}
)
_RTSP_SCHEMES = frozenset({"rtsp", "rtsps"})
_HTTP_SCHEMES = frozenset({"http", "https"})
_RTMP_SCHEMES = frozenset({"rtmp", "rtmps"})
_UDP_SCHEMES = frozenset({"udp", "rtp"})
_HLS_SUFFIXES = (".m3u8", ".m3u")
_DASH_SUFFIXES = (".mpd",)


def redact_url(url: str) -> str:
    """Replace embedded ``user:password@`` credentials with ``***@`` for safe logging."""
    if "://" not in url or "@" not in url:
        return url
    try:
        parts = urlsplit(url)
    except ValueError:
        return url
    if parts.username is None and parts.password is None:
        return url
    host = parts.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    netloc = f"***@{host}" if parts.port is None else f"***@{host}:{parts.port}"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


class JpegSplitter:
    """Split a concatenated MJPEG byte stream into complete JPEG images."""

    def __init__(self) -> None:
        self._buf = bytearray()

    def feed(self, chunk: bytes) -> list[bytes]:
        self._buf += chunk
        images: list[bytes] = []
        while True:
            start = self._buf.find(b"\xff\xd8")
            if start < 0:
                del self._buf[:-1]
                return images
            end = self._buf.find(b"\xff\xd9", start + 2)
            if end < 0:
                del self._buf[:start]
                return images
            images.append(bytes(self._buf[start : end + 2]))
            del self._buf[: end + 2]


def _ffmpeg_binary(name: str) -> str:
    path = shutil.which(name)
    if path is None:
        raise FileNotFoundError(f"{name!r} not found on PATH; install ffmpeg")
    return path


class _FFmpegSource:
    """Runs ffmpeg as an async subprocess and yields the JPEG frames it writes to stdout."""

    def __init__(self, *, max_width: int, quality: int, ffmpeg: str) -> None:
        self.max_width = max_width
        self.quality = quality
        self.ffmpeg = ffmpeg

    def _input_args(self) -> list[str]:
        raise NotImplementedError

    def _output_args(self, fps: float) -> list[str]:
        # Drop audio/subtitles/metadata tracks (broken camera audio or ONVIF data can stall
        # ffmpeg) and normalize to yuvj420p so 10-bit/HDR/HEVC cameras encode cleanly to JPEG.
        scale = f"fps={fps:g},scale='min({self.max_width},iw)':-2,format=yuvj420p"
        return [
            "-an",
            "-sn",
            "-dn",
            "-vf",
            scale,
            "-f",
            "image2pipe",
            "-c:v",
            "mjpeg",
            "-q:v",
            str(self.quality),
            "-",
        ]

    def _sanitize_stderr(self, stderr: str) -> str:
        return stderr

    async def _images(self, fps: float) -> AsyncGenerator[bytes, None]:
        cmd = [_ffmpeg_binary(self.ffmpeg), "-v", "error", "-nostdin"]
        cmd += [*self._input_args(), *self._output_args(fps)]
        proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        if proc.stdout is None or proc.stderr is None:  # pragma: no cover - PIPE always set
            raise RuntimeError("ffmpeg pipes were not created")

        async def _drain_stderr(stream: asyncio.StreamReader, max_bytes: int = 16_384) -> bytes:
            tail = bytearray()
            while chunk := await stream.read(4096):
                tail.extend(chunk)
                if len(tail) > max_bytes:
                    del tail[: len(tail) - max_bytes]
            return bytes(tail)

        stderr_task = asyncio.create_task(_drain_stderr(proc.stderr))
        splitter = JpegSplitter()
        finished = False
        try:
            while chunk := await proc.stdout.read(_READ_CHUNK):
                for image in splitter.feed(chunk):
                    yield image
            finished = True
        finally:
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            await proc.wait()
            stderr = self._sanitize_stderr((await stderr_task).decode("utf-8", "replace").strip())
            if finished and proc.returncode != 0:
                raise RuntimeError(f"ffmpeg exited with {proc.returncode}: {stderr[-800:]}")


class VideoFile(_FFmpegSource):
    """Frames from a video file (or any URL ffmpeg reads as a file), sampled at ``fps``.

    ``t`` is the time in the video, so events line up with the footage.
    """

    live = False

    def __init__(
        self,
        path: str | Path,
        *,
        start: float = 0.0,
        duration: float | None = None,
        max_width: int = 1280,
        quality: int = 3,
        ffmpeg: str = "ffmpeg",
    ) -> None:
        super().__init__(max_width=max_width, quality=quality, ffmpeg=ffmpeg)
        self.path = str(path)
        self.start = float(start)
        self.duration = duration

    def _input_args(self) -> list[str]:
        args = ["-ss", f"{self.start:g}"] if self.start else []
        args += ["-i", self.path]
        if self.duration is not None:
            args += ["-t", f"{self.duration:g}"]
        return args

    async def frames(self, fps: float) -> AsyncGenerator[Frame, None]:
        index = 0
        async with contextlib.aclosing(self._images(fps)) as images:
            async for image in images:
                yield Frame(image, t=round(self.start + index / fps, 6), index=index)
                index += 1

    def __repr__(self) -> str:
        return f"VideoFile({self.path!r})"


class _LiveCapture(_FFmpegSource):
    """Shared clock and restart policy for continuously captured JPEG frames."""

    live = True

    def __init__(
        self,
        url: str,
        *,
        max_width: int,
        quality: int,
        ffmpeg: str,
        reconnect: bool = True,
        max_backoff: float = 30.0,
    ) -> None:
        super().__init__(max_width=max_width, quality=quality, ffmpeg=ffmpeg)
        self.url = url
        self.reconnect = reconnect
        self.max_backoff = max_backoff
        self.reconnects = 0

    def _sanitize_stderr(self, stderr: str) -> str:
        safe = redact_url(self.url)
        return stderr.replace(self.url, safe) if safe != self.url else stderr

    async def frames(self, fps: float) -> AsyncGenerator[Frame, None]:
        start: float | None = None
        last_t = -1.0
        index = 0
        backoff = 1.0
        safe_url = redact_url(self.url)
        while True:
            error: Exception | None = None
            try:
                async with contextlib.aclosing(self._images(fps)) as images:
                    async for image in images:
                        now = time.monotonic()
                        start = now if start is None else start
                        t = max(round(now - start, 3), round(last_t + 0.001, 3))
                        last_t = t
                        backoff = 1.0
                        yield Frame(image, t=t, index=index)
                        index += 1
            except RuntimeError as exc:  # ffmpeg exited with an error
                error = exc
            if not self.reconnect or start is None:
                if error is not None:
                    raise error
                return
            log.warning("live feed %s ended (%s); reconnecting in %.0fs", safe_url, error, backoff)
            self.reconnects += 1
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, self.max_backoff)


class LiveStream(_LiveCapture):
    """A live camera or network feed: RTSP/RTSPS, HLS, DASH, HTTP-MJPEG, HTTP-FLV, RTMP/RTMPS,
    SRT, UDP/RTP MPEG-TS, and local capture devices.

    ``t`` is seconds since the first frame. Protocol-specific resilience flags
    (TCP transport & socket I/O timeout for RTSP/RTSPS, live-edge pacing for HLS,
    HTTP auto-reconnect & timeout for MJPEG/FLV/TS, low-latency buffering, and
    optional HTTP ``headers`` for cloud camera APIs) are applied automatically.
    If the feed drops after producing frames, ffmpeg restarts with exponential
    backoff (up to ``max_backoff`` seconds) while ``t`` keeps counting cleanly.
    """

    def __init__(
        self,
        url: str,
        *,
        max_width: int = 1280,
        quality: int = 3,
        input_args: Sequence[str] = (),
        headers: Mapping[str, str] | None = None,
        rtsp_transport: Literal["tcp", "udp", "http"] = "tcp",
        io_timeout: float = 15.0,
        low_latency: bool = True,
        reconnect: bool = True,
        max_backoff: float = 30.0,
        ffmpeg: str = "ffmpeg",
    ) -> None:
        super().__init__(
            url,
            max_width=max_width,
            quality=quality,
            ffmpeg=ffmpeg,
            reconnect=reconnect,
            max_backoff=max_backoff,
        )
        self.input_args = list(input_args)
        if headers:
            for k, v in headers.items():
                if "\r" in k or "\n" in k or "\r" in v or "\n" in v:
                    raise ValueError("HTTP header names and values must not contain CR or LF")
            self.headers: dict[str, str] | None = dict(headers)
        else:
            self.headers = None
        self.rtsp_transport = rtsp_transport
        self.io_timeout = float(io_timeout)
        self.low_latency = low_latency

    def _input_args(self) -> list[str]:
        args = list(self.input_args)
        parsed = urlsplit(self.url)
        scheme = parsed.scheme.lower()
        path_lower = parsed.path.lower()
        is_hls = path_lower.endswith(_HLS_SUFFIXES) or ".m3u8" in self.url.lower()
        is_dash = path_lower.endswith(_DASH_SUFFIXES)
        timeout_us = str(max(1, int(self.io_timeout * 1_000_000)))

        if self.low_latency and not is_hls and not is_dash:
            if "-fflags" not in args:
                args += ["-fflags", "nobuffer"]
            if scheme in (*_RTSP_SCHEMES, *_UDP_SCHEMES, "srt") and "-flags" not in args:
                args += ["-flags", "low_delay"]

        if scheme in _RTSP_SCHEMES:
            if "-rtsp_transport" not in args:
                args += ["-rtsp_transport", self.rtsp_transport]
            if "-timeout" not in args and self.io_timeout > 0:
                args += ["-timeout", timeout_us]
        elif scheme in _HTTP_SCHEMES:
            if self.headers and "-headers" not in args:
                header_blob = "".join(f"{k}: {v}\r\n" for k, v in self.headers.items())
                args += ["-headers", header_blob]
            if is_hls:
                if "-live_start_index" not in args:
                    args += ["-live_start_index", "-1"]  # start at the newest segment
                if "-re" not in args:
                    args += ["-re"]  # pace segments at native speed instead of bursting
                if "-reconnect_on_network_error" not in args:
                    args += ["-reconnect_on_network_error", "1"]
            elif not is_dash:
                # HTTP-MJPEG, HTTP-FLV, HTTP MPEG-TS live camera streams
                if "-reconnect" not in args:
                    args += ["-reconnect", "1"]
                if "-reconnect_streamed" not in args:
                    args += ["-reconnect_streamed", "1"]
                if "-reconnect_on_network_error" not in args:
                    args += ["-reconnect_on_network_error", "1"]
                if "-reconnect_delay_max" not in args:
                    args += ["-reconnect_delay_max", "5"]
            if "-rw_timeout" not in args and self.io_timeout > 0:
                args += ["-rw_timeout", timeout_us]
        elif scheme in _RTMP_SCHEMES:
            if "-rw_timeout" not in args and self.io_timeout > 0:
                args += ["-rw_timeout", timeout_us]
        elif scheme == "udp":
            if "-overrun_nonfatal" not in args:
                args += ["-overrun_nonfatal", "1"]
            if "-timeout" not in args and self.io_timeout > 0:
                args += ["-timeout", timeout_us]

        return [*args, "-i", self.url]

    def __repr__(self) -> str:
        return f"LiveStream({redact_url(self.url)!r})"


class Webcam(_LiveCapture):
    """Local USB/CSI camera: avfoundation on macOS, v4l2 on Linux, DirectShow on Windows."""

    def __init__(
        self,
        device: int | str = 0,
        *,
        capture_fps: int = 30,
        max_width: int = 1280,
        ffmpeg: str = "ffmpeg",
    ) -> None:
        system = platform.system()
        if system == "Darwin":
            url = device if isinstance(device, str) and ":" in device else f"{device}:none"
            args = ["-f", "avfoundation", "-framerate", str(capture_fps)]
        elif system == "Windows":
            url = (
                device
                if isinstance(device, str) and device.startswith("video=")
                else f"video={device}"
            )
            args = ["-f", "dshow", "-framerate", str(capture_fps)]
        else:
            url = device if isinstance(device, str) else f"/dev/video{device}"
            args = ["-f", "v4l2", "-framerate", str(capture_fps)]
        super().__init__(url, max_width=max_width, quality=3, ffmpeg=ffmpeg)
        self.input_args = args

    def _input_args(self) -> list[str]:
        return [*self.input_args, "-fflags", "nobuffer", "-i", self.url]

    def __repr__(self) -> str:
        return f"Webcam({self.url!r})"
