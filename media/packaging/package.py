"""Build and smoke-test one wheel and one standalone native archive."""
import json
import os
import platform
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

from wheel.wheelfile import WheelFile

HERE = Path(__file__).resolve().parent
VERSION = json.loads((HERE.parents[1] / "js/package.json").read_text())["version"]
PYVER = re.sub(r"-(alpha|beta|rc)\.(\d+)$",
               lambda m: {"alpha": "a", "beta": "b", "rc": "rc"}[m[1]] + m[2], VERSION)
SYSTEM = platform.system()
CPU = platform.machine().lower()
assert CPU in ("aarch64", "arm64", "amd64", "x86_64"), CPU
ARM = CPU in ("aarch64", "arm64")
ARCH = "arm64" if ARM else "x64"
OS = {"Windows": "win32", "Darwin": "darwin", "Linux": "linux"}[SYSTEM]
TAG = {"Windows": "win_arm64" if ARM else "win_amd64",
       "Darwin": "macosx_13_0_" + ("arm64" if ARM else "x86_64"),
       "Linux": "manylinux_2_36_" + ("aarch64" if ARM else "x86_64")}[SYSTEM]
EXE = "openwatch-gst-vp9" + (".exe" if OS == "win32" else "")


def verify(exe, input_file):
    for source in ["videotestsrc", input_file]:
        raw = subprocess.check_output([str(exe), "5", "640", "10", str(source)], timeout=60)
        assert raw[:12] == b"DKIF\0\0 \0VP90"
        count, pos = 0, 32
        while pos < len(raw):
            size = struct.unpack_from("<I", raw, pos)[0]
            pos += 12
            assert 0 < size <= 16 * 1024**2 and pos + size <= len(raw)
            assert raw[pos] & 0xf0 == 0x80, "expected VP9 profile 0"
            if count == 0:
                assert raw[pos + 1:pos + 4] == b"\x49\x83\x42"
            pos += size
            count += 1
        assert count >= 4, count
        print(f"{OS}-{ARCH}: {count} frames from {source}")


def package(payload, dest):
    dest.mkdir(parents=True, exist_ok=True)
    dist = f"openwatch_media-{PYVER}"
    info = dist + ".dist-info/"
    tag = "py3-none-" + TAG
    wheel = dest / f"{dist}-{tag}.whl"
    archive = dest / f"openwatch-media-{VERSION}-{OS}-{ARCH}.zip"
    files = [p for p in sorted(payload.rglob("*")) if p.is_file()]
    assert (payload / EXE) in files
    with WheelFile(str(wheel), "w") as whl, zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
        for p in files:
            rel = "bin/" + p.relative_to(payload).as_posix()
            z.write(p, rel)
            whl.write(str(p), "openwatch_media/" + rel)
        whl.write(str(HERE / "__init__.py"), "openwatch_media/__init__.py")
        whl.writestr(info + "METADATA", f"""Metadata-Version: 2.2
Name: openwatch-media
Version: {PYVER}
Summary: Local GStreamer VP9 capture for OpenWatch
Requires-Python: >=3.11
Project-URL: Source, https://github.com/respanai/openwatch
Description-Content-Type: text/markdown

Capture RTSP or MP4 locally with OpenWatch. Use `pip install openwatch[media]`.
Run `openwatch-gst-vp9 --path` to find the native executable. The included
libraries retain their upstream licenses. See the [release files and sources](https://github.com/respanai/openwatch/releases/tag/v{VERSION}).
""")
        whl.writestr(info + "WHEEL", f"Wheel-Version: 1.0\nGenerator: openwatch\nRoot-Is-Purelib: false\nTag: {tag}\n")
        whl.writestr(info + "entry_points.txt", "[console_scripts]\nopenwatch-gst-vp9 = openwatch_media:main\n")
    assert wheel.stat().st_size < 100_000_000
    print(archive, archive.stat().st_size)
    with tempfile.TemporaryDirectory(prefix="media test ") as temp:
        sample = Path(temp) / "sample 1.mp4"
        shutil.copyfile(HERE / "test.mp4", sample)
        subprocess.run([sys.executable, "-m", "pip", "install", "--no-index", "--target", temp, str(wheel)], check=True)
        verify(Path(temp) / "openwatch_media/bin" / EXE, sample)


if __name__ == "__main__":
    package(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve())
