"""Pack the six tested workers together. No network access or install scripts at runtime."""
import json
import shutil
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def assemble(source, dest):
    version = json.loads((ROOT / "js/package.json").read_text())["version"]
    dest.mkdir(parents=True, exist_ok=False)
    for system in ("darwin", "linux", "win32"):
        for arch in ("arm64", "x64"):
            platform = system + "-" + arch
            (archive,) = source.rglob(f"openwatch-media-{version}-{platform}.zip")
            target = dest / "platforms" / platform
            with zipfile.ZipFile(archive) as z:
                z.extractall(target)
            exe = "openwatch-gst-vp9" + (".exe" if system == "win32" else "")
            (target / "bin" / exe).chmod(0o755)
    (dest / "package.json").write_text(json.dumps({
        "name": "openwatch-media",
        "version": version,
        "description": "Local GStreamer VP9 capture for OpenWatch on macOS, Windows and Linux",
        "repository": {"type": "git", "url": "git+https://github.com/respanai/openwatch.git",
                       "directory": "media"},
        "main": "index.cjs",
        "author": "Respan <team@respan.ai>",
        "license": "SEE LICENSE IN THIRD_PARTY.md",
        "os": ["darwin", "linux", "win32"],
        "cpu": ["arm64", "x64"],
    }, indent=2) + "\n")
    (dest / "index.cjs").write_text("""const path = require('node:path');
const exe = process.platform === 'win32' ? 'openwatch-gst-vp9.exe' : 'openwatch-gst-vp9';
exports.executable = path.join(__dirname, 'platforms', process.platform + '-' + process.arch, 'bin', exe);
""")
    shutil.copyfile(ROOT / "LICENSE", dest / "LICENSE")
    shutil.copyfile(ROOT / "media/packaging/THIRD_PARTY.md", dest / "THIRD_PARTY.md")
    (dest / "README.md").write_text(f"""# OpenWatch Media

Install `npm install openwatch@{version} openwatch-media@{version}`.
Import `Vp9Source` from `openwatch/node` to encode an RTSP feed or a local H.264 MP4.
The runtime is included for macOS 13+, Windows and Linux (glibc 2.36+) on arm64 and x64.
No postinstall download or global GStreamer installation is needed.

See the [examples](https://github.com/respanai/openwatch/blob/v{version}/docs/guides/vp9-source.md)
and [third-party sources](https://github.com/respanai/openwatch/releases/tag/v{version}).
""")


if __name__ == "__main__":
    assemble(Path(sys.argv[1]), Path(sys.argv[2]))
