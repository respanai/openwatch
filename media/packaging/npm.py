"""Build the small npm entry point and the six exact-version optional dependencies."""
import json
import shutil
import sys
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PLATFORMS = [(os, cpu) for os in ("darwin", "linux", "win32") for cpu in ("arm64", "x64")]
NAME = "openwatch-media"


def assemble(source, dest):
    # Build tooling installs the last published worker. The release must depend
    # on the exact worker staged here, which cannot be fetched by npm ci yet.
    js = ROOT / "js"
    sdk = json.loads((js / "package.json").read_text())
    version = sdk["version"]
    sdk["dependencies"][NAME] = version
    dest.mkdir(parents=True, exist_ok=False)
    stage = dest / sdk["name"]
    stage.mkdir()
    for name in sdk["files"]:
        src = js / name
        if src.is_dir():
            shutil.copytree(src, stage / name)
        else:
            shutil.copy2(src, stage / name)
    (stage / "package.json").write_text(json.dumps(sdk, indent=2) + "\n")
    common = {
        "version": version,
        "repository": {"type": "git", "url": "git+https://github.com/respanai/openwatch.git",
                       "directory": "media"},
        "author": "Respan <team@respan.ai>",
    }
    dependencies = {}
    for system, arch in PLATFORMS:
        platform = system + "-" + arch
        name = NAME + "-" + platform
        dependencies[name] = version
        (archive,) = source.rglob(f"{NAME}-{version}-{platform}.zip")
        target = dest / name
        with zipfile.ZipFile(archive) as z:
            z.extractall(target)
        exe = "openwatch-gst-vp9" + (".exe" if system == "win32" else "")
        (target / "bin" / exe).chmod(0o755)
        manifest = {
            **common, "name": name,
            "description": f"OpenWatch Media GStreamer runtime for {platform}",
            "license": "SEE LICENSE IN bin/THIRD_PARTY.md",
            "os": [system], "cpu": [arch], "files": ["bin"],
        }
        if system == "linux":
            manifest["libc"] = ["glibc"]
        (target / "package.json").write_text(json.dumps(manifest, indent=2) + "\n")
        (target / "README.md").write_text(f"""# {name}

This optional dependency is selected by npm for {platform}. Install
`openwatch` to get the matching runtime. Keep the libraries and plugins
beside the executable. See `bin/THIRD_PARTY.md` and the
[corresponding sources](https://github.com/respanai/openwatch/releases/tag/v{version}).
""")
    entry = dest / NAME
    entry.mkdir()
    (entry / "package.json").write_text(json.dumps({
        **common, "name": NAME,
        "description": "Local GStreamer RTSP forwarding and VP9 capture for OpenWatch on macOS, Windows and Linux",
        "license": "Apache-2.0",
        "main": "index.cjs",
        "optionalDependencies": dependencies,
    }, indent=2) + "\n")
    shutil.copyfile(ROOT / "LICENSE", entry / "LICENSE")
    shutil.copyfile(Path(__file__).with_name("index.cjs"), entry / "index.cjs")
    (entry / "README.md").write_text(f"""# OpenWatch Media

Run `npm install openwatch` and use `client.watch()` to forward an RTSP feed.
Pass `encodeLocally: true` for local VP9 encoding. npm selects
one optional binary package for the current Node architecture on macOS 13+,
Windows or Linux with glibc 2.36+ (arm64 and x64). Keep optional dependencies
enabled. Installation works with `--ignore-scripts`.

Use `require("openwatch-media").executable` for the absolute worker path.
See the [examples](https://github.com/respanai/openwatch/blob/v{version}/docs/guides/vp9-source.md)
and [third-party sources](https://github.com/respanai/openwatch/releases/tag/v{version}).
""")


if __name__ == "__main__":
    assemble(Path(sys.argv[1]), Path(sys.argv[2]))
