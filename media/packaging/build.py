"""Build a relocatable GStreamer payload. Run on the target OS and CPU."""
import argparse
import hashlib
import os
import platform
import re
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
MEDIA = HERE.parent
SYSTEM = platform.system()
WIN, MAC = SYSTEM == "Windows", SYSTEM == "Darwin"
ARCH = "arm64" if platform.machine().lower() in ("aarch64", "arm64") else "x64"
OS = {"Windows": "win32", "Darwin": "darwin", "Linux": "linux"}[SYSTEM]
EXE = "openwatch-gst-vp9" + (".exe" if WIN else "")
PLUGINS = ("coreelements app playback typefindfunctions videotestsrc videoconvertscale "
           "videorate vpx isomp4 matroska videoparsersbad rtsp rtp rtpmanager udp tcp "
           "audioconvert audioresample jpeg png").split()
VERSION = "1.28.9"


def run(*args):
    subprocess.run(list(map(str, args)), check=True)


def read(*args):
    return subprocess.check_output(list(map(str, args)), text=True)


def download(relative):
    dest = Path(relative).name
    sums = dict(reversed(line.split()) for line in (HERE / "SHA256SUMS").read_text().splitlines())
    if not Path(dest).exists():
        # Plain --retry skips truncated downloads (curl exit 18).
        run("curl", "-fLsS", "--retry", "4", "--retry-all-errors", "-o", dest,
            "https://gstreamer.freedesktop.org/data/pkg/" + relative)
    with open(dest, "rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    if sums[dest] != digest:
        raise RuntimeError("unexpected SHA-256 for " + dest)
    return Path(dest).resolve()


def install_sdk(root):
    if WIN:
        cpu = "arm64" if ARCH == "arm64" else "x86_64"
        exe = download(f"windows/{VERSION}/msvc/gstreamer-1.0-msvc-{cpu}-{VERSION}.exe")
        run(exe, "/VERYSILENT", "/SUPPRESSMSGBOXES", "/NORESTART", "/CURRENTUSER",
            "/TYPE=devel", "/DIR=" + str(root))
    elif MAC:
        for kind in ("", "-devel"):
            pkg = download(f"macos/{VERSION}/gstreamer-1.0{kind}-{VERSION}-universal.pkg")
            unpack = Path(str(pkg) + ".unpack")
            run("pkgutil", "--expand-full", pkg, unpack)
            for payload in unpack.glob("*/Payload"):
                for sub in ("include", "lib", "share/licenses"):
                    if (payload / sub).is_dir():
                        (root / sub).mkdir(parents=True, exist_ok=True)
                        run("cp", "-RP", str(payload / sub) + "/.", str(root / sub) + "/")


def compile_worker(root, out):
    src = MEDIA / "gst_vp9.cpp"
    includes = [root / "include/gstreamer-1.0", root / "include/glib-2.0", root / "lib/glib-2.0/include"]
    libs = ["gstapp-1.0", "gstreamer-1.0", "gobject-2.0", "glib-2.0"]
    if WIN:
        run("cl", "/nologo", "/EHsc", "/std:c++17", "/utf-8", "/O2", "/MT", "/DNOMINMAX",
            "/DOPENWATCH_BUNDLE", *("/I" + str(p) for p in includes), src, "/Fe:" + str(out),
            "/link", "/LIBPATH:" + str(root / "lib"), *(s + ".lib" for s in libs))
    elif MAC:
        run("clang++", "-std=c++17", "-O2", "-mmacosx-version-min=13", "-DOPENWATCH_BUNDLE",
            *("-I" + str(p) for p in includes), src, "-L" + str(root / "lib"),
            *("-l" + s for s in libs), "-Wl,-rpath,@executable_path", "-o", out)
    else:
        run("g++", "-std=c++17", "-O2", "-DOPENWATCH_BUNDLE", src, "-o", out,
            *read("pkg-config", "--cflags", "--libs", "gstreamer-app-1.0").split())


def dependencies(path, root):
    if WIN:
        import pefile
        with pefile.PE(str(path), fast_load=True) as pe:
            pe.parse_data_directories(directories=[pefile.DIRECTORY_ENTRY["IMAGE_DIRECTORY_ENTRY_IMPORT"]])
            for imp in getattr(pe, "DIRECTORY_ENTRY_IMPORT", []):
                name = imp.dll.decode()
                lib = root / "bin" / name
                if lib.exists():
                    yield lib
                elif name.lower().startswith(("msvcp14", "vcruntime14", "concrt14")):
                    cpu = "arm64" if ARCH == "arm64" else "x64"
                    yield next((Path(os.environ["VCToolsRedistDir"]) / cpu).glob("Microsoft.VC*.CRT/" + name))
    elif MAC:
        for line in read("otool", "-L", path).splitlines():
            name = line.strip().split(" (compatibility")[0]
            if name.startswith("@rpath/") and Path(name).name != path.name:
                yield root / "lib" / Path(name).name
    else:
        for line in read("ldd", path).splitlines():
            if "not found" in line:
                raise RuntimeError(line)
            match = re.search(r"=> (/\S+) ", line)
            if match:
                lib = Path(match[1])
                if not re.match(r"lib(c|pthread|dl|m|rt|resolv|gcc_s|stdc\+\+|util)\.so\.", lib.name):
                    yield lib


def debian_licenses(files, notices, source_dir):
    owners = {}
    for path in files:
        # Packages installed before the usrmerge transition may record /lib instead of /usr/lib.
        for prefix in ("/usr/lib", "/lib"):
            key = str(path.resolve()).replace("/usr/lib", prefix)
            result = subprocess.run(["dpkg-query", "-S", key], capture_output=True, text=True)
            if result.returncode == 0:
                break
        else:
            raise RuntimeError(f"no owner for {path}")
        pkg = result.stdout.split(":")[0]
        if pkg not in owners:
            owners[pkg] = read("dpkg-query", "-W", "-f=${source:Package}=${source:Version}", pkg)
            shutil.copyfile(f"/usr/share/doc/{pkg}/copyright", notices / (pkg + ".txt"))
    shutil.copytree("/usr/share/common-licenses", notices / "common-licenses")
    sources = sorted(set(owners.values()))
    (notices / "debian-sources.txt").write_text("\n".join(sources) + "\n")
    if source_dir:
        source_dir.mkdir(parents=True, exist_ok=True)
        subprocess.run(["apt-get", "source", "--download-only", *sources], cwd=source_dir, check=True)


def bundle(root, output, sources):
    output.mkdir(parents=True, exist_ok=True)
    worker = output / EXE
    compile_worker(root, worker)
    plugins = output / "plugins"
    plugins.mkdir()
    notices = output / "licenses"
    if MAC or WIN:
        plugin_dir = root / "lib/gstreamer-1.0"
        shutil.copytree(root / "share/licenses", notices)
        decoder = "libav"
    else:
        plugin_dir = Path(read("pkg-config", "--variable=pluginsdir", "gstreamer-1.0").strip())
        notices.mkdir()
        decoder = "openh264"
    ext = ".dll" if WIN else ".dylib" if MAC else ".so"
    pending = [(worker, worker)]
    for name in PLUGINS + [decoder]:
        path = plugin_dir / (("gst" if WIN else "libgst") + name + ext)
        if WIN and not path.exists():
            path = plugin_dir / ("libgst" + name + ext)
        pending.append((path, plugins / path.name))
    files = {}
    while pending:
        src, dest = pending.pop()
        if dest in files:
            continue
        files[dest] = src
        if src != dest:
            shutil.copyfile(src, dest)
        pending.extend((dep, output / dep.name) for dep in dependencies(src, root))
    if MAC:
        arch = "arm64" if ARCH == "arm64" else "x86_64"
        for dest in files:
            if dest != worker:
                run("lipo", dest, "-thin", arch, "-output", dest)
            run("codesign", "--force", "--sign", "-", dest)
    elif not WIN:
        for dest in files:
            run("patchelf", "--set-rpath", "$ORIGIN/.." if dest.parent == plugins else "$ORIGIN", dest)
        debian_licenses([src for src in files.values() if src != worker], notices, sources)
    shutil.copyfile(MEDIA.parent / "LICENSE", output / "LICENSE")
    shutil.copyfile(HERE / "THIRD_PARTY.md", output / "THIRD_PARTY.md")
    print(f"Bundled {len(files)} files for {OS}-{ARCH}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--sdk", type=Path, default=Path("sdk"))
    parser.add_argument("--install", action="store_true")
    parser.add_argument("--sources", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    opts = parser.parse_args()
    if opts.install:
        install_sdk(opts.sdk.resolve())
    bundle(opts.sdk.resolve(), opts.out.resolve(), opts.sources)
