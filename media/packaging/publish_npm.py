"""Publish prebuilt npm tarballs, gating the loader on runtime availability."""
import base64
import hashlib
import json
import subprocess
import tarfile
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from npm import NAME, PLATFORMS


def load_packages(dist, version):
    runtimes = [f"{NAME}-{system}-{cpu}" for system, cpu in PLATFORMS]
    packages = {}
    for name in [*runtimes, "openwatch", NAME]:
        path = dist / f"{name}-{version}.tgz"
        with tarfile.open(path) as archive:
            manifest = json.load(archive.extractfile("package/package.json"))
        if manifest["name"] != name or manifest["version"] != version:
            raise ValueError(f"Unexpected package identity in {path.name}")
        if name == NAME and manifest["optionalDependencies"] != dict.fromkeys(runtimes, version):
            raise ValueError("The media runtime versions must match the loader")
        integrity = "sha512-" + base64.b64encode(hashlib.sha512(path.read_bytes()).digest()).decode()
        packages[name] = (path, integrity)
    return packages


def published(name, version, integrity):
    # Use a fresh URL during propagation so a negative response isn't cached for consumers.
    url = f"https://registry.npmjs.org/{name}/{version}?check={time.time_ns()}"
    try:
        with urlopen(url, timeout=20) as response:
            info = json.load(response)
    except HTTPError as error:
        if error.code == 404:
            return False
        raise
    if info["dist"]["integrity"] != integrity:
        raise ValueError(f"Integrity mismatch for {name}@{version}. Retry with the original run artifacts.")
    return True


def release(packages, version, dry_run):
    pending = {}
    for name, (path, integrity) in packages.items():
        if not dry_run and published(name, version, integrity):
            print(f"Verified existing {name}@{version}", flush=True)
            continue
        subprocess.run(["npm", "publish", str(path), "--access", "public", "--tag", "latest",
                        "--ignore-scripts", "--dry-run" if dry_run else "--provenance"], check=True)
        if not dry_run:
            pending[name] = integrity

    deadline = time.monotonic() + 1200
    while pending:
        for name in list(pending):
            try:
                if published(name, version, pending[name]):
                    print(f"Verified {name}@{version}", flush=True)
                    del pending[name]
            except (URLError, TimeoutError) as error:
                print(f"Registry check for {name} will retry ({error})", flush=True)
        if pending:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Registry did not confirm {', '.join(pending)}")
            time.sleep(15)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dist", type=Path)
    parser.add_argument("version")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    packages = load_packages(args.dist.resolve(), args.version)
    loader = packages.pop(NAME)
    release(packages, args.version, args.dry_run)
    release({NAME: loader}, args.version, args.dry_run)
