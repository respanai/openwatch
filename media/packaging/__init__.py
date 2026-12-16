"""Find the native OpenWatch Media worker installed by the platform wheel."""
import os
import sys
from pathlib import Path

executable = str(Path(__file__).resolve().parent / "bin" /
                 ("openwatch-gst-vp9.exe" if os.name == "nt" else "openwatch-gst-vp9"))


def main():
    if sys.argv[1:] == ["--path"]:
        print(executable)
        return
    import subprocess
    if os.name == "nt":
        return subprocess.call([executable, *sys.argv[1:]])
    os.execv(executable, [executable, *sys.argv[1:]])
