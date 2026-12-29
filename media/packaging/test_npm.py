"""Exercise npm's own optional dependency selection with staged OpenWatch tarballs and published Respan dependencies."""
import base64
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def verify_packages(dist):
    manifests, tarballs, fetched = {}, {}, []

    class Registry(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            key = self.path.partition("?")[0].lstrip("/")
            if key in manifests:
                data = json.dumps(manifests[key]).encode()
                content_type = "application/json"
            elif key in tarballs:
                fetched.append(key.split("/")[0])
                data = tarballs[key].read_bytes()
                content_type = "application/octet-stream"
            elif not key.startswith("openwatch"):
                # Respan and its transitive dependencies are published independently.
                # Never fall back to an older public copy of a staged OpenWatch package.
                self.send_response(302)
                self.send_header("Location", "https://registry.npmjs.org/" + key)
                self.end_headers()
                return
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with ThreadingHTTPServer(("127.0.0.1", 0), Registry) as registry, tempfile.TemporaryDirectory() as tmp:
        address = f"http://127.0.0.1:{registry.server_port}/"
        for tgz in dist.glob("*.tgz"):
            with tarfile.open(tgz) as t:
                package = json.load(t.extractfile("package/package.json"))
            name, version = package["name"], package["version"]
            assert name not in manifests
            key = f"{name}/-/{tgz.name}"
            tarballs[key] = tgz
            digest = base64.b64encode(hashlib.sha512(tgz.read_bytes()).digest()).decode()
            package["dist"] = {"tarball": address + key, "integrity": "sha512-" + digest}
            manifests[name] = {"name": name, "dist-tags": {"latest": version},
                               "versions": {version: package}}
            if name == "openwatch-media":
                assert tgz.stat().st_size < 100_000 and not package.get("scripts")
        assert len(manifests) == 8
        version = manifests["openwatch"]["dist-tags"]["latest"]
        assert manifests["openwatch"]["versions"][version]["dependencies"]["openwatch-media"] == version
        optional = manifests["openwatch-media"]["versions"][version]["optionalDependencies"]
        assert len(optional) == 6 and all(v == version for v in optional.values())
        threading.Thread(target=registry.serve_forever, daemon=True).start()
        root = Path(tmp)
        npm = shutil.which("npm")
        host = subprocess.check_output(["node", "-p", "process.platform+'-'+process.arch"], text=True).strip()
        env = os.environ.copy()
        env.pop("OPENWATCH_MEDIA_BIN", None)
        env.pop("RESPAN_MEDIA_BIN", None)
        for system in ("linux", "darwin", "win32"):
            for cpu in ("arm64", "x64"):
                platform = system + "-" + cpu
                worker = "openwatch-media-" + platform
                folder = root / platform
                folder.mkdir()
                (folder / "package.json").write_text('{"private":true}')
                fetched.clear()
                args = [npm, "install", "openwatch", "--no-audit", "--no-fund",
                        "--registry", address, "--cache", str(folder / "cache"), "--ignore-scripts",
                        "--os", system, "--cpu", cpu, "--libc", "glibc"]
                subprocess.run(args, cwd=folder, check=True, env=env, timeout=90)
                expected = {"openwatch", "openwatch-media", worker}
                installed = {p.name for p in (folder / "node_modules").glob("openwatch*")}
                assert installed == expected, (platform, installed)
                assert sorted(fetched) == sorted(expected), (platform, fetched)
                binary = "openwatch-gst-vp9" + (".exe" if system == "win32" else "")
                assert (folder / "node_modules" / worker / "bin" / binary).is_file()
                print(f"{platform}: fetched {', '.join(sorted(fetched))}", flush=True)
                if platform == host:
                    smoke = """
                        import { Vp9Source } from 'openwatch/node';
                        import { OpenWatch } from 'openwatch';
                        import { spawn } from 'node:child_process';
                        import { once } from 'node:events';
                        import { createRequire } from 'node:module';
                        import assert from 'node:assert/strict';
                        import {resolve} from 'node:path';
                        const require = createRequire(import.meta.url);
                        const expected = resolve('node_modules', process.argv[2], 'bin', process.argv[3]);
                        assert.equal(require('openwatch-media').executable, expected);
                        const source = new Vp9Source(process.argv[1]);
                        let count = 0;
                        for await (const frame of source.frames()) count++;
                        assert.equal(count, 5);
                        assert.equal(source.backend, 'gstreamer');

                        const mock = spawn(process.execPath, [process.argv[4], '--port', '0']);
                        try {
                            const [line] = await once(mock.stdout, 'data');
                            const {url: baseUrl} = JSON.parse(line.toString().trim().slice(6));
                            const camera = await (await fetch(baseUrl + '/source/rtsp')).text();
                            const client = new OpenWatch({apiKey: 'test', baseUrl});
                            const questions = [{id: 'door', type: 'yes_no', text: 'Open?'}];
                            for (const codec of ['h264', 'h265', 'mjpeg']) {
                                const input = camera.replace('/h264', '/' + codec);
                                let frames = 0;
                                for await (const result of client.watch(input, {questions})) {
                                    assert.equal(result.seq, frames++);
                                }
                                assert.equal(frames, 2);
                            }
                        } finally {
                            mock.kill();
                        }
                    """
                    env_host = {**env, "PATH": str(folder)}
                    subprocess.run([shutil.which("node"), "--input-type=module", "-e", smoke,
                                    Path(__file__).resolve().with_name("test.mp4"), worker, binary,
                                    Path(__file__).resolve().parents[2] / "spec/mock-server/server.mjs"],
                                   cwd=folder, check=True, env=env_host, timeout=60)
                    # A skipped optional dependency should leave the SDK usable without
                    # silently fetching a runtime through an install script.
                    fetched.clear()
                    subprocess.run([npm, "ci", "--registry", address, "--omit=optional", "--offline", "--ignore-scripts",
                                    "--cache", str(folder / "cache"), "--no-audit", "--no-fund"],
                                   cwd=folder, check=True, env=env, timeout=60)
                    assert not fetched and not (folder / "node_modules" / worker).exists()
                    subprocess.run([shutil.which("node"), "--input-type=module", "-e", '''
                        import { Vp9Source } from 'openwatch/node';
                        import { createRequire } from 'node:module';
                        import assert from 'node:assert/strict';
                        const require = createRequire(import.meta.url);
                        assert.equal(typeof Vp9Source, 'function');
                        assert.throws(() => require('openwatch-media'), /--include=optional/);
                    '''], cwd=folder, check=True, env=env_host, timeout=30)
        registry.shutdown()


if __name__ == "__main__":
    verify_packages(Path(sys.argv[1]).resolve())
