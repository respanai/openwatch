/** Node-only capture. No Node imports enter the browser entry point. */
import { spawn } from "node:child_process";
import { Buffer } from "node:buffer";
import { createRequire } from "node:module";
import type { Readable } from "node:stream";
import { MAX_VP9_FRAME_BYTES, parseVp9Header } from "./vp9.js";

function mediaWorker(): string {
  if (process.env.OPENWATCH_MEDIA_BIN) return process.env.OPENWATCH_MEDIA_BIN;
  try {
    // Both the original combined package and the per-platform loader expose this path.
    const media = createRequire(import.meta.url)("openwatch-media") as { executable: string };
    return media.executable;
  } catch {
    return "openwatch-gst-vp9";
  }
}

type Encoder = "gstreamer" | "ffmpeg";
export interface Vp9SourceOptions {
  backend?: "auto" | Encoder;
  fps?: number;
  res?: number;
  keyint?: number;
}

async function* readIvf(stdout: Readable): AsyncGenerator<Uint8Array> {
  const it = stdout[Symbol.asyncIterator]() as AsyncIterator<Buffer>;
  let tail: Uint8Array = new Uint8Array();
  async function read(size: number): Promise<Buffer> {
    const data = Buffer.allocUnsafe(size);
    let pos = 0;
    while (pos < size) {
      if (!tail.length) {
        const timeout = setTimeout(() => stdout.destroy(new Error("IVF read timed out")), 20_000);
        const chunk = await it.next().finally(() => clearTimeout(timeout));
        if (chunk.done) {
          if (pos === 0) return Buffer.alloc(0);
          throw new Error("Truncated IVF packet");
        }
        tail = chunk.value;
      }
      const n = Math.min(tail.length, size - pos);
      data.set(tail.subarray(0, n), pos);
      pos += n;
      tail = tail.subarray(n);
    }
    return data;
  }
  const header = await read(32);
  if (!header.subarray(0, 12).equals(Buffer.from("DKIF\0\0 \0VP90")))
    throw new Error("Invalid VP9 IVF header");
  let first = true;
  for (;;) {
    const packet = await read(12);
    if (!packet.length && !first) return;
    if (!packet.length) throw new Error("Empty VP9 stream");
    const size = packet.readUInt32LE(0);
    if (!size || size > MAX_VP9_FRAME_BYTES) throw new Error("Invalid IVF frame size");
    const frame = await read(size);
    if (frame.length !== size) throw new Error("Truncated IVF packet");
    if (first && !parseVp9Header(frame).isKeyframe)
      throw new Error("Expected initial VP9 keyframe");
    first = false;
    yield frame;
  }
}

export class Vp9Source {
  private readonly modes: Encoder[];
  private readonly fps: number;
  private readonly res: number;
  private readonly keyint: number;
  private selected?: Encoder;

  constructor(
    private readonly source: string,
    options: Vp9SourceOptions = {},
  ) {
    const { backend = "auto", fps = 5, res = 640, keyint = 2 * fps } = options;
    if (
      !source ||
      source.includes("\0") ||
      !["auto", "gstreamer", "ffmpeg"].includes(backend) ||
      ![fps, res, keyint].every(Number.isInteger) ||
      fps < 1 ||
      fps > 240 ||
      res < 64 ||
      res > 8192 ||
      keyint < 1 ||
      keyint > 65535
    )
      throw new RangeError("Invalid VP9 source or capture settings");
    this.modes = backend === "auto" ? ["gstreamer", "ffmpeg"] : [backend];
    this.fps = fps;
    this.res = res;
    this.keyint = keyint;
  }

  get backend(): Encoder | undefined {
    return this.selected;
  }

  private command(mode: Encoder): [string, string[]] {
    const { fps, res, keyint, source } = this;
    if (mode === "gstreamer")
      return [mediaWorker(), [String(fps), String(res), String(keyint), source]];
    const input = /^rtsps?:\/\//.test(source)
      ? ["-rtsp_transport", "tcp", "-timeout", "15000000", "-i", source]
      : ["-i", "file:" + source];
    const scale = `fps=${fps},scale='min(${res},iw)':'min(${res},ih)':force_original_aspect_ratio=decrease:force_divisible_by=2`;
    return [
      "ffmpeg",
      [
        "-nostdin",
        "-v",
        "error",
        ...input,
        "-an",
        "-vf",
        scale,
        "-pix_fmt",
        "yuv420p",
        "-c:v",
        "libvpx-vp9",
        "-g",
        String(keyint),
        "-deadline",
        "realtime",
        "-cpu-used",
        "8",
        "-lag-in-frames",
        "0",
        "-auto-alt-ref",
        "0",
        "-flush_packets",
        "1",
        "-f",
        "ivf",
        "pipe:1",
      ],
    ];
  }

  /** Breaking out of for-await stops the child. Pass a signal to interrupt a pending read. */
  async *frames(signal?: AbortSignal): AsyncGenerator<Uint8Array> {
    let emitted = false;
    for (const mode of this.modes) {
      signal?.throwIfAborted();
      const [bin, args] = this.command(mode);
      const child = spawn(bin, args, { stdio: ["ignore", "pipe", "ignore"] });
      const stop = () => {
        child.kill("SIGKILL");
      };
      signal?.addEventListener("abort", stop, { once: true });
      const closed = new Promise<number | null>((resolve) => {
        child.once("error", () => resolve(null));
        child.once("close", resolve);
      });
      try {
        for await (const frame of readIvf(child.stdout)) {
          signal?.throwIfAborted();
          this.selected = mode;
          emitted = true;
          yield frame;
        }
        if ((await closed) !== 0) throw new Error("Encoder exited unsuccessfully");
        return;
      } catch (error) {
        signal?.throwIfAborted();
        if (emitted || mode === this.modes.at(-1))
          throw new Error(mode + " capture failed", { cause: error });
      } finally {
        signal?.removeEventListener("abort", stop);
        stop();
        child.stdout.destroy();
        await closed;
      }
    }
  }
}
