import { describe, expect, it } from "vitest";
import {
  FrameBus,
  Images,
  RingBuffer,
  VideoElementSource,
  imageSize,
  type Frame,
  type FrameEncoder,
} from "../../src/index.js";
import { JPEG, PNG, jpeg } from "../fakes/span03.js";

const frame = (t: number, data: Uint8Array = JPEG): Frame => ({
  data,
  t,
  index: Math.round(t * 10),
  contentType: "image/jpeg",
  capturedAt: 0,
});

async function collect(iterable: AsyncIterable<Frame>, limit = Infinity): Promise<Frame[]> {
  const out: Frame[] = [];
  for await (const f of iterable) {
    out.push(f);
    if (out.length >= limit) break;
  }
  return out;
}

describe("imageSize", () => {
  it("reads JPEG and PNG headers", () => {
    expect(imageSize(jpeg(640, 360))).toEqual([640, 360]);
    const png = new Uint8Array(PNG);
    png.set([0, 0, 2, 128, 0, 0, 1, 104], 16);
    expect(imageSize(png)).toEqual([640, 360]);
    expect(() => imageSize(new Uint8Array([1, 2, 3]))).toThrow(/JPEG, PNG or WebP/);
  });
});

describe("Images", () => {
  it("times frames by index and fps", async () => {
    const frames = await collect(
      new Images([JPEG, PNG, new Blob([JPEG])]).frames(5, new AbortController().signal),
    );
    expect(frames.map((f) => [f.t, f.index, f.contentType])).toEqual([
      [0, 0, "image/jpeg"],
      [0.2, 1, "image/png"],
      [0.4, 2, "image/jpeg"],
    ]);
  });
});

describe("RingBuffer", () => {
  it("keeps the last seconds of frames, sorted", () => {
    const ring = new RingBuffer(1);
    for (const t of [0, 0.5, 0.4, 1, 1.6]) ring.add(frame(t));
    expect(ring.span).toEqual([1, 1.6]);
    expect(ring.at(1.2)?.t).toBe(1);
    expect(ring.at(0.1)).toBeNull();
    expect(ring.window(0, 1.5).map((f) => f.t)).toEqual([1]);
  });

  it("caps memory", () => {
    const ring = new RingBuffer(100, JPEG.length * 2);
    for (const t of [0, 1, 2, 3]) ring.add(frame(t));
    expect(ring.length).toBe(2);
  });

  it("waits for future frames in clip()", async () => {
    const ring = new RingBuffer(10);
    ring.add(frame(0));
    const clip = ring.clip(0, 0.4);
    ring.add(frame(0.2));
    ring.add(frame(0.4));
    expect((await clip).map((f) => f.t)).toEqual([0, 0.2, 0.4]);
    const late = ring.clip(0, 5, { maxWait: 0.05 });
    expect((await late).length).toBe(3);
    const closed = ring.clip(0, 9);
    ring.close();
    expect((await closed).length).toBe(3);
  });
});

describe("FrameBus", () => {
  it("fans out with per-subscription rates and drops for 'latest'", async () => {
    const images = Array.from({ length: 10 }, () => JPEG);
    const bus = new FrameBus(new Images(images), 10);
    const all = bus.subscribe("all", { maxsize: 2 });
    const slow = bus.subscribe("all", { fps: 5, maxsize: 100 });
    const latest = bus.subscribe("latest");
    const running = bus.run(new AbortController().signal);
    const got: number[] = [];
    for (let f = await all.get(); f; f = await all.get()) got.push(f.t);
    await running;
    expect(got).toEqual([0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9]);
    const halves: number[] = [];
    for (let f = await slow.get(); f; f = await slow.get()) halves.push(f.t);
    expect(halves).toEqual([0, 0.2, 0.4, 0.6, 0.8]);
    expect((await latest.get())?.t).toBe(0.9);
    expect(latest.takeDropped()).toBe(9);
    expect(await latest.get()).toBeNull();
    expect(bus.framesIn).toBe(10);
  });

  it("passes source errors to readers", async () => {
    async function* broken(): AsyncGenerator<Uint8Array> {
      yield JPEG;
      throw new Error("boom");
    }
    const bus = new FrameBus(new Images(broken()), 5);
    const sub = bus.subscribe("all");
    await expect(bus.run(new AbortController().signal)).rejects.toThrow("boom");
    expect((await sub.get())?.t).toBe(0);
    await expect(sub.get()).rejects.toThrow("boom");
  });
});

/** Enough of an HTMLVideoElement for the source: time, readiness and events. */
class FakeVideo extends EventTarget {
  videoWidth = 1920;
  videoHeight = 1080;
  duration = 1;
  readyState = 4;
  paused = true;
  ended = false;
  playbackRate = 1;
  seeks: number[] = [];
  private time = 0;

  get currentTime(): number {
    return this.time;
  }

  set currentTime(t: number) {
    this.time = t;
    this.seeks.push(t);
    setTimeout(() => this.dispatchEvent(new Event("seeked")), 1);
  }

  /** Playback: advance the playhead without a seek. */
  advance(t: number): void {
    this.time = t;
  }

  pause(): void {
    this.paused = true;
  }

  play(): void {
    this.paused = false;
    this.dispatchEvent(new Event("play"));
  }

  finish(): void {
    this.ended = true;
    this.paused = true;
    this.dispatchEvent(new Event("ended"));
  }
}

const encoder: FrameEncoder = async (_video, width, height) =>
  new Blob([jpeg(width, height)], { type: "image/jpeg" });

describe("VideoElementSource", () => {
  it("extracts every frame by seeking in seek mode", async () => {
    const video = new FakeVideo();
    const source = new VideoElementSource(video as unknown as HTMLVideoElement, {
      mode: "seek",
      encode: encoder,
    });
    expect(source.live).toBe(false);
    const frames = await collect(source.frames(5, new AbortController().signal));
    expect(frames.map((f) => f.t)).toEqual([0, 0.2, 0.4, 0.6, 0.8]);
    expect(frames.map((f) => [f.width, f.height])[0]).toEqual([1280, 720]);
    expect(frames[0]!.contentType).toBe("image/jpeg");
    expect(video.seeks).toEqual([0.2, 0.4, 0.6, 0.8]); // already at 0: no seek
  });

  it("honours start and end", async () => {
    const video = new FakeVideo();
    video.duration = 10;
    const source = new VideoElementSource(video as unknown as HTMLVideoElement, {
      mode: "seek",
      start: 2,
      end: 3,
      maxWidth: 640,
      encode: encoder,
    });
    const frames = await collect(source.frames(2, new AbortController().signal));
    expect(frames.map((f) => [f.t, f.width, f.height])).toEqual([
      [2, 640, 360],
      [2.5, 640, 360],
    ]);
  });

  it("fails clearly when the duration is unknown", async () => {
    const video = new FakeVideo();
    video.duration = Infinity;
    const source = new VideoElementSource(video as unknown as HTMLVideoElement, {
      mode: "seek",
      encode: encoder,
    });
    await expect(collect(source.frames(5, new AbortController().signal))).rejects.toThrow(/end/);
  });

  it("samples a playing video at the playhead and stops when it ends", async () => {
    const video = new FakeVideo();
    const source = new VideoElementSource(video as unknown as HTMLVideoElement, {
      encode: encoder,
    });
    expect(source.live).toBe(true);
    const controller = new AbortController();
    const reading = collect(source.frames(5, controller.signal));
    await new Promise((r) => setTimeout(r, 20)); // paused: nothing yet
    video.play();
    for (const t of [0.1, 0.25, 0.32, 0.5, 0.71]) {
      await new Promise((r) => setTimeout(r, 70));
      video.advance(t);
    }
    await new Promise((r) => setTimeout(r, 70));
    video.finish();
    const frames = await reading;
    const times = frames.map((f) => f.t);
    expect(times[0]).toBe(0);
    expect(times).toEqual([...times].sort((a, b) => a - b));
    for (let i = 1; i < times.length; i += 1) {
      expect(times[i]! - times[i - 1]!).toBeGreaterThanOrEqual(0.2 - 1e-3);
    }
    expect(times.at(-1)).toBe(0.71);
  });

  it("ends promptly on abort", async () => {
    const video = new FakeVideo();
    const source = new VideoElementSource(video as unknown as HTMLVideoElement, {
      encode: encoder,
    });
    const controller = new AbortController();
    const reading = collect(source.frames(5, controller.signal));
    setTimeout(() => controller.abort(), 20);
    expect(await reading).toEqual([]);
  });
});

describe("imageBytes multi-format frame adapters", () => {
  it("accepts Uint8Array, ArrayBuffer, ArrayBufferView, Blob, OffscreenCanvas, HTMLCanvasElement, HTMLVideoElement, ImageBitmap, and VideoFrame", async () => {
    const { imageBytes } = await import("../../src/index.js");
    const sample = jpeg(32, 32);

    expect(await imageBytes(sample)).toEqual(sample);
    expect(await imageBytes(sample.buffer.slice(0))).toEqual(sample);
    expect(
      await imageBytes(new DataView(sample.buffer, sample.byteOffset, sample.byteLength)),
    ).toEqual(sample);
    expect(await imageBytes(new Blob([sample], { type: "image/jpeg" }))).toEqual(sample);

    // OffscreenCanvas structural mock
    const offscreen = {
      width: 32,
      height: 32,
      async convertToBlob() {
        return new Blob([sample], { type: "image/jpeg" });
      },
    };
    expect(await imageBytes(offscreen)).toEqual(sample);

    // HTMLCanvasElement structural mock
    const htmlCanvas = {
      width: 32,
      height: 32,
      toBlob(cb: (b: Blob | null) => void) {
        cb(new Blob([sample], { type: "image/jpeg" }));
      },
    };
    expect(await imageBytes(htmlCanvas)).toEqual(sample);

    // HTMLVideoElement, ImageBitmap, and VideoFrame draw via OffscreenCanvas
    const prevOffscreen = (globalThis as Record<string, unknown>)["OffscreenCanvas"];
    const drawn: unknown[] = [];
    (globalThis as Record<string, unknown>)["OffscreenCanvas"] = class FakeOffscreen {
      constructor(
        public width: number,
        public height: number,
      ) {}
      getContext() {
        return {
          drawImage(src: unknown) {
            drawn.push(src);
          },
        };
      }
      async convertToBlob() {
        return new Blob([sample], { type: "image/jpeg" });
      }
    };
    try {
      const video = { videoWidth: 32, videoHeight: 32 };
      const bitmap = { width: 32, height: 32, close() {} };
      const videoFrame = { codedWidth: 32, codedHeight: 32, close() {} };
      expect(await imageBytes(video)).toEqual(sample);
      expect(await imageBytes(bitmap)).toEqual(sample);
      expect(await imageBytes(videoFrame)).toEqual(sample);
      expect(drawn).toEqual([video, bitmap, videoFrame]);
    } finally {
      if (prevOffscreen === undefined) {
        delete (globalThis as Record<string, unknown>)["OffscreenCanvas"];
      } else {
        (globalThis as Record<string, unknown>)["OffscreenCanvas"] = prevOffscreen;
      }
    }
  });
});
