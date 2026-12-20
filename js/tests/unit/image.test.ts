import { describe, expect, it } from "vitest";
import { imageBytes, sniffImageType } from "../../src/index.js";
import { JPEG, PNG, jpeg } from "../fakes/images.js";

it("identifies encoded images and rejects unknown data", () => {
  expect(sniffImageType(JPEG)).toBe("image/jpeg");
  expect(sniffImageType(PNG)).toBe("image/png");
  expect(sniffImageType(new TextEncoder().encode("RIFF....WEBP"))).toBe("image/webp");
  expect(() => sniffImageType(new Uint8Array())).toThrow(TypeError);
});

describe("imageBytes multi-format frame adapters", () => {
  it("accepts Uint8Array, ArrayBuffer, ArrayBufferView, Blob, OffscreenCanvas, HTMLCanvasElement, HTMLVideoElement, ImageBitmap, and VideoFrame", async () => {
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

it.each([
  ["GIF89a", "image/gif"],
  ["GIF87a", "image/gif"],
  ["BM", "image/bmp"],
  ["II*\0", "image/tiff"],
  ["MM\0*", "image/tiff"],
  ["....ftypavif", "image/avif"],
  ["....ftypheic", "image/heic"],
  ["....ftypmif1", "image/heif"],
])("detects image magic %s", (magic, expected) => {
  expect(sniffImageType(new TextEncoder().encode(magic))).toBe(expected);
});
