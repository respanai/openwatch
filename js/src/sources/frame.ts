/** Frames and the source protocol. */

import { imageBytes, sniffImageType, type FrameData, type ImageType } from "../client/image.js";
import { now } from "../internal/async.js";

/**
 * One encoded video frame.
 *
 * `t` is the frame's time in seconds: video time for files, seconds since the
 * stream started for live sources. `capturedAt` is the wall-clock time (seconds)
 * the frame was produced, used to measure lag. `width`/`height` are known for
 * frames a source encoded itself; otherwise they are read from the image header.
 */
export interface Frame {
  data: FrameData;
  t: number;
  index: number;
  contentType: ImageType;
  capturedAt: number;
  width?: number;
  height?: number;
}

/**
 * Anything that yields frames at a requested rate.
 *
 * `live` sources produce frames in real time (cameras, playing video); other
 * sources (files, image lists) produce them as fast as they are consumed. The
 * session aborts `signal` when it stops; sources should end promptly then.
 */
export interface Source {
  readonly live: boolean;
  frames(fps: number, signal: AbortSignal): AsyncIterable<Frame>;
}

export function makeFrame(
  init: Omit<Frame, "capturedAt" | "contentType"> &
    Partial<Pick<Frame, "capturedAt" | "contentType">>,
): Frame {
  return { contentType: "image/jpeg", capturedAt: now(), ...init };
}

export function isFrame(value: unknown): value is Frame {
  return (
    typeof value === "object" &&
    value !== null &&
    "data" in value &&
    "t" in value &&
    "index" in value
  );
}

function u32(bytes: Uint8Array, at: number): number {
  return (
    ((bytes[at]! << 24) | (bytes[at + 1]! << 16) | (bytes[at + 2]! << 8) | bytes[at + 3]!) >>> 0
  );
}

function u16(bytes: Uint8Array, at: number): number {
  return (bytes[at]! << 8) | bytes[at + 1]!;
}

/** `[width, height]` of a JPEG, PNG or WebP from its header, without decoding. */
export function imageSize(bytes: Uint8Array): [width: number, height: number] {
  const png = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
  if (bytes.length >= 24 && png.every((b, i) => bytes[i] === b)) {
    return [u32(bytes, 16), u32(bytes, 20)];
  }
  if (
    bytes.length >= 30 &&
    bytes[0] === 0x52 &&
    bytes[1] === 0x49 &&
    bytes[2] === 0x46 &&
    bytes[3] === 0x46 &&
    bytes[8] === 0x57 &&
    bytes[9] === 0x45 &&
    bytes[10] === 0x42 &&
    bytes[11] === 0x50
  ) {
    const chunk = String.fromCharCode(bytes[12]!, bytes[13]!, bytes[14]!, bytes[15]!);
    if (chunk === "VP8X") {
      const w = 1 + (bytes[24]! | (bytes[25]! << 8) | (bytes[26]! << 16));
      const h = 1 + (bytes[27]! | (bytes[28]! << 8) | (bytes[29]! << 16));
      return [w, h];
    }
    if (chunk === "VP8 " && bytes[23] === 0x9d && bytes[24] === 0x01 && bytes[25] === 0x2a) {
      const w = (bytes[26]! | (bytes[27]! << 8)) & 0x3fff;
      const h = (bytes[28]! | (bytes[29]! << 8)) & 0x3fff;
      return [w, h];
    }
    if (chunk === "VP8L" && bytes[20] === 0x2f) {
      const bits = (bytes[21]! | (bytes[22]! << 8) | (bytes[23]! << 16) | (bytes[24]! << 24)) >>> 0;
      return [1 + (bits & 0x3fff), 1 + ((bits >>> 14) & 0x3fff)];
    }
  }
  if (bytes[0] === 0xff && bytes[1] === 0xd8) {
    let i = 2;
    while (i + 9 < bytes.length) {
      if (bytes[i] !== 0xff) {
        i += 1;
        continue;
      }
      const marker = bytes[i + 1]!;
      if (marker === 0xd8 || marker === 0x01 || (marker >= 0xd0 && marker <= 0xd7)) {
        i += 2;
        continue;
      }
      const length = u16(bytes, i + 2);
      if (marker >= 0xc0 && marker <= 0xcf && ![0xc4, 0xc8, 0xcc].includes(marker)) {
        return [u16(bytes, i + 7), u16(bytes, i + 5)];
      }
      i += 2 + length;
    }
  }
  throw new TypeError("cannot read image size: not a JPEG, PNG or WebP with a valid header");
}

/** `[width, height]` of a frame: from the frame when known, else from its image header. */
export async function frameSize(frame: Frame): Promise<[width: number, height: number]> {
  if (frame.width && frame.height) return [frame.width, frame.height];
  return imageSize(await imageBytes(frame.data));
}

/** The byte length of a frame's data. */
export function frameBytes(frame: Frame): number {
  const data = frame.data;
  if (data instanceof ArrayBuffer) return data.byteLength;
  if (ArrayBuffer.isView(data)) return data.byteLength;
  if ("size" in data && typeof data.size === "number") return data.size;
  return 0;
}

/** A content type for `data`, read from a Blob's type or the bytes. */
export async function contentTypeFor(data: FrameData): Promise<ImageType> {
  if (typeof Blob !== "undefined" && data instanceof Blob) {
    if (data.type === "image/jpeg" || data.type === "image/png" || data.type === "image/webp") {
      return data.type;
    }
    return sniffImageType(new Uint8Array(await data.slice(0, 12).arrayBuffer()));
  }
  return sniffImageType(await imageBytes(data));
}
