/** Existing video source for server-side HTTP analysis (no local seek/decode). */

type VideoInput = string | Blob | Uint8Array | ArrayBuffer;
import type { Frame, Source } from "./frame.js";

export interface ExistingVideoOptions {
  /** Start offset in seconds. */
  start?: number;
  /** Maximum duration to analyse in seconds. */
  duration?: number;
  /** MIME type when uploading raw bytes (e.g. `"video/mp4"`). */
  contentType?: string;
  /** Filename sent in multipart uploads. */
  filename?: string;
}

/**
 * An existing video (remote URL, `File`/`Blob`, or raw bytes) analysed over HTTP.
 *
 * Pass to {@link Session} to upload or reference the video via `POST /v1/watch_videos`
 * instead of decoding frames locally on a `<video>` element.
 */
export class ExistingVideo implements Source {
  readonly live = false;
  readonly start: number | undefined;
  readonly duration: number | undefined;
  readonly contentType: string | undefined;
  readonly filename: string | undefined;

  constructor(
    readonly source: VideoInput,
    opts: ExistingVideoOptions = {},
  ) {
    this.start = opts.start;
    this.duration = opts.duration;
    this.contentType = opts.contentType;
    this.filename = opts.filename;
  }

  frames(_fps: number, _signal: AbortSignal): AsyncIterable<Frame> {
    throw new TypeError("ExistingVideo is analysed server-side over HTTP, not decoded locally");
  }

  toString(): string {
    const label =
      typeof this.source === "string"
        ? JSON.stringify(this.source)
        : `<${this.source instanceof ArrayBuffer ? this.source.byteLength : "size" in this.source ? this.source.size : this.source.byteLength} bytes>`;
    return `ExistingVideo(${label})`;
  }
}
