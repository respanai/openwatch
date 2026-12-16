/**
 * Frames from an HTML `<video>` element, encoded to JPEG in the browser.
 *
 * Two modes:
 *
 * - `"playback"` (live): samples the video as it plays, at `fps`, with
 *   `t = video.currentTime`, so answers line up with the playhead. Paused
 *   video produces no frames; the source ends when the video ends. Frame times
 *   must increase, so after a seek backwards no frames are sent until playback
 *   passes the last time already sent.
 * - `"seek"` (exhaustive): steps through the whole video (or `[start, end)`) by
 *   seeking, one frame every `1 / fps` seconds of video time, as fast as the
 *   session consumes them. Use it on an uploaded file to analyse every frame,
 *   then render answers in sync with playback by `t`. It drives the element it
 *   is given, so use a separate element (see {@link VideoElementSource.fromFile})
 *   rather than the one the user watches.
 */

import { monotonic, now, sleep } from "../internal/async.js";
import type { Frame, Source } from "./frame.js";

export type VideoSourceMode = "playback" | "seek";

/** Encodes the current video frame. The default draws to a canvas and makes a JPEG. */
export type FrameEncoder = (
  video: HTMLVideoElement,
  width: number,
  height: number,
  quality: number,
) => Promise<Blob>;

export interface VideoElementSourceOptions {
  /** `"playback"` (live, the default) or `"seek"` (exhaustive). */
  mode?: VideoSourceMode;
  /** Frames are scaled down to at most this width, keeping the aspect ratio. Default 1280. */
  maxWidth?: number;
  /** JPEG quality, 0 to 1. Default 0.85. */
  quality?: number;
  /** Seek mode: first frame time in seconds. Default 0. */
  start?: number;
  /** Seek mode: stop before this time in seconds. Default: the video's duration. */
  end?: number;
  /** Seek mode: seconds to wait for one seek before failing. Default 10. */
  seekTimeout?: number;
  /** Custom encoder (e.g. WebCodecs). Must return a JPEG or PNG `Blob`. */
  encode?: FrameEncoder;
}

const HAVE_METADATA = 1;
const HAVE_CURRENT_DATA = 2;

/** Resolve on the first of `events` from `target`, or reject on abort / timeout. */
function once(
  target: EventTarget,
  events: readonly string[],
  signal: AbortSignal,
  timeout?: number,
): Promise<string> {
  return new Promise((resolve, reject) => {
    const handlers = events.map((name) => [name, () => finish(() => resolve(name))] as const);
    const onAbort = () => finish(() => reject(signal.reason));
    const timer =
      timeout === undefined
        ? undefined
        : setTimeout(
            () =>
              finish(() =>
                reject(new Error(`timed out after ${timeout}s waiting for ${events.join("/")}`)),
              ),
            timeout * 1000,
          );
    function finish(then: () => void): void {
      for (const [name, handler] of handlers) target.removeEventListener(name, handler);
      signal.removeEventListener("abort", onAbort);
      if (timer !== undefined) clearTimeout(timer);
      then();
    }
    if (signal.aborted) {
      onAbort();
      return;
    }
    for (const [name, handler] of handlers) target.addEventListener(name, handler);
    signal.addEventListener("abort", onAbort);
  });
}

/** The default encoder: draw to a (reused) canvas and encode a JPEG. */
function canvasEncoder(): FrameEncoder {
  let canvas: OffscreenCanvas | HTMLCanvasElement | null = null;
  return async (video, width, height, quality) => {
    if (!canvas || canvas.width !== width || canvas.height !== height) {
      if (typeof OffscreenCanvas !== "undefined") {
        canvas = new OffscreenCanvas(width, height);
      } else {
        canvas = document.createElement("canvas");
        canvas.width = width;
        canvas.height = height;
      }
    }
    const ctx = canvas.getContext("2d");
    if (!ctx || !("drawImage" in ctx)) throw new Error("could not get a 2D canvas context");
    ctx.drawImage(video, 0, 0, width, height);
    if ("convertToBlob" in canvas) return canvas.convertToBlob({ type: "image/jpeg", quality });
    const element = canvas;
    return new Promise((resolve, reject) =>
      element.toBlob(
        (blob) => (blob ? resolve(blob) : reject(new Error("canvas.toBlob returned no image"))),
        "image/jpeg",
        quality,
      ),
    );
  };
}

/** Frames from an `HTMLVideoElement`. See the module notes for the two modes. */
export class VideoElementSource implements Source {
  readonly mode: VideoSourceMode;
  readonly maxWidth: number;
  readonly quality: number;
  private readonly opts: VideoElementSourceOptions;

  constructor(
    readonly video: HTMLVideoElement,
    opts: VideoElementSourceOptions = {},
  ) {
    this.mode = opts.mode ?? "playback";
    if (this.mode !== "playback" && this.mode !== "seek") {
      throw new RangeError(`mode must be 'playback' or 'seek', got ${String(this.mode)}`);
    }
    this.maxWidth = opts.maxWidth ?? 1280;
    this.quality = opts.quality ?? 0.85;
    this.opts = opts;
  }

  /**
   * An exhaustive (seek mode) source over a video file or blob, on a hidden
   * element of its own. The object URL lives only while frames are read.
   */
  static fromFile(
    file: Blob,
    opts: Omit<VideoElementSourceOptions, "mode"> = {},
  ): VideoElementSource {
    const video = document.createElement("video");
    video.muted = true;
    video.playsInline = true;
    video.preload = "auto";
    const source = new VideoElementSource(video, { ...opts, mode: "seek" });
    source.file = file;
    return source;
  }

  /**
   * A live source over a browser `MediaStream` (e.g. `getUserMedia()` webcam or
   * WebRTC `RTCPeerConnection` remote camera track), on a hidden element of its own.
   * Stopping the session detaches the element without stopping the caller's tracks.
   */
  static fromMediaStream(
    stream: MediaStream,
    opts: Omit<VideoElementSourceOptions, "mode"> = {},
  ): VideoElementSource {
    const video = document.createElement("video");
    video.muted = true;
    video.playsInline = true;
    video.autoplay = true;
    const source = new VideoElementSource(video, { ...opts, mode: "playback" });
    source.mediaStream = stream;
    return source;
  }

  private file: Blob | null = null;
  private mediaStream: MediaStream | null = null;

  get live(): boolean {
    return this.mode === "playback";
  }

  /** Output size for the current video, scaled to `maxWidth`. */
  size(): [width: number, height: number] {
    const { videoWidth, videoHeight } = this.video;
    if (!videoWidth || !videoHeight) throw new Error("the video has no dimensions yet");
    const scale = Math.min(1, this.maxWidth / videoWidth);
    return [Math.round(videoWidth * scale), Math.round(videoHeight * scale)];
  }

  async *frames(fps: number, signal: AbortSignal): AsyncGenerator<Frame> {
    let url: string | null = null;
    if (this.file) {
      url = URL.createObjectURL(this.file);
      this.video.src = url;
      this.video.load();
    } else if (this.mediaStream) {
      this.video.srcObject = this.mediaStream;
      await this.video.play();
    }
    try {
      if (this.video.readyState < HAVE_METADATA) {
        await once(this.video, ["loadedmetadata"], signal);
      }
      const encode = this.opts.encode ?? canvasEncoder();
      yield* this.mode === "seek"
        ? this.seekFrames(fps, signal, encode)
        : this.playbackFrames(fps, signal, encode);
    } catch (error) {
      if (!signal.aborted) throw error;
    } finally {
      if (url) {
        this.video.removeAttribute("src");
        this.video.load();
        URL.revokeObjectURL(url);
      } else if (this.mediaStream) {
        this.video.pause();
        this.video.srcObject = null;
      }
    }
  }

  private async frame(t: number, index: number, encode: FrameEncoder): Promise<Frame> {
    const [width, height] = this.size();
    const data = await encode(this.video, width, height, this.quality);
    const contentType = data.type === "image/png" ? "image/png" : "image/jpeg";
    return { data, t, index, contentType, capturedAt: now(), width, height };
  }

  private async *playbackFrames(
    fps: number,
    signal: AbortSignal,
    encode: FrameEncoder,
  ): AsyncGenerator<Frame> {
    const step = 1 / fps;
    let lastT: number | null = null;
    let index = 0;
    while (!signal.aborted) {
      const video = this.video;
      if (video.ended) return;
      if (video.paused || video.readyState < HAVE_CURRENT_DATA) {
        const event = await once(video, ["play", "playing", "canplay", "seeked", "ended"], signal);
        if (event === "ended") return;
        continue;
      }
      const t = Math.round(video.currentTime * 1e6) / 1e6;
      const due = lastT === null ? t : lastT + step;
      if (t < due - 1e-3) {
        // Wait (in wall time) until the playhead reaches the next sample.
        const wait = Math.min(step, Math.max(0.005, (due - t) / (video.playbackRate || 1)));
        await sleep(wait, signal);
        continue;
      }
      const started = monotonic();
      const frame = await this.frame(t, index, encode);
      lastT = t;
      index += 1;
      yield frame;
      // Encoding takes time too; never spin faster than the sampling rate.
      const spent = monotonic() - started;
      if (spent < step / 4) await sleep(step / 4 - spent, signal);
    }
  }

  private async *seekFrames(
    fps: number,
    signal: AbortSignal,
    encode: FrameEncoder,
  ): AsyncGenerator<Frame> {
    const video = this.video;
    video.pause();
    const start = this.opts.start ?? 0;
    const end = this.opts.end ?? video.duration;
    if (!Number.isFinite(end)) {
      throw new Error("the video's duration is unknown; pass `end` (seconds)");
    }
    const timeout = this.opts.seekTimeout ?? 10;
    for (let index = 0; ; index += 1) {
      const t = Math.round((start + index / fps) * 1e6) / 1e6;
      if (t >= end - 1e-6 || signal.aborted) return;
      if (Math.abs(video.currentTime - t) > 1e-6) {
        // Setting the time it already has fires no `seeked`, so only seek when it differs.
        const seeked = once(video, ["seeked"], signal, timeout);
        video.currentTime = t;
        await seeked;
      }
      if (video.readyState < HAVE_CURRENT_DATA) {
        await once(video, ["loadeddata", "canplay"], signal, timeout);
      }
      yield await this.frame(t, index, encode);
    }
  }

  toString(): string {
    return `VideoElementSource(mode=${this.mode})`;
  }
}
