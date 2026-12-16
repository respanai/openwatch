/** A source made of already-encoded images. */

import type { FrameData } from "../client/client.js";
import { monotonic, now, sleep } from "../internal/async.js";
import { contentTypeFor, isFrame, type Frame, type Source } from "./frame.js";

export type ImageInput = FrameData | Frame;

/**
 * Any (async) iterable of JPEG/PNG images (`Blob`, `Uint8Array`, `ArrayBuffer`)
 * or {@link Frame} objects. `t` is `index / fps` unless a frame carries its own.
 *
 * With `realtime: true` images are released at their `t` cadence and the source
 * behaves like a camera (`live`). This is useful for tests and demos.
 */
export class Images implements Source {
  readonly realtime: boolean;

  constructor(
    private readonly images: Iterable<ImageInput> | AsyncIterable<ImageInput>,
    opts: { realtime?: boolean } = {},
  ) {
    this.realtime = opts.realtime ?? false;
  }

  get live(): boolean {
    return this.realtime;
  }

  async *frames(fps: number, signal: AbortSignal): AsyncGenerator<Frame> {
    const started = monotonic();
    let index = 0;
    for await (const image of this.images) {
      if (signal.aborted) return;
      let frame: Frame = isFrame(image)
        ? image
        : {
            data: image,
            t: Math.round((index / fps) * 1e6) / 1e6,
            index,
            contentType: await contentTypeFor(image),
            capturedAt: now(),
          };
      if (this.realtime) {
        const delay = started + frame.t - monotonic();
        if (delay > 0) {
          try {
            await sleep(delay, signal);
          } catch {
            return;
          }
        }
        frame = { ...frame, capturedAt: now() };
      }
      index += 1;
      yield frame;
    }
  }

  toString(): string {
    return `Images(realtime=${this.realtime})`;
  }
}
