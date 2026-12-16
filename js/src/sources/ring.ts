/**
 * A time-indexed buffer of recent frames.
 *
 * The Span-03 server stores no frames, so the ring buffer is how on-demand
 * models (vision LLMs, SAM) get to see the moments around an event, including
 * frames from before it fired.
 */

import { Deferred, sleep } from "../internal/async.js";
import { frameBytes, type Frame } from "./frame.js";

/** Keeps the last `seconds` of frames, capped at `maxBytes`. */
export class RingBuffer {
  private readonly frames: Frame[] = [];
  private bytes = 0;
  private closed = false;
  private waiters: { t: number; done: Deferred }[] = [];

  constructor(
    readonly seconds = 10,
    readonly maxBytes = 64 * 1024 * 1024,
  ) {
    if (seconds <= 0) throw new RangeError("seconds must be positive");
  }

  get length(): number {
    return this.frames.length;
  }

  get latest(): Frame | null {
    return this.frames.at(-1) ?? null;
  }

  /** `[oldest t, newest t]` currently held. */
  get span(): [number, number] | null {
    if (!this.frames.length) return null;
    return [this.frames[0]!.t, this.frames.at(-1)!.t];
  }

  add(frame: Frame): void {
    const newest = this.frames.at(-1);
    if (newest && frame.t <= newest.t) return; // keep the buffer sorted by t
    this.frames.push(frame);
    this.bytes += frameBytes(frame);
    while (
      this.frames.length &&
      (frame.t - this.frames[0]!.t > this.seconds || this.bytes > this.maxBytes)
    ) {
      this.bytes -= frameBytes(this.frames.shift()!);
    }
    this.wake();
  }

  /** The newest frame at or before `t`. */
  at(t: number): Frame | null {
    let found: Frame | null = null;
    for (const frame of this.frames) {
      if (frame.t > t) break;
      found = frame;
    }
    return found;
  }

  /** Frames with `start <= t <= end` that are still held. */
  window(start: number, end: number): Frame[] {
    return this.frames.filter((f) => start <= f.t && f.t <= end);
  }

  /**
   * Frames in `[start, end]`, waiting for frames up to `end` to arrive.
   * Returns early when the source ends or after `maxWait` seconds.
   */
  async clip(start: number, end: number, opts: { maxWait?: number } = {}): Promise<Frame[]> {
    if (!(this.closed || this.reached(end))) {
      const done = new Deferred();
      this.waiters.push({ t: end, done });
      if (opts.maxWait === undefined) {
        await done.promise;
      } else {
        const timer = new AbortController();
        await Promise.race([
          done.promise,
          sleep(opts.maxWait, timer.signal).catch(() => undefined),
        ]);
        timer.abort();
      }
    }
    return this.window(start, end);
  }

  /** Mark the source as ended; pending {@link clip} calls return. */
  close(): void {
    this.closed = true;
    this.wake();
  }

  private reached(t: number): boolean {
    const latest = this.latest;
    return latest !== null && latest.t >= t;
  }

  private wake(): void {
    this.waiters = this.waiters.filter(({ t, done }) => {
      if (done.settled) return false;
      if (this.closed || this.reached(t)) {
        done.resolve();
        return false;
      }
      return true;
    });
  }
}
