/**
 * Read a source once and fan frames out to several consumers.
 *
 * Each subscription has its own rate and delivery policy:
 *
 * - `"latest"`: a one-frame slot. A newer frame replaces an unread one and the
 *   replacement is counted as a drop. Used for live consumers that must stay
 *   current.
 * - `"all"`: a bounded queue. When it is full the bus waits (backpressure). Used
 *   for exhaustive processing of files.
 *
 * With `pace` frames are released at their own `t` cadence, which turns a file
 * into a simulated live feed (`replay_realtime`).
 */

import { Deferred, monotonic, now, sleep } from "../internal/async.js";
import type { Frame, Source } from "./frame.js";

export type DeliveryPolicy = "latest" | "all";

const EPSILON = 1e-6;

/** One consumer's view of the bus. */
export class Subscription {
  droppedTotal = 0;
  private readonly items: Frame[] = [];
  private readonly maxsize: number;
  private finished = false;
  private failure: { error: unknown } | null = null;
  private dropped = 0;
  private nextT: number | null = null;
  private itemWaiter: Deferred | null = null;
  private spaceWaiter: Deferred | null = null;

  constructor(
    readonly policy: DeliveryPolicy,
    readonly fps: number | null,
    maxsize: number,
  ) {
    if (fps !== null && fps <= 0) throw new RangeError("fps must be positive");
    this.maxsize = Math.max(1, maxsize);
  }

  private wants(frame: Frame): boolean {
    if (this.fps === null) return true;
    if (this.nextT !== null && frame.t < this.nextT - EPSILON) return false;
    this.nextT = frame.t + 1 / this.fps;
    return true;
  }

  get closed(): boolean {
    return this.finished;
  }

  /** Called by {@link FrameBus} for each frame. */
  async deliver(frame: Frame): Promise<void> {
    if (!this.wants(frame)) return;
    if (this.policy === "latest") {
      if (this.items.length) {
        this.items.length = 0;
        this.dropped += 1;
        this.droppedTotal += 1;
      }
    } else {
      while (this.items.length >= this.maxsize && !this.finished) {
        this.spaceWaiter ??= new Deferred();
        await this.spaceWaiter.promise;
      }
      if (this.finished) return;
    }
    this.items.push(frame);
    this.wake("item");
  }

  /** Called by {@link FrameBus} when the source ends (or fails, with `failure.error`). */
  finish(failure: { error: unknown } | null = null): void {
    this.finished = true;
    this.failure = failure;
    this.wake("item");
    this.wake("space");
  }

  private wake(which: "item" | "space"): void {
    const waiter = which === "item" ? this.itemWaiter : this.spaceWaiter;
    if (which === "item") this.itemWaiter = null;
    else this.spaceWaiter = null;
    waiter?.resolve();
  }

  /** Next frame, or `null` once the bus has ended and nothing is left. */
  async get(): Promise<Frame | null> {
    while (!this.items.length && !this.finished) {
      this.itemWaiter ??= new Deferred();
      await this.itemWaiter.promise;
    }
    const frame = this.items.shift();
    if (frame !== undefined) {
      this.wake("space");
      return frame;
    }
    if (this.failure !== null) throw this.failure.error;
    return null;
  }

  /** The newest frame already waiting, without blocking (older ones count as dropped). */
  poll(): Frame | null {
    const frame = this.items.pop();
    if (frame === undefined) return null;
    this.dropped += this.items.length;
    this.droppedTotal += this.items.length;
    this.items.length = 0;
    this.wake("space");
    return frame;
  }

  /** Frames dropped since the last call. */
  takeDropped(): number {
    const dropped = this.dropped;
    this.dropped = 0;
    return dropped;
  }

  /** Stop receiving frames. A producer blocked on a full `"all"` queue is released. */
  close(): void {
    this.finish();
  }
}

/** Reads `source` at `fps` and delivers each frame to every subscription. */
export class FrameBus {
  framesIn = 0;
  private readonly subscriptions: Subscription[] = [];
  private readonly listeners: ((frame: Frame) => void)[] = [];

  constructor(
    readonly source: Source,
    readonly fps: number,
    readonly opts: { pace?: boolean } = {},
  ) {
    if (fps <= 0) throw new RangeError("fps must be positive");
  }

  subscribe(
    policy: DeliveryPolicy = "latest",
    opts: { fps?: number | null; maxsize?: number } = {},
  ): Subscription {
    const subscription = new Subscription(policy, opts.fps ?? null, opts.maxsize ?? 8);
    this.subscriptions.push(subscription);
    return subscription;
  }

  /** Call `listener(frame)` synchronously for every frame (e.g. a ring buffer). */
  addListener(listener: (frame: Frame) => void): void {
    this.listeners.push(listener);
  }

  /** Pump frames until the source ends or `signal` aborts. Subscriptions are closed afterwards. */
  async run(signal: AbortSignal): Promise<void> {
    let failure: { error: unknown } | null = null;
    let firstT: number | null = null;
    let wallStart = monotonic();
    try {
      for await (let frame of this.source.frames(this.fps, signal)) {
        if (signal.aborted) break;
        if (this.opts.pace) {
          if (firstT === null) {
            firstT = frame.t;
            wallStart = monotonic();
          }
          const delay = wallStart + (frame.t - firstT) - monotonic();
          if (delay > 0) await sleep(delay, signal);
          frame = { ...frame, capturedAt: now() };
        }
        this.framesIn += 1;
        for (const listener of this.listeners) listener(frame);
        for (const subscription of this.subscriptions) {
          if (!subscription.closed) await subscription.deliver(frame);
        }
        if (signal.aborted) break;
      }
    } catch (e) {
      if (!signal.aborted) {
        failure = { error: e };
        throw e;
      }
    } finally {
      for (const subscription of this.subscriptions) {
        if (!subscription.closed) subscription.finish(failure);
      }
    }
  }
}
