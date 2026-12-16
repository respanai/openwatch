/**
 * Push-based live streaming connection (`client.live.connect(...)`).
 *
 * Provides a non-invasive streaming interface (`1. POST -> 2. WSS -> 3. Close`)
 * for callers that push frames from their own pipeline (WebRTC, LiveKit, custom loops),
 * with built-in {@link SignalSet}, client-side `filters`, and {@link Timeline}.
 * Reuses {@link Lease} and {@link WebSocketTransport} underneath.
 */

import { EventFired, FrameAnswered, LeaseState, type SignalEvent } from "../events.js";
import { AsyncQueue, Mutex, monotonic } from "../internal/async.js";
import { Lease } from "../session/lease.js";
import type { AnsweredFrame, QueuePolicy } from "../session/transport.js";
import {
  CountSignal,
  EventSignal,
  LocationSignal,
  SignalSet,
  StateSignal,
  signalFor,
  type SignalOptions,
} from "../signals/index.js";
import { frameSize, imageSize, isFrame, makeFrame, type Frame } from "../sources/frame.js";
import { RingBuffer } from "../sources/ring.js";
import { Timeline } from "../timeline.js";
import { coerceWatches, type Watch, type WatchLike, type WatchesInput } from "../watches.js";
import type { Span03 } from "./client.js";
import { imageBytes, sniffImageType, type FrameData } from "./image.js";
import type { AskResult, FrameResult } from "./types.js";

/** Optional sync or async transform run inside `conn.send()` after pacing and before encoding. Returning `null` or `undefined` skips the frame. */
export type FrameTransform<T = unknown> = (frame: T) => unknown;

const PACING_EPS = 1e-6;

export interface LiveConnectOptions {
  /** Watches as an array or name-keyed JSON object. Optional only when `wsDirect` is true. */
  watches?: WatchesInput;
  /** Optional client-side signal filters keyed by watch name (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`, `minConf`). */
  filters?: Record<string, SignalOptions>;
  /** Rolling timeline retention in seconds (default 3600; pass `null` for unbounded). */
  timelineSeconds?: number | null;
  /** Model or alias. Defaults to `span-03`. */
  model?: string;
  /** Target frames per second sent to `POST /v1/streams`. Default 5. */
  fps?: number;
  /** Optional client-side pacing cap (frames/sec, `null` = unlimited). Skips excess frames before `transform` and encoding; adjustable at runtime via `conn.maxFps`. */
  maxFps?: number | null;
  /** Optional transform hook(s) run after `maxFps` pacing and before JPEG encoding (e.g. `<canvas>`, `OffscreenCanvas`, `sharp`). Returning `null`/`undefined` skips the frame. */
  transform?: FrameTransform | readonly FrameTransform[] | null;
  /** Optional built-in FrameSync {@link RingBuffer} retention window in seconds (exposed as `conn.ring`). */
  ringSeconds?: number | null;
  /** Maximum bytes retained by `conn.ring` when `ringSeconds` is set. Default 64 MiB. */
  ringMaxBytes?: number;
  /** Frame width. Omit together with `height` to infer from the first frame sent. */
  width?: number;
  /** Frame height. Omit together with `width` to infer from the first frame sent. */
  height?: number;
  /** Open `respan-v1` WebSocket directly without a prior HTTP create call. */
  wsDirect?: boolean;
  /** Optional client-chosen stream ID when using `wsDirect`. */
  streamId?: string;
  /** Authenticate the WebSocket via a single-use `ws_token` subprotocol. */
  useWsToken?: boolean;
  /** In-flight backpressure policy (`"drop_oldest"` or `"block"`). Default `"drop_oldest"`. */
  queuePolicy?: QueuePolicy;
  /** Maximum in-flight frames allowed on the WebSocket. Defaults to 1 for `"block"`, 2 for `"drop_oldest"`. */
  queueMax?: number;
}

export interface LiveSendOptions {
  /** Frame timestamp in seconds (strictly increasing). Assigned automatically if omitted. */
  t?: number;
  /** JPEG encoding quality (`0..1`) when encoding canvas/video/ImageBitmap frames. Default 0.85. */
  jpegQuality?: number;
}

export interface LiveStateChange {
  state: LeaseState;
  previous: LeaseState;
  reason: string;
}

export interface LiveEventMap {
  result: FrameResult;
  event: SignalEvent;
  state: LiveStateChange;
  error: Error;
  close: void;
}

export type LiveListener<K extends keyof LiveEventMap> = (payload: LiveEventMap[K]) => void;

/**
 * An open `respan-v1` push connection returned by `client.live.connect(...)`.
 *
 * Push frames with {@link send} from your own loop, and consume either raw
 * per-frame results (`conn.on("result", ...)` / `for await (const r of conn)`)
 * or filtered stateful events (`conn.on("event", ...)` / `for await (const e of conn.events())`),
 * while inspecting {@link signals} and {@link timeline}.
 */
export class LiveConnection {
  readonly signals: SignalSet;
  readonly timeline: Timeline;
  readonly ring: RingBuffer | null;
  private readonly lease: Lease;
  private readonly transforms: readonly FrameTransform[];
  private readonly initialSize: [number, number] | null;
  private readonly openLock = new Mutex();
  private readonly queue = new AsyncQueue<FrameResult>(1024);
  private readonly eventQueue = new AsyncQueue<SignalEvent>(1024);
  private readonly resultListeners = new Set<(result: FrameResult) => void>();
  private readonly eventListeners = new Set<(event: SignalEvent) => void>();
  private readonly stateListeners = new Set<(change: LiveStateChange) => void>();
  private readonly errorListeners = new Set<(error: Error) => void>();
  private readonly closeListeners = new Set<() => void>();
  private _maxFps: number | null = null;
  private opened = false;
  private isClosed = false;
  private acceptingAnswers = true;
  private fatalError: Error | null = null;
  private fatalEventError: Error | null = null;
  private failed = false;
  private t0: number | null = null;
  private lastT: number | null = null;
  private lastPacedT: number | null = null;
  private lastPacedWall: number | null = null;
  private frameIndex = 0;

  /** @internal */
  constructor(
    client: Span03,
    watches: Watch[],
    opts: {
      filters?: Record<string, SignalOptions>;
      timelineSeconds?: number | null;
      model: string;
      fps: number;
      maxFps?: number | null;
      transform?: FrameTransform | readonly FrameTransform[] | null;
      ringSeconds?: number | null;
      ringMaxBytes?: number;
      width?: number;
      height?: number;
      wsDirect: boolean;
      streamId?: string;
      useWsToken?: boolean;
      queuePolicy: QueuePolicy;
      queueMax: number;
    },
  ) {
    const filterMap: Record<string, SignalOptions> = opts.filters ? { ...opts.filters } : {};
    const watchNames = new Set(watches.map((w) => w.name));
    const unknown = Object.keys(filterMap)
      .filter((k) => !watchNames.has(k))
      .sort();
    if (unknown.length) {
      throw new Error(`filters reference unknown watch names: ${unknown.join(", ")}`);
    }
    this.maxFps = opts.maxFps ?? null;
    if (opts.transform == null) {
      this.transforms = [];
    } else if (typeof opts.transform === "function") {
      this.transforms = [opts.transform];
    } else {
      if (!opts.transform.every((fn) => typeof fn === "function")) {
        throw new TypeError("transform must be a function or array of functions");
      }
      this.transforms = [...opts.transform];
    }
    this.ring =
      opts.ringSeconds != null ? new RingBuffer(opts.ringSeconds, opts.ringMaxBytes) : null;
    this.signals = new SignalSet(watches.map((w) => signalFor(w, filterMap[w.name] ?? {})));
    this.timeline = new Timeline(opts.timelineSeconds === undefined ? 3600 : opts.timelineSeconds);

    this.initialSize =
      opts.width !== undefined && opts.height !== undefined
        ? [Math.trunc(opts.width), Math.trunc(opts.height)]
        : null;
    this.lease = new Lease(
      client,
      watches,
      opts.model,
      opts.fps,
      (state, previous, reason) => this.handleState(state, previous, reason),
      {
        transport: "ws",
        queuePolicy: opts.queuePolicy,
        queueMax: opts.queueMax,
        onAnswer: (answered: AnsweredFrame) => this.handleAnswer(answered),
        onError: (error: unknown) => this.handleError(error),
        ...(opts.useWsToken !== undefined ? { useWsToken: opts.useWsToken } : {}),
        wsDirect: opts.wsDirect,
        ...(opts.streamId !== undefined ? { streamId: opts.streamId } : {}),
      },
    );
  }

  private handleState(state: LeaseState, previous: LeaseState, reason: string): void {
    if (state === LeaseState.CLOSED && reason === "server_closed" && !this.isClosed) {
      this.isClosed = true;
      this.acceptingAnswers = false;
      this.ring?.close();
      for (const event of this.signals.finish("server_closed")) {
        this.emitSignalEvent(event);
      }
      this.queue.close();
      this.eventQueue.close();
      for (const listener of [...this.closeListeners]) {
        try {
          listener();
        } catch (err) {
          console.error("openwatch: live 'close' listener threw", err);
        }
      }
    }
    const payload: LiveStateChange = { state, previous, reason };
    for (const listener of [...this.stateListeners]) {
      try {
        void Promise.resolve(listener(payload)).catch((err) => {
          console.error("openwatch: live 'state' listener threw", err);
        });
      } catch (err) {
        console.error("openwatch: live 'state' listener threw", err);
      }
    }
  }

  private emitSignalEvent(event: SignalEvent): void {
    if (event instanceof EventFired) {
      const sig = this.signals.get(event.name);
      if (sig instanceof EventSignal && !sig.admit(event.t)) return;
    }
    this.timeline.addEvent(event);
    this.eventQueue.push(event);
    for (const listener of [...this.eventListeners]) {
      try {
        void Promise.resolve(listener(event)).catch((err) => {
          console.error("openwatch: live 'event' listener threw", err);
        });
      } catch (err) {
        console.error("openwatch: live 'event' listener threw", err);
      }
    }
  }

  private handleAnswer(answered: AnsweredFrame): void {
    if (!this.acceptingAnswers) return;
    this.queue.push(answered.result);
    for (const listener of [...this.resultListeners]) {
      try {
        void Promise.resolve(listener(answered.result)).catch((err) => {
          console.error("openwatch: live 'result' listener threw", err);
        });
      } catch (err) {
        console.error("openwatch: live 'result' listener threw", err);
      }
    }
    if (!this.signals.size) return;
    const frameEvent = new FrameAnswered({
      t: answered.frame.t,
      result: answered.result,
      frameIndex: answered.frame.index,
      streamId: answered.streamId,
      model: answered.model,
      capturedAt: answered.frame.capturedAt,
      sentAt: answered.sentAt,
      answeredAt: answered.answeredAt,
      dropped: answered.dropped,
      frame: answered.frame,
    });
    const { observations, events } = this.signals.process(frameEvent);
    for (const obs of observations) this.timeline.addObservation(obs);
    for (const event of events) this.emitSignalEvent(event);
  }

  private handleError(error: unknown): void {
    const err = error instanceof Error ? error : new Error(String(error));
    this.failed = true;
    this.fatalError ??= err;
    this.fatalEventError ??= err;
    this.queue.close();
    this.eventQueue.close();
    for (const listener of [...this.errorListeners]) {
      try {
        listener(err);
      } catch (callbackErr) {
        console.error("openwatch: live 'error' listener threw", callbackErr);
      }
    }
  }

  /** @internal */
  async start(): Promise<this> {
    if (this.initialSize !== null) {
      await this.ensureOpen(this.initialSize[0], this.initialSize[1]);
    }
    return this;
  }

  private async ensureOpen(width: number, height: number): Promise<void> {
    if (this.opened) return;
    await this.openLock.run(async () => {
      if (this.opened) return;
      if (this.isClosed) throw new Error("live connection is closed");
      await this.lease.open(width, height);
      this.opened = true;
    });
  }

  get streamId(): string | null {
    return this.lease.streamId;
  }

  get model(): string {
    return this.lease.model;
  }

  get state(): LeaseState {
    return this.lease.state;
  }

  get closed(): boolean {
    return this.isClosed;
  }

  /**
   * Current filtered value for each watch, keyed by watch name:
   * - `yes_no` / `choice`: debounced current value (`boolean` / `string` / `null`)
   * - `number`: smoothed count level (`number` / `null`)
   * - `box` / `point`: latest confident bounding box or point (or `null`)
   * - `moment`: onset timestamp `t` of the latest fire (or `null`)
   */
  get values(): Record<string, unknown> {
    const out: Record<string, unknown> = {};
    for (const sig of this.signals) {
      if (sig instanceof StateSignal) {
        out[sig.name] = sig.value;
      } else if (sig instanceof CountSignal) {
        out[sig.name] = sig.value;
      } else if (sig instanceof LocationSignal) {
        out[sig.name] = sig.watch.type === "point" ? sig.point : sig.box;
      } else if (sig instanceof EventSignal) {
        out[sig.name] = sig.lastFired;
      } else {
        out[sig.name] = null;
      }
    }
    return out;
  }

  /** Optional client-side send rate cap in frames/sec (`null` = unlimited). Adjustable at runtime. */
  get maxFps(): number | null {
    return this._maxFps;
  }

  set maxFps(value: number | null) {
    if (value === null) {
      this._maxFps = null;
      return;
    }
    if (!Number.isFinite(value) || value <= 0) {
      throw new RangeError(`maxFps must be finite and > 0, got ${value}`);
    }
    this._maxFps = value;
  }

  /**
   * Return `true` if a frame at timestamp `t` (or now) passes the `maxFps` gate.
   * Call before expensive preprocessing to skip excess frames at zero cost.
   */
  shouldSend(t?: number): boolean {
    if (this._maxFps === null) return true;
    const minInterval = 1 / this._maxFps - PACING_EPS;
    if (t !== undefined) {
      if (this.lastPacedT === null) return true;
      return t - this.lastPacedT >= minInterval;
    }
    if (this.lastPacedWall === null) return true;
    return monotonic() - this.lastPacedWall >= minInterval;
  }

  /** Subscribe to `"result"`, `"event"`, `"state"`, `"error"` or `"close"`. Returns an unsubscribe function. */
  on<K extends keyof LiveEventMap>(event: K, listener: LiveListener<K>): () => void {
    if (event === "result") {
      const fn = listener as (result: FrameResult) => void;
      this.resultListeners.add(fn);
      return () => {
        this.resultListeners.delete(fn);
      };
    }
    if (event === "event") {
      const fn = listener as (signalEvent: SignalEvent) => void;
      this.eventListeners.add(fn);
      return () => {
        this.eventListeners.delete(fn);
      };
    }
    if (event === "state") {
      const fn = listener as (change: LiveStateChange) => void;
      this.stateListeners.add(fn);
      return () => {
        this.stateListeners.delete(fn);
      };
    }
    if (event === "error") {
      const fn = listener as (error: Error) => void;
      this.errorListeners.add(fn);
      return () => {
        this.errorListeners.delete(fn);
      };
    }
    const fn = listener as () => void;
    this.closeListeners.add(fn);
    return () => {
      this.closeListeners.delete(fn);
    };
  }

  private recordExplicitTimestamp(timestamp: number): number {
    if (!Number.isFinite(timestamp) || timestamp < 0) {
      throw new RangeError(`frame timestamp t must be finite and >= 0, got ${timestamp}`);
    }
    if (this.lastT !== null && timestamp <= this.lastT) {
      throw new RangeError(
        `frame timestamp t=${timestamp} must strictly increase after ${this.lastT}`,
      );
    }
    if (this.t0 === null) {
      this.t0 = monotonic() - timestamp;
    }
    this.lastT = timestamp;
    return timestamp;
  }

  private nextTimestamp(): number {
    const now = monotonic();
    if (this.t0 === null) {
      this.t0 = now;
      this.lastT = 0;
      return 0;
    }
    const elapsed = Math.max(0, now - this.t0);
    const prev = this.lastT ?? -1e-3;
    const t = elapsed > prev ? elapsed : prev + 1e-3;
    this.lastT = t;
    return t;
  }

  /**
   * Push one frame over WebSocket.
   *
   * Execution order:
   * 1. `maxFps` pacing gate (returns `false` before `transform` or encoding).
   * 2. Optional `transform` hook(s) (returning `null`/`undefined` skips -> `false`).
   * 3. Automatic JPEG/PNG/WebP encoding for bytes, `Blob`, `<canvas>`, `<video>`, `ImageBitmap`, `VideoFrame`, or {@link Frame}.
   * 4. Optional built-in FrameSync `conn.ring.add(frame)` when `ringSeconds` is set.
   * 5. Binary WebSocket delivery (returns `true`).
   */
  async send(frame: unknown, opts: LiveSendOptions = {}): Promise<boolean> {
    if (this.isClosed) throw new Error("live connection is closed");
    const explicitT = opts.t !== undefined ? opts.t : isFrame(frame) ? frame.t : undefined;
    if (explicitT !== undefined && this.lastT !== null && explicitT <= this.lastT) {
      throw new RangeError(
        `frame timestamp t=${explicitT} must strictly increase after ${this.lastT}`,
      );
    }
    if (!this.shouldSend(explicitT)) return false;

    let current: unknown = frame;
    for (const fn of this.transforms) {
      current = await fn(current);
      if (current === null || current === undefined) return false;
    }

    let normalized: Frame;
    if (isFrame(current)) {
      const [width, height] = await frameSize(current);
      const t = this.recordExplicitTimestamp(explicitT !== undefined ? explicitT : current.t);
      normalized = { ...current, t, width, height };
    } else {
      const bytes = await imageBytes(
        current as FrameData,
        opts.jpegQuality !== undefined ? { quality: opts.jpegQuality } : {},
      );
      const contentType = sniffImageType(bytes);
      const [width, height] = imageSize(bytes);
      const t =
        explicitT !== undefined ? this.recordExplicitTimestamp(explicitT) : this.nextTimestamp();
      normalized = makeFrame({
        data: bytes,
        t,
        index: this.frameIndex++,
        contentType,
        width,
        height,
      });
    }

    this.lastPacedT = normalized.t;
    this.lastPacedWall = monotonic();
    this.ring?.add(normalized);

    try {
      await this.ensureOpen(normalized.width!, normalized.height!);
      await this.lease.submit(normalized);
    } catch (error) {
      if (error instanceof RangeError || error instanceof TypeError) {
        throw error;
      }
      const err = error instanceof Error ? error : new Error(String(error));
      this.failed = true;
      this.fatalError ??= err;
      this.fatalEventError ??= err;
      this.queue.close();
      this.eventQueue.close();
      throw error;
    }
    return true;
  }

  /** Ask a one-off question against the open stream's running memory. */
  async ask(question: WatchLike): Promise<AskResult> {
    if (this.isClosed) throw new Error("live connection is closed");
    if (!this.opened) {
      throw new Error("send at least one frame (or pass width/height) before ask()");
    }
    return this.lease.ask(question);
  }

  /** Wait for the next raw {@link FrameResult}, or `null` once closed. */
  async receive(): Promise<FrameResult | null> {
    const next = await this.queue.next();
    if (next.done) {
      if (this.fatalError !== null) {
        const err = this.fatalError;
        this.fatalError = null;
        throw err;
      }
      return null;
    }
    return next.value;
  }

  /** Wait for the next filtered {@link SignalEvent}, or `null` once closed. */
  async receiveEvent(): Promise<SignalEvent | null> {
    const next = await this.eventQueue.next();
    if (next.done) {
      if (this.fatalEventError !== null) {
        const err = this.fatalEventError;
        this.fatalEventError = null;
        throw err;
      }
      return null;
    }
    return next.value;
  }

  /** Async iterator of filtered signal events (`StateStarted`, `EventFired`, `CountChanged`, ...). */
  async *events(): AsyncGenerator<SignalEvent> {
    for (;;) {
      const event = await this.receiveEvent();
      if (event === null) return;
      yield event;
    }
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<FrameResult> {
    for (;;) {
      const item = await this.receive();
      if (item === null) return;
      yield item;
    }
  }

  /** Drain in-flight frames, finalize signals, close the WebSocket and release the stream. */
  async close(): Promise<void> {
    if (this.isClosed) return;
    this.isClosed = true;
    try {
      if (this.opened && !this.failed) {
        try {
          await this.lease.drain();
        } finally {
          await this.lease.close();
        }
      } else {
        // Always close the lease so an in-flight lazy open cannot leak a stream.
        await this.lease.close();
      }
      await this.openLock.run(async () => {
        if (this.lease.streamId !== null) {
          await this.lease.close();
        }
      });
    } finally {
      this.acceptingAnswers = false;
      this.ring?.close();
      for (const event of this.signals.finish("session_ended")) {
        this.emitSignalEvent(event);
      }
      this.queue.close();
      this.eventQueue.close();
      for (const listener of [...this.closeListeners]) {
        try {
          listener();
        } catch (err) {
          console.error("openwatch: live 'close' listener threw", err);
        }
      }
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }
}

/** Namespace exposed as `client.live` (non-invasive push streaming). */
export class LiveNamespace {
  constructor(
    private readonly client: Span03,
    private readonly defaultModel: string,
  ) {}

  /**
   * Open a live `respan-v1` push connection (`1. POST -> 2. WSS -> 3. Close`)
   * with optional client-side `filters`.
   *
   * When `width` and `height` are omitted, the stream opens lazily on the first
   * {@link LiveConnection.send} call using that frame's dimensions.
   */
  async connect(opts: LiveConnectOptions = {}): Promise<LiveConnection> {
    if ((opts.width === undefined) !== (opts.height === undefined)) {
      throw new Error("pass both width and height, or omit both to infer from first frame");
    }
    const wsDirect = opts.wsDirect ?? false;
    const queuePolicy = opts.queuePolicy ?? "drop_oldest";
    const queueMax = opts.queueMax ?? (queuePolicy === "block" ? 1 : 2);
    const watches = coerceWatches(opts.watches ?? [], { allowEmpty: true });
    const conn = new LiveConnection(this.client, watches, {
      ...(opts.filters !== undefined ? { filters: opts.filters } : {}),
      ...(opts.timelineSeconds !== undefined ? { timelineSeconds: opts.timelineSeconds } : {}),
      model: opts.model ?? this.defaultModel,
      fps: opts.fps ?? 5,
      ...(opts.maxFps !== undefined ? { maxFps: opts.maxFps } : {}),
      ...(opts.transform !== undefined ? { transform: opts.transform } : {}),
      ...(opts.ringSeconds !== undefined ? { ringSeconds: opts.ringSeconds } : {}),
      ...(opts.ringMaxBytes !== undefined ? { ringMaxBytes: opts.ringMaxBytes } : {}),
      ...(opts.width !== undefined ? { width: opts.width } : {}),
      ...(opts.height !== undefined ? { height: opts.height } : {}),
      wsDirect,
      ...(opts.streamId !== undefined ? { streamId: opts.streamId } : {}),
      ...(opts.useWsToken !== undefined ? { useWsToken: opts.useWsToken } : {}),
      queuePolicy,
      queueMax,
    });
    return conn.start();
  }
}
