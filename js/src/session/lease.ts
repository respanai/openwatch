/** The stream lease: one server-side stream, its state machine, transport and weight. */

import type { Span03 } from "../client/client.js";
import { BadRequestError, StreamNotFoundError } from "../client/errors.js";
import type { Wait } from "../client/retry.js";
import {
  parseStreamInfo,
  sameWeight,
  weightOf,
  type AskResult,
  type FrameResult,
  type StreamInfo,
} from "../client/types.js";
import { LeaseState } from "../events.js";
import { Mutex } from "../internal/async.js";
import type { Frame } from "../sources/frame.js";
import type { Watch, WatchLike } from "../watches.js";
import {
  HttpTransport,
  WebSocketTransport,
  type AnswerCallback,
  type AnsweredFrame,
  type ErrorCallback,
  type QueuePolicy,
  type StreamTransport,
  type TransportMode,
} from "./transport.js";

export type StateHook = (state: LeaseState, previous: LeaseState, reason: string) => void;

export interface LeaseOptions {
  transport?: TransportMode;
  queuePolicy?: QueuePolicy;
  queueMax?: number;
  onAnswer?: AnswerCallback;
  onError?: ErrorCallback;
  useWsToken?: boolean;
  /** Open the `respan-v1` WebSocket directly without a prior HTTP create call. */
  wsDirect?: boolean;
  /** Client-chosen stream ID (1–64 chars) when using `wsDirect`. */
  streamId?: string;
}

const WAIT_STATES: Partial<Record<Wait["reason"], LeaseState>> = {
  engine_starting: LeaseState.WARMING,
  no_free_slot: LeaseState.WAITING_FOR_SLOT,
  model_busy: LeaseState.WAITING_FOR_SLOT,
};

/**
 * Owns one server stream: opens it, drives its transport, asks, reopens and closes.
 *
 * Supports both {@link WebSocketTransport} (default for `"live"` and
 * `"replay_realtime"` sessions) and {@link HttpTransport} (default for
 * `"exhaustive"` frame-by-frame sessions). If the server drops the stream
 * (idle-close after 120 s, restart), it transparently reopens on the same weight.
 */
export class Lease {
  readonly transportMode: TransportMode;
  wsDirect: boolean;
  private preferredStreamId: string | null;
  info: StreamInfo | null = null;
  state: LeaseState = LeaseState.IDLE;
  reopens = 0;
  private size: [number, number] | null = null;
  private readonly lock = new Mutex();
  private readonly reopenLock = new Mutex();
  private closing = false;
  private lastResult: FrameResult | null = null;
  private readonly transport: StreamTransport;
  private readonly onWait = (wait: Wait): void => {
    const state = WAIT_STATES[wait.reason];
    if (state) this.set(state, wait.reason);
  };

  constructor(
    readonly client: Span03,
    readonly watches: readonly Watch[],
    readonly requestedModel: string,
    readonly fps: number,
    private readonly onState: StateHook,
    opts: LeaseOptions = {},
  ) {
    this.transportMode = opts.transport ?? "http";
    this.wsDirect = opts.wsDirect ?? false;
    this.preferredStreamId = opts.streamId ?? null;
    const dispatchAnswer: AnswerCallback = (answered: AnsweredFrame) => {
      this.lastResult = answered.result;
      this.set(LeaseState.LIVE, "frame");
      opts.onAnswer?.(answered);
    };
    this.transport =
      this.transportMode === "ws"
        ? new WebSocketTransport(client, {
            queuePolicy: opts.queuePolicy ?? "block",
            queueMax: opts.queueMax ?? 4,
            onAnswer: dispatchAnswer,
            onStateHint: (state, reason) => this.set(state, reason),
            onReopenNeeded: (reason) => this.reopenStreamForTransport(reason),
            ...(opts.onError ? { onError: opts.onError } : {}),
            ...(opts.useWsToken !== undefined ? { useToken: opts.useWsToken } : {}),
          })
        : new HttpTransport(client, {
            onAnswer: dispatchAnswer,
            onWait: this.onWait,
            onReopenNeeded: (reason) => this.reopenStreamForTransport(reason),
          });
  }

  get streamId(): string | null {
    return this.info?.stream_id ?? null;
  }

  /** Weight the stream runs on, as the server names it (e.g. `span-03-v14`). */
  get model(): string {
    return this.info?.model || this.requestedModel;
  }

  private set(state: LeaseState, reason: string): void {
    const previous = this.state;
    if (state !== previous) {
      this.state = state;
      this.onState(state, previous, reason);
    }
  }

  // Stream lifecycle -----------------------------------------------------------

  private async releaseInfo(info: StreamInfo, suppressAll = false): Promise<void> {
    const closer =
      this.wsDirect && this.transportMode === "ws"
        ? this.client.releaseStream(info.stream_id)
        : this.client.closeStream(info.stream_id);
    await closer.catch((error: unknown) => {
      if (suppressAll || error instanceof StreamNotFoundError) return;
      throw error;
    });
  }

  /** Open the stream. `waitSignal` cancels cold-start and busy waits, never a request in flight. */
  open(width: number, height: number, waitSignal?: AbortSignal): Promise<StreamInfo> {
    return this.lock.run(async () => {
      if (this.closing) throw new Error("lease is closed");
      this.size = [width, height];
      const info = await this.create(this.requestedModel, waitSignal);
      if (this.closing) {
        await this.releaseInfo(info, true);
        this.set(LeaseState.CLOSED, "closed");
        throw new Error("lease is closed");
      }
      this.info = info;
      try {
        await this.transport.attach(info);
        if (this.closing) {
          await this.transport.detach();
          throw new Error("lease is closed");
        }
      } catch (error) {
        this.info = null;
        await this.releaseInfo(info, true);
        this.set(LeaseState.CLOSED, "open_failed");
        throw error;
      }
      this.set(LeaseState.LIVE, "opened");
      return info;
    });
  }

  private async create(model: string, waitSignal?: AbortSignal): Promise<StreamInfo> {
    const [width, height] = this.size!;
    if (this.wsDirect && this.transportMode === "ws") {
      return this.openDirectInfo(model, width, height);
    }
    try {
      return await this.client.createStream(this.watches, {
        width,
        height,
        model,
        fps: this.fps,
        onWait: this.onWait,
        ...(waitSignal ? { waitSignal } : {}),
      });
    } catch (error) {
      if (
        this.transportMode === "ws" &&
        this.watches.length === 0 &&
        error instanceof StreamNotFoundError &&
        (error.code === "not_found" || error.code === "model_not_found" || !error.code)
      ) {
        this.wsDirect = true;
        return this.openDirectInfo(model, width, height);
      }
      if (
        this.transportMode === "ws" &&
        this.watches.length > 0 &&
        error instanceof StreamNotFoundError
      ) {
        throw new StreamNotFoundError(
          `gateway does not support creating streams with dynamic watches (HTTP 404 ${error.code ?? "not_found"}); pass wsDirect: true only for preconfigured server models without dynamic watches`,
          {
            ...(error.status !== undefined ? { status: error.status } : {}),
            ...(error.code !== undefined ? { code: error.code } : {}),
            body: error.body,
          },
        );
      }
      throw error;
    }
  }

  private openDirectInfo(model: string, width: number, height: number): StreamInfo {
    const id =
      this.preferredStreamId ??
      `ap_${(typeof crypto !== "undefined" && "randomUUID" in crypto ? crypto.randomUUID() : Math.random().toString(36).slice(2)).replaceAll("-", "").slice(0, 24)}`;
    this.preferredStreamId = null;
    return parseStreamInfo({
      stream_id: id,
      model,
      width,
      height,
      fps: this.fps,
    });
  }

  private async reopenStreamForTransport(reason: string): Promise<StreamInfo> {
    if (this.closing) throw new Error("lease is closing");
    return this.lock.run(async () => {
      if (this.closing) throw new Error("lease is closing");
      return this.replaceRestStream(reason);
    });
  }

  /** Replace the stream and reattach its transport. Keeps the current weight unless `model` is given. */
  reopen(reason: string, model?: string): Promise<StreamInfo> {
    return this.reopenLock.run(async () => {
      if (this.closing) throw new Error("lease is closed");
      // Drain and detach OUTSIDE this.lock so an in-progress WS 4004 reopen cannot deadlock.
      await this.transport.drain();
      await this.transport.detach();
      return this.lock.run(async () => {
        if (this.closing) throw new Error("lease is closed");
        const info = await this.replaceRestStream(reason, model);
        try {
          await this.transport.attach(info);
        } catch (error) {
          this.info = null;
          await this.releaseInfo(info, true);
          this.set(LeaseState.CLOSED, "reopen_failed");
          throw error;
        }
        this.set(LeaseState.LIVE, reason);
        return info;
      });
    });
  }

  private async replaceRestStream(reason: string, model?: string): Promise<StreamInfo> {
    const old = this.info;
    this.set(LeaseState.REOPENING, reason);
    if (
      old !== null &&
      reason !== "stream_lost" &&
      reason !== "idle_timeout" &&
      reason !== "max_duration"
    ) {
      await this.releaseInfo(old);
    }
    const target = model ?? this.model;
    let info: StreamInfo;
    try {
      info = await this.create(target);
    } catch (error) {
      const unserved =
        error instanceof BadRequestError &&
        model === undefined &&
        target !== this.requestedModel &&
        error.message.includes("model");
      if (!unserved) throw error;
      console.warn(
        `openwatch: weight ${target} is no longer served; reopening on ${this.requestedModel}`,
      );
      info = await this.create(this.requestedModel);
    }
    this.info = info;
    this.reopens += 1;
    return info;
  }

  /** Wait for all in-flight frames on the transport to be answered or dropped. */
  drain(): Promise<void> {
    return this.transport.drain();
  }

  /** Return and clear any trailing server/transport drops not yet attached to a frame. */
  takePendingDrops(): number {
    return this.transport.takePendingDrops();
  }

  async close(): Promise<void> {
    this.closing = true;
    // Detach OUTSIDE this.lock so a reader blocked on reopen unblocks immediately.
    await this.transport.detach();
    await this.lock.run(async () => {
      const info = this.info;
      this.info = null;
      if (info !== null && this.state !== LeaseState.CLOSED) {
        await this.releaseInfo(info);
      }
      this.set(LeaseState.CLOSED, "closed");
    });
  }

  // Requests ---------------------------------------------------------------------

  /** Submit a frame to the active transport (answers arrive via `onAnswer`). */
  async submit(frame: Frame, clientDropped = 0): Promise<void> {
    if (this.info === null) throw new Error("lease is not open");
    await this.transport.submit(frame, clientDropped);
  }

  /** Send one frame and wait for its result (convenience for direct Lease callers). */
  async send(frame: Frame): Promise<FrameResult> {
    await this.submit(frame);
    await this.drain();
    return this.lastResult!;
  }

  async ask(question: WatchLike): Promise<AskResult> {
    if (this.info === null) throw new Error("the session has no open stream yet");
    return this.transport.ask(question);
  }

  /** The weight `span-03` now points at, if it differs from this stream's. */
  async newerWeight(): Promise<string | null> {
    const health = await this.client.health();
    const models = await this.client.models();
    const latest = health.model;
    if (latest && !sameWeight(latest, weightOf(models, this.model))) return latest;
    return null;
  }
}
