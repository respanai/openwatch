/**
 * Stream transports behind {@link Lease}.
 *
 * - {@link WebSocketTransport}: full-duplex `respan-v1` WebSocket streaming
 *   (default for `"live"` and `"replay_realtime"` sessions). Packs 20-byte
 *   big-endian frame headers (JPEG, PNG, WebP), bounds in-flight frames to
 *   avoid slow-consumer closes while overlapping upload and compute, retries
 *   `unavailable` frames with identical `client_seq`/`t`/bytes, and recovers
 *   disconnects via `ping` + `resumed`.
 * - {@link HttpTransport}: one HTTP POST per frame (default for `"exhaustive"`
 *   frame-by-frame sessions and compatibility fallback).
 */

import type { Span03 } from "../client/client.js";
import { imageBytes } from "../client/image.js";
import {
  StreamNotFoundError,
  TransportError,
  errorFromResponse,
  errorFromWsClose,
} from "../client/errors.js";
import { RetryState, backoff, type WaitHook } from "../client/retry.js";
import {
  parseAskResult,
  parseFrameResult,
  type AskResult,
  type FrameResult,
  type StreamInfo,
} from "../client/types.js";
import {
  MAX_FRAME_BYTES,
  WebSocketClosed,
  codecForContentType,
  encodeFrameMessage,
  type WebSocketConnection,
} from "../client/ws.js";
import { LeaseState } from "../events.js";
import { Deferred, Mutex, now } from "../internal/async.js";
import type { Frame } from "../sources/frame.js";
import { coerceWatch, type WatchLike } from "../watches.js";

export type TransportMode = "ws" | "http";
export type QueuePolicy = "drop_oldest" | "block";

/** One answered frame emitted by a transport. */
export interface AnsweredFrame {
  frame: Frame;
  result: FrameResult;
  sentAt: number;
  answeredAt: number;
  dropped: number;
  streamId: string;
  model: string;
}

export type AnswerCallback = (answered: AnsweredFrame) => void;
export type StateHintCallback = (state: LeaseState, reason: string) => void;
export type ReopenCallback = (reason: string) => Promise<StreamInfo>;
export type ErrorCallback = (error: unknown) => void;

/** Data-plane transport for an open Span-03 stream. */
export interface StreamTransport {
  attach(info: StreamInfo): Promise<void>;
  submit(frame: Frame, clientDropped?: number): Promise<void>;
  ask(question: WatchLike): Promise<AskResult>;
  drain(): Promise<void>;
  detach(): Promise<void>;
  takePendingDrops(): number;
}

/** Sequential HTTP transport (`POST .../frames` and `POST .../ask`). */
export class HttpTransport implements StreamTransport {
  private info: StreamInfo | null = null;
  private readonly lock = new Mutex();

  constructor(
    private readonly client: Span03,
    private readonly hooks: {
      onAnswer: AnswerCallback;
      onWait: WaitHook;
      onReopenNeeded: ReopenCallback;
    },
  ) {}

  async attach(info: StreamInfo): Promise<void> {
    this.info = info;
  }

  submit(frame: Frame, clientDropped = 0): Promise<void> {
    return this.lock.run(async () => {
      if (this.info === null) throw new Error("transport is not attached to a stream");
      let sentAt = now();
      let result: FrameResult;
      try {
        result = await this.sendOne(frame);
      } catch (error) {
        if (!(error instanceof StreamNotFoundError)) throw error;
        this.info = await this.hooks.onReopenNeeded("stream_lost");
        sentAt = now();
        result = await this.sendOne(frame);
      }
      const answeredAt = now();
      this.hooks.onAnswer({
        frame,
        result,
        sentAt,
        answeredAt,
        dropped: clientDropped,
        streamId: this.info.stream_id,
        model: this.info.model ?? "",
      });
    });
  }

  private sendOne(frame: Frame): Promise<FrameResult> {
    return this.client.sendFrame(this.info!.stream_id, frame.t, frame.data, {
      contentType: frame.contentType,
      onWait: this.hooks.onWait,
    });
  }

  ask(question: WatchLike): Promise<AskResult> {
    return this.lock.run(async () => {
      if (this.info === null) throw new Error("the session has no open stream yet");
      return this.client.ask(this.info.stream_id, question, { onWait: this.hooks.onWait });
    });
  }

  async drain(): Promise<void> {
    return;
  }

  async detach(): Promise<void> {
    this.info = null;
  }

  takePendingDrops(): number {
    return 0;
  }
}

interface InFlight {
  clientSeq: number;
  frame: Frame;
  bytes: Uint8Array;
  sentAt: number;
  clientDropped: number;
  retries: number;
  contextOnly?: boolean;
}

const textDecoder = new TextDecoder();

type CloseAction = "normal" | "idle" | "reopen" | "wait" | "reconnect" | "fatal";

const CLOSE_POLICY = new Map<number, CloseAction>([
  [1000, "normal"],
  [1001, "reconnect"],
  [1006, "reconnect"],
  [1008, "fatal"],
  [1009, "fatal"],
  [1011, "reconnect"],
  [4001, "fatal"],
  [4004, "reopen"],
  [4008, "idle"],
  [4009, "reconnect"],
  [4010, "reconnect"],
  [4011, "reopen"],
  [4012, "reconnect"],
  [4029, "wait"],
  [4503, "wait"],
]);

function closeAction(code: number): CloseAction {
  return CLOSE_POLICY.get(code) ?? "fatal";
}

function validateFrame(t: number, bytes: Uint8Array, contentType: string): void {
  if (!Number.isFinite(t) || t < 0) {
    throw new RangeError(`frame timestamp t=${t} must be finite and >= 0`);
  }
  if (!bytes.byteLength) {
    throw new RangeError("frame image payload must not be empty");
  }
  if (bytes.byteLength > MAX_FRAME_BYTES) {
    throw new RangeError(`frame image payload exceeds ${MAX_FRAME_BYTES} bytes`);
  }
  codecForContentType(contentType);
}

/** Full-duplex `respan-v1` WebSocket transport for an open stream. */
export class WebSocketTransport implements StreamTransport {
  private readonly queuePolicy: QueuePolicy;
  private maxInFlight: number;
  private readonly useToken: boolean;

  private info: StreamInfo | null = null;
  private ws: WebSocketConnection | null = null;
  private readerDone: Promise<void> | null = null;
  private readonly sendLock = new Mutex();
  private connected = new Deferred();
  private stateWaiters: Deferred[] = [];

  private nextSeq = 0; // respan-v1 client_seq is 0-based
  private readonly inflight = new Map<number, InFlight>();
  private reserved = 0;
  private readonly history: InFlight[] = [];
  private lastDeliveredT: number | null = null;
  private pendingDrops = 0;
  private readonly asks = new Map<string, Deferred<AskResult>>();
  private readonly pongs = new Map<number, Deferred<number>>();
  private askId = 0;
  private closing = false;
  private serverClosed = false;
  private idle = false;
  private generation = 0;
  private detachSignal = new Deferred();
  private consecutiveFailures = 0;
  private waitRetry: RetryState;
  private fatal: { error: unknown } | null = null;

  constructor(
    private readonly client: Span03,
    private readonly opts: {
      queuePolicy: QueuePolicy;
      queueMax: number;
      onAnswer: AnswerCallback;
      onStateHint: StateHintCallback;
      onReopenNeeded: ReopenCallback;
      onError?: ErrorCallback;
      useToken?: boolean;
    },
  ) {
    this.queuePolicy = opts.queuePolicy;
    this.maxInFlight = Math.max(1, opts.queueMax);
    this.useToken = opts.useToken ?? !client.hasApiKey;
    this.waitRetry = new RetryState(client.retry, { idempotent: true, retryBusy: true });
  }

  private async sleepInterruptible(seconds: number): Promise<boolean> {
    if (seconds <= 0) return !this.closing;
    await Promise.race([this.client.sleepFor(seconds), this.detachSignal.promise]);
    return !this.closing;
  }

  private wakeWaiters(): void {
    const waiters = this.stateWaiters;
    this.stateWaiters = [];
    for (const w of waiters) w.resolve();
  }

  private waitForChange(): Promise<void> {
    const d = new Deferred();
    this.stateWaiters.push(d);
    return d.promise;
  }

  private checkFatal(): void {
    if (this.fatal) throw this.fatal.error;
  }

  private async connectOrDetach(
    info: StreamInfo,
    gen: number,
    isReconnect = false,
  ): Promise<WebSocketConnection> {
    if (this.closing || this.generation !== gen) {
      throw new Error("transport detached during attach");
    }
    const connectPromise = this.connect(info, isReconnect);
    const outcome = await Promise.race([
      connectPromise.then(
        (ws) => ({ ok: true as const, ws }),
        (error: unknown) => ({ ok: false as const, error }),
      ),
      this.detachSignal.promise.then(() => "detached" as const),
    ]);
    if (outcome === "detached" || this.closing || this.generation !== gen) {
      connectPromise.then((ws) => ws.close(1000, "client_request")).catch(() => undefined);
      throw new Error("transport detached during attach");
    }
    if (!outcome.ok) throw outcome.error;
    return outcome.ws;
  }

  private emitWaitHint(code: number): void {
    if (code === 4503) {
      this.opts.onStateHint(LeaseState.WARMING, "engine_starting");
    } else {
      this.opts.onStateHint(LeaseState.WAITING_FOR_SLOT, "stream_limit");
    }
  }

  async attach(info: StreamInfo): Promise<void> {
    const gen = this.generation;
    this.info = info;
    this.closing = false;
    this.serverClosed = false;
    this.idle = false;
    this.detachSignal = new Deferred();
    this.fatal = null;
    this.nextSeq = 0;
    this.inflight.clear();
    this.reserved = 0;
    this.history.length = 0;
    this.lastDeliveredT = null;
    this.pendingDrops = 0;
    this.consecutiveFailures = 0;
    this.waitRetry = new RetryState(this.client.retry, { idempotent: true, retryBusy: true });
    this.connected = new Deferred();

    const connectRetry = new RetryState(this.client.retry, { idempotent: true, retryBusy: true });
    let ws: WebSocketConnection;
    for (;;) {
      try {
        ws = await this.connectOrDetach(info, gen);
      } catch (error) {
        if (error instanceof WebSocketClosed) {
          const err = errorFromWsClose(error.code, error.reason);
          if (closeAction(error.code) === "wait" && !this.closing && this.generation === gen) {
            const wait = connectRetry.onError(err);
            this.emitWaitHint(error.code);
            const ok = await this.sleepInterruptible(wait.seconds);
            if (!ok || this.generation !== gen) {
              throw new Error("transport detached during attach");
            }
            continue;
          }
          throw err;
        }
        throw error;
      }
      break;
    }
    this.ws = ws;
    this.connected.resolve();
    this.readerDone = this.readLoop();
  }

  private async resumeFromIdle(): Promise<void> {
    await this.sendLock.run(async () => {
      if (!this.idle || this.closing || this.serverClosed) return;
      const gen = this.generation;
      const newInfo = await this.opts.onReopenNeeded("idle_timeout");
      if (this.closing || this.generation !== gen) return;
      const ws = await this.connectOrDetach(newInfo, gen);
      if (this.closing || this.generation !== gen) {
        await ws.close(1000, "client_request").catch(() => undefined);
        return;
      }
      this.info = newInfo;
      this.ws = ws;
      this.nextSeq = 0;
      this.inflight.clear();
      this.history.length = 0;
      this.idle = false;
      this.consecutiveFailures = 0;
      if (!this.connected.settled) this.connected.resolve();
      this.opts.onStateHint(LeaseState.LIVE, "idle_resumed");
      this.readerDone = this.readLoop();
      this.wakeWaiters();
    });
  }

  private async connect(info: StreamInfo, isReconnect = false): Promise<WebSocketConnection> {
    let token: string | null = info.ws_token;
    let wsUrl: string | null = info.ws_url;
    // Per Span-03 API contract (Pages 3 & 5), ws_token is single-use: on every
    // reconnect to a held stream, renew via POST /v1/streams/{id}/ws-token.
    const needsMint =
      (isReconnect && (this.useToken || info.ws_token !== null)) ||
      (!isReconnect && this.useToken && token === null);
    if (needsMint) {
      const tok = await this.client.createStreamToken(info.stream_id);
      token = tok.token;
      wsUrl = tok.ws_url ?? wsUrl;
      info.ws_token = token;
      if (tok.ws_url) info.ws_url = tok.ws_url;
    }
    return this.client.connectStreamWs(info.stream_id, {
      model: info.model,
      token,
      wsUrl,
    });
  }

  /** Send an application-level `ping` and wait for the matching `pong`. */
  async ping(): Promise<number> {
    this.checkFatal();
    await this.connected.promise;
    this.checkFatal();
    let tsMs = Date.now();
    while (this.pongs.has(tsMs)) tsMs += 1;
    const deferred = new Deferred<number>();
    this.pongs.set(tsMs, deferred);
    await this.sendLock.run(async () => {
      if (!this.ws || this.closing) {
        this.pongs.delete(tsMs);
        throw new Error("the session has no open stream yet");
      }
      await this.ws.sendText(JSON.stringify({ type: "ping", ts_ms: tsMs }));
    });
    return deferred.promise;
  }

  async submit(frame: Frame, clientDropped = 0): Promise<void> {
    const bytes = await imageBytes(frame.data);
    validateFrame(frame.t, bytes, frame.contentType);
    for (;;) {
      this.checkFatal();
      await this.connected.promise;
      this.checkFatal();
      if (this.closing || this.serverClosed) throw new Error("live connection is closed");
      if (this.idle) {
        await this.resumeFromIdle();
        continue;
      }

      while (
        this.inflight.size + this.reserved >= this.maxInFlight &&
        !this.closing &&
        !this.serverClosed &&
        !this.fatal
      ) {
        await this.waitForChange();
      }
      this.checkFatal();
      if (this.closing || this.serverClosed) throw new Error("live connection is closed");

      this.reserved += 1;
      let holdsReservation = true;
      let retryAfterReconnect = false;
      try {
        await this.sendLock.run(async () => {
          this.checkFatal();
          if (this.closing || this.serverClosed) throw new Error("live connection is closed");
          if (this.idle || !this.ws) {
            retryAfterReconnect = true;
            return;
          }
          const clientSeq = this.nextSeq;
          const payload = encodeFrameMessage(clientSeq, frame.t, bytes, frame.contentType);
          this.nextSeq += 1;
          const sentAt = now();
          const entry: InFlight = { clientSeq, frame, bytes, sentAt, clientDropped, retries: 0 };
          this.inflight.set(clientSeq, entry);
          this.reserved -= 1;
          holdsReservation = false;
          if (this.queuePolicy === "block") {
            this.history.push(entry);
            if (this.history.length > 64) this.history.shift();
          }
          try {
            await this.ws.sendBytes(payload);
          } catch (error) {
            if (!(error instanceof WebSocketClosed)) throw error;
            // Reader loop handles reconnect and resends/drops.
          }
        });
      } finally {
        if (holdsReservation) {
          this.reserved -= 1;
          this.wakeWaiters();
        }
      }
      if (!retryAfterReconnect) return;
    }
  }

  async ask(question: WatchLike): Promise<AskResult> {
    this.checkFatal();
    await this.connected.promise;
    this.checkFatal();
    if (this.closing) throw new Error("the session has no open stream yet");

    this.askId += 1;
    const id = `q${this.askId}`;
    const deferred = new Deferred<AskResult>();
    this.asks.set(id, deferred);
    const msg = JSON.stringify({
      type: "ask",
      id,
      question: coerceWatch(question).asQuestion(),
    });
    await this.sendLock.run(async () => {
      if (!this.ws || this.closing) {
        this.asks.delete(id);
        throw new Error("the session has no open stream yet");
      }
      await this.ws.sendText(msg);
    });
    return deferred.promise;
  }

  async drain(): Promise<void> {
    while (this.inflight.size > 0 && !this.closing && !this.fatal) {
      await this.waitForChange();
    }
    this.checkFatal();
  }

  async detach(): Promise<void> {
    this.closing = true;
    this.generation += 1;
    if (!this.detachSignal.settled) this.detachSignal.resolve();
    if (!this.connected.settled) this.connected.resolve();
    this.wakeWaiters();
    const ws = this.ws;
    this.ws = null;
    if (ws) {
      await ws.sendText(JSON.stringify({ type: "close" })).catch(() => undefined);
      await ws.close(1000, "client_request").catch(() => undefined);
    }
    if (this.readerDone) {
      await this.readerDone.catch(() => undefined);
      this.readerDone = null;
    }
    for (const deferred of this.asks.values()) {
      if (!deferred.settled) deferred.reject(new Error("stream closed"));
    }
    this.asks.clear();
    for (const deferred of this.pongs.values()) {
      if (!deferred.settled) deferred.reject(new Error("stream closed"));
    }
    this.pongs.clear();
    this.info = null;
  }

  takePendingDrops(): number {
    const drops = this.pendingDrops;
    this.pendingDrops = 0;
    return drops;
  }

  // Reader & reconnect loop ---------------------------------------------------

  private async readLoop(): Promise<void> {
    try {
      while (!this.closing) {
        const ws = this.ws;
        if (!ws) break;
        let raw: string | Uint8Array;
        try {
          raw = await ws.recv();
        } catch (error) {
          if (this.closing) return;
          const closed =
            error instanceof WebSocketClosed ? error : new WebSocketClosed(1006, String(error));
          await this.handleClose(closed);
          continue;
        }
        const text = typeof raw === "string" ? raw : textDecoder.decode(raw);
        await this.handleMessage(JSON.parse(text) as Record<string, unknown>);
      }
    } catch (error) {
      this.fail(error);
    }
  }

  private async handleMessage(msg: Record<string, unknown>): Promise<void> {
    const kind = msg.type;
    if (kind === "frame_result" || kind === "answers") {
      const rawSeq = msg.client_seq ?? msg.seq;
      const seq = typeof rawSeq === "number" ? rawSeq : -1;
      const entry = this.inflight.get(seq);
      this.inflight.delete(seq);
      const result = parseFrameResult(msg);
      this.consecutiveFailures = 0;
      this.waitRetry = new RetryState(this.client.retry, { idempotent: true, retryBusy: true });
      const answeredAt = now();
      if (entry?.contextOnly) {
        this.wakeWaiters();
        return;
      }
      const serverDrops = this.pendingDrops;
      this.pendingDrops = 0;
      if (entry && this.info) {
        if (this.lastDeliveredT === null || entry.frame.t > this.lastDeliveredT) {
          this.lastDeliveredT = entry.frame.t;
        }
        this.opts.onAnswer({
          frame: entry.frame,
          result,
          sentAt: entry.sentAt,
          answeredAt,
          dropped: entry.clientDropped + serverDrops,
          streamId: this.info.stream_id,
          model: this.info.model ?? "",
        });
      }
      this.wakeWaiters();
      return;
    }

    if (kind === "pong") {
      const tsMs = typeof msg.ts_ms === "number" ? msg.ts_ms : 0;
      const deferred = this.pongs.get(tsMs);
      this.pongs.delete(tsMs);
      if (deferred && !deferred.settled) deferred.resolve(tsMs);
      return;
    }

    if (kind === "ready") {
      if (typeof msg.model === "string" && this.info && !this.info.model) {
        this.info.model = msg.model;
      }
      return;
    }

    if (kind === "resumed") {
      return;
    }

    if (kind === "stream_closed") {
      this.serverClosed = true;
      return;
    }

    if (kind === "backpressure") {
      if (typeof msg.max_in_flight === "number" && msg.max_in_flight >= 1) {
        this.maxInFlight = Math.min(this.maxInFlight, Math.trunc(msg.max_in_flight));
      }
      return;
    }

    if (kind === "dropped") {
      const seqs = Array.isArray(msg.seqs) ? msg.seqs.map(Number) : [];
      for (const s of seqs) {
        const entry = this.inflight.get(s);
        this.inflight.delete(s);
        this.pendingDrops += 1 + (entry?.clientDropped ?? 0);
      }
      if (this.queuePolicy === "block" && seqs.length > 0) {
        this.fail(
          new TransportError(`server dropped frame(s) seqs=[${seqs.join(", ")}] in block mode`),
        );
        return;
      }
      this.wakeWaiters();
      return;
    }

    if (kind === "ask_result") {
      const id = typeof msg.id === "string" ? msg.id : "";
      const deferred = this.asks.get(id);
      this.asks.delete(id);
      if (deferred && !deferred.settled) deferred.resolve(parseAskResult(msg));
      return;
    }

    if (kind === "state") {
      const state = msg.state;
      if (state === "engine_starting") {
        this.opts.onStateHint(LeaseState.WARMING, "engine_starting");
      } else if (
        state === "too_many_streams" ||
        state === "stream_limit" ||
        state === "model_busy"
      ) {
        this.opts.onStateHint(LeaseState.WAITING_FOR_SLOT, state);
      }
      return;
    }

    if (kind === "error") {
      await this.handleErrorMessage(msg);
    }
  }

  private async handleErrorMessage(msg: Record<string, unknown>): Promise<void> {
    const code = typeof msg.code === "string" ? msg.code : "";
    const isFatal = Boolean(msg.is_fatal);
    const err = errorFromResponse(400, { error: msg });

    if (typeof msg.id === "string") {
      const deferred = this.asks.get(msg.id);
      this.asks.delete(msg.id);
      if (deferred && !deferred.settled) deferred.reject(err);
      return;
    }

    const rawSeq = msg.client_seq ?? msg.seq;
    const seq = typeof rawSeq === "number" ? rawSeq : null;

    if (code === "unavailable" && !isFatal && seq !== null && this.inflight.has(seq)) {
      const entry = this.inflight.get(seq)!;
      entry.retries += 1;
      if (entry.retries <= this.client.retry.maxRetries) {
        this.connected = new Deferred();
        this.opts.onStateHint(LeaseState.WARMING, "unavailable");
        const ok = await this.sleepInterruptible(backoff(this.client.retry, entry.retries));
        if (!ok) {
          this.connected.resolve();
          return;
        }
        if (!this.closing) {
          await this.sendLock.run(async () => {
            if (this.ws && this.inflight.has(seq)) {
              const payload = encodeFrameMessage(
                entry.clientSeq,
                entry.frame.t,
                entry.bytes,
                entry.frame.contentType,
              );
              try {
                await this.ws.sendBytes(payload);
              } catch (error) {
                if (!(error instanceof WebSocketClosed)) throw error;
              }
            }
          });
          this.opts.onStateHint(LeaseState.LIVE, "retried");
        }
        this.connected.resolve();
        return;
      }
      this.fail(err);
      return;
    }

    if (isFatal) {
      if (code === "state_lost" || code === "stream_closed") {
        await this.handleClose(new WebSocketClosed(code === "state_lost" ? 4010 : 4004, code));
        return;
      }
      this.fail(err);
      return;
    }

    if (seq !== null) {
      const entry = this.inflight.get(seq);
      this.inflight.delete(seq);
      if (this.queuePolicy === "block") {
        this.fail(err);
        return;
      }
      this.pendingDrops += 1 + (entry?.clientDropped ?? 0);
      console.warn(`openwatch: frame client_seq=${seq} rejected by server`, err);
      this.wakeWaiters();
      return;
    }

    this.fail(err);
  }

  private async probeResume(ws: WebSocketConnection): Promise<Record<string, unknown> | null> {
    const tsMs = Date.now();
    const timeoutMs = Math.max(1000, Math.min(this.client.timeout, 15) * 1000);
    const pingFallbackMs = Math.min(250, timeoutMs);
    let timer: ReturnType<typeof setTimeout> | undefined;
    let done = false;
    const timeoutPromise = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        reject(new WebSocketClosed(1006, "resume probe timed out"));
      }, timeoutMs);
    });
    // Per Span-03 API contract (Page 5), read the server's immediate `resumed`
    // event before sending frames; if a legacy/direct server doesn't push one
    // unsolicited, fall back to a `ping`/`pong` probe on the same recv loop.
    const pingTimer = setTimeout(() => {
      if (!done) {
        void ws.sendText(JSON.stringify({ type: "ping", ts_ms: tsMs })).catch(() => undefined);
      }
    }, pingFallbackMs);
    const probePromise = (async () => {
      for (;;) {
        const raw = await ws.recv();
        const text = typeof raw === "string" ? raw : textDecoder.decode(raw);
        const msg = JSON.parse(text) as Record<string, unknown>;
        if (msg.type === "resumed") return msg;
        if (msg.type === "ready") return msg.resumed ? msg : null;
        if (msg.type === "pong" && msg.ts_ms === tsMs) return null;
      }
    })();
    try {
      return await Promise.race([probePromise, timeoutPromise]);
    } finally {
      done = true;
      if (timer !== undefined) clearTimeout(timer);
      if (pingTimer !== undefined) clearTimeout(pingTimer);
    }
  }

  private async handleClose(closed: WebSocketClosed): Promise<void> {
    const gen = this.generation;
    if (this.connected.settled) {
      this.connected = new Deferred();
    }
    const oldWs = this.ws;
    this.ws = null;
    if (oldWs) await oldWs.close(1000, "").catch(() => undefined);
    const disconnectErr = new TransportError(
      `WebSocket closed (${closed.code}) while waiting for response`,
    );
    for (const deferred of this.asks.values()) {
      if (!deferred.settled) deferred.reject(disconnectErr);
    }
    this.asks.clear();
    for (const deferred of this.pongs.values()) {
      if (!deferred.settled) deferred.reject(disconnectErr);
    }
    this.pongs.clear();

    if (this.closing || this.generation !== gen) return;

    const action: CloseAction = this.serverClosed ? "normal" : closeAction(closed.code);

    // Clean server-initiated close: do not reconnect or open a new billed stream.
    if (action === "normal") {
      if (this.queuePolicy === "block" && this.inflight.size > 0) {
        throw new TransportError(
          `server closed stream cleanly (${closed.code}) with ${this.inflight.size} frame(s) still in flight`,
        );
      }
      this.closing = true;
      this.serverClosed = true;
      this.opts.onStateHint(LeaseState.CLOSED, "server_closed");
      if (!this.connected.settled) this.connected.resolve();
      this.wakeWaiters();
      return;
    }

    // Idle timeout (4008) with no frames in flight: stay dormant without opening a new
    // billed stream, and lazily reopen on the next submit()/ask().
    if (action === "idle" && this.inflight.size === 0) {
      this.idle = true;
      this.info = null;
      this.consecutiveFailures = 0;
      this.opts.onStateHint(LeaseState.REOPENING, "idle_timeout");
      if (!this.connected.settled) this.connected.resolve();
      this.wakeWaiters();
      return;
    }

    if (action === "reopen" || action === "idle") {
      this.consecutiveFailures += 1;
      if (this.consecutiveFailures > this.client.retry.maxRetries) {
        throw errorFromWsClose(closed.code, closed.reason);
      }
      const reason =
        closed.code === 4008
          ? "idle_timeout"
          : closed.code === 4011
            ? "max_duration"
            : "stream_lost";
      const newInfo = await this.opts.onReopenNeeded(reason);
      if (this.closing || this.generation !== gen) return;
      this.info = newInfo;
      let ws: WebSocketConnection;
      try {
        ws = await this.connectOrDetach(newInfo, gen);
      } catch (error) {
        if (error instanceof WebSocketClosed) {
          await this.handleClose(error);
          return;
        }
        throw error;
      }
      await this.sendLock.run(async () => {
        if (this.closing || this.generation !== gen) {
          await ws.close(1000, "client_request").catch(() => undefined);
          return;
        }
        this.ws = ws;
        const pending = [...this.inflight.values()].sort((a, b) => a.clientSeq - b.clientSeq);
        this.inflight.clear();
        this.history.length = 0;
        this.nextSeq = 0;
        if (this.queuePolicy === "block") {
          for (const entry of pending) {
            const seq = this.nextSeq;
            this.nextSeq += 1;
            entry.clientSeq = seq;
            this.inflight.set(seq, entry);
          }
          for (const entry of pending) {
            try {
              await ws.sendBytes(
                encodeFrameMessage(
                  entry.clientSeq,
                  entry.frame.t,
                  entry.bytes,
                  entry.frame.contentType,
                ),
              );
            } catch (error) {
              if (error instanceof WebSocketClosed) break;
              throw error;
            }
          }
        } else {
          for (const entry of pending) {
            this.pendingDrops += 1 + entry.clientDropped;
          }
        }
      });
      this.connected.resolve();
      this.wakeWaiters();
      return;
    }

    const err = errorFromWsClose(closed.code, closed.reason);
    let delay: number;
    if (action === "wait") {
      const wait = this.waitRetry.onError(err);
      this.emitWaitHint(closed.code);
      delay = wait.seconds;
    } else if (action === "reconnect") {
      this.consecutiveFailures += 1;
      if (this.consecutiveFailures > this.client.retry.maxRetries) {
        throw err;
      }
      this.opts.onStateHint(LeaseState.REOPENING, "ws_disconnected");
      delay = backoff(this.client.retry, this.consecutiveFailures);
    } else {
      // Fatal / unknown protocol close codes (4001, 1002, 1003, 1007, 1008, 1009, ...).
      throw err;
    }

    while (!this.closing && this.generation === gen) {
      const ok = await this.sleepInterruptible(delay);
      if (!ok || this.closing || this.generation !== gen) return;
      let wsAttempt: WebSocketConnection | null = null;
      let resumed: Record<string, unknown> | null;
      try {
        wsAttempt = await this.connectOrDetach(this.info!, gen, true);
        resumed = await this.probeResume(wsAttempt);
      } catch (error) {
        if (wsAttempt) await wsAttempt.close(1000, "").catch(() => undefined);
        if (this.closing || this.generation !== gen) return;
        if (error instanceof WebSocketClosed) {
          const retryAction = closeAction(error.code);
          if (retryAction === "normal" || retryAction === "reopen" || retryAction === "idle") {
            await this.handleClose(error);
            return;
          }
          const closeErr = errorFromWsClose(error.code, error.reason);
          if (retryAction === "wait") {
            const wait = this.waitRetry.onError(closeErr);
            this.emitWaitHint(error.code);
            delay = wait.seconds;
            continue;
          }
          if (retryAction === "reconnect") {
            this.consecutiveFailures += 1;
            if (this.consecutiveFailures > this.client.retry.maxRetries) {
              throw closeErr;
            }
            delay = backoff(this.client.retry, this.consecutiveFailures);
            continue;
          }
          throw closeErr;
        }
        this.consecutiveFailures += 1;
        if (this.consecutiveFailures > this.client.retry.maxRetries) {
          throw error;
        }
        delay = backoff(this.client.retry, this.consecutiveFailures);
        continue;
      }

      await this.replayAfterReconnect(wsAttempt, resumed, gen);
      if (this.closing || this.generation !== gen) return;
      this.opts.onStateHint(LeaseState.LIVE, "reconnected");
      this.connected.resolve();
      this.wakeWaiters();
      return;
    }
  }

  private async replayAfterReconnect(
    ws: WebSocketConnection,
    resumed: Record<string, unknown> | null,
    gen: number,
  ): Promise<void> {
    const lastT = typeof resumed?.last_t === "number" ? resumed.last_t : null;
    // Contract Page 5: `resume_from_seq` is 1-based; next 0-based server index is
    // `resume_from_seq - 1` (e.g. after frame 0, resume_from_seq=2 -> next index=1).
    const nextServerIndex =
      typeof resumed?.resume_from_seq === "number"
        ? Math.max(0, Math.trunc(resumed.resume_from_seq) - 1)
        : null;
    const stateLost = Boolean(resumed?.state_lost);
    const lostUndelivered: InFlight[] = [];
    await this.sendLock.run(async () => {
      if (this.closing || this.generation !== gen) {
        await ws.close(1000, "client_request").catch(() => undefined);
        return;
      }
      this.ws = ws;
      if (lastT !== null || (nextServerIndex !== null && !stateLost)) {
        for (const [s, entry] of [...this.inflight.entries()]) {
          const alreadyProcessed =
            (lastT !== null && entry.frame.t <= lastT) ||
            (lastT === null && nextServerIndex !== null && entry.clientSeq < nextServerIndex);
          if (alreadyProcessed) {
            this.inflight.delete(s);
            if (!entry.contextOnly) lostUndelivered.push(entry);
          }
        }
      }
      if (lostUndelivered.length > 0) {
        if (this.queuePolicy === "block") {
          const times = lostUndelivered.map((e) => String(e.frame.t)).join(", ");
          throw new TransportError(
            `connection dropped before results for processed frame(s) t=[${times}] were delivered`,
          );
        }
        for (const entry of lostUndelivered) {
          this.pendingDrops += 1 + entry.clientDropped;
        }
      }
      if (stateLost && this.queuePolicy === "block") {
        for (const entry of this.history) {
          const needsReplay =
            (lastT === null && (nextServerIndex === null || entry.clientSeq >= nextServerIndex)) ||
            (lastT !== null && entry.frame.t > lastT);
          if (needsReplay && !this.inflight.has(entry.clientSeq)) {
            const alreadyDelivered =
              this.lastDeliveredT !== null && entry.frame.t <= this.lastDeliveredT;
            this.inflight.set(entry.clientSeq, {
              ...entry,
              clientDropped: alreadyDelivered ? 0 : entry.clientDropped,
              contextOnly: alreadyDelivered,
            });
          }
        }
      }
      const remaining = [...this.inflight.entries()].sort(([a], [b]) => a - b);
      if (this.queuePolicy === "block") {
        for (const [seq, entry] of remaining) {
          try {
            await ws.sendBytes(
              encodeFrameMessage(seq, entry.frame.t, entry.bytes, entry.frame.contentType),
            );
          } catch (error) {
            if (error instanceof WebSocketClosed) break;
            throw error;
          }
        }
      } else {
        for (const [seq, entry] of remaining) {
          this.inflight.delete(seq);
          this.pendingDrops += 1 + entry.clientDropped;
        }
      }
    });
  }

  private fail(error: unknown): void {
    this.fatal = { error };
    if (!this.connected.settled) this.connected.resolve();
    try {
      this.opts.onError?.(error);
    } catch (callbackErr) {
      console.error("openwatch: onError callback threw", callbackErr);
    }
    for (const deferred of this.asks.values()) {
      if (!deferred.settled) deferred.reject(error);
    }
    this.asks.clear();
    for (const deferred of this.pongs.values()) {
      if (!deferred.settled) deferred.reject(error);
    }
    this.pongs.clear();
    this.wakeWaiters();
  }
}
