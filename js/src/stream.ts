import { StateEnded, type SignalEvent } from "./events.js";
import { OpenWatchError } from "./error.js";
import { questionKind, type Question } from "./questions.js";
import { type VerifierContext } from "./signals/base.js";
import { type Signal } from "./signals/index.js";
import type { Timeline } from "./timeline.js";
import {
  DEFAULT_MODEL,
  type StreamState,
  TIMEOUTS_S,
  LIMITS,
  classifyCloseCode,
  type FrameResult,
  type AnswerValueKey,
  decodeMessage,
} from "./protocol.js";
import { DEFAULT_MAX_BUFFER_FRAMES, packFrame, Vp9ReplayBuffer } from "./vp9.js";
import type { FilterEngine } from "./filters.js";
import { MAX_WS_BUFFERED_BYTES, attachWsUrl, ReconnectController } from "./transport.js";
import type { OpenWatch } from "./api.js";
import { BoundedQueue } from "./queue.js";

export class Stream {
  readonly streamId: string;
  private readonly filterEngine: FilterEngine;
  private readonly questionKinds = new Map<string, AnswerValueKey>();
  private ws: WebSocket;
  private readonly replay = new Vp9ReplayBuffer();
  private readonly results = new BoundedQueue<FrameResult | Error>(LIMITS.max_result_queue);
  private readonly notifications = new BoundedQueue<SignalEvent | Error>(
    LIMITS.max_event_queue,
    (event) => event instanceof StateEnded,
  );
  private readonly pendingImages: Uint8Array[] = [];
  private ackTimer: ReturnType<typeof setInterval> | null = null;
  private lastSentAck = 0;
  private nextImageSeq = 0;
  private _state: StreamState = "open";
  private _error: OpenWatchError | null = null;
  private signalsFinished = false;
  private readonly retry: ReconnectController;
  private drainResolve: (() => void) | null = null;
  private deleted = false;
  private closePromise: Promise<void> | null = null;
  private readonly endDrainTimeoutMs: number;

  constructor(
    private readonly client: OpenWatch,
    private readonly meta: {
      id: string;
      wsUrl: string;
      token: string;
      holdSeconds: number;
      questions?: Question[];
      verifierContext?: VerifierContext;
      model?: string;
      engine: FilterEngine;
      initialServerAck?: number;
      wsConnectTimeoutMs?: number;
      endDrainTimeoutMs?: number;
    },
    ws: WebSocket,
  ) {
    this.streamId = meta.id;
    this.ws = ws;

    this.retry = new ReconnectController(
      Math.max(0, meta.holdSeconds) * 1000,
      meta.wsConnectTimeoutMs ?? TIMEOUTS_S.ws_connect * 1000,
    );
    this.endDrainTimeoutMs = meta.endDrainTimeoutMs ?? TIMEOUTS_S.end_drain * 1000;
    this.filterEngine = meta.engine;
    for (const q of meta.questions ?? []) {
      this.questionKinds.set(q.id, questionKind(q));
    }
    if (meta.initialServerAck !== undefined && meta.initialServerAck > 0) {
      this.replay.applyServerAck(meta.initialServerAck);
    }
    this.bindSocket(ws);
    this.ackTimer = setInterval(() => {
      if (this._state !== "open" || this.ws.readyState !== WebSocket.OPEN) {
        return;
      }
      const cur = this.replay.clientAck;
      if (cur > this.lastSentAck) {
        try {
          this.ws.send(JSON.stringify({ type: "ack", seq: cur }));
          this.lastSentAck = cur;
        } catch {
          // Ignore send errors on closing socket.
        }
      }
    }, TIMEOUTS_S.ack_interval * 1000);
    this.ackTimer.unref?.();
  }

  get state(): StreamState {
    return this._state;
  }

  get error(): OpenWatchError | null {
    return this._error;
  }

  get timeline(): Timeline {
    return this.filterEngine.timeline;
  }

  get serverAck(): number {
    return this.replay.serverAck;
  }

  private readonly drops = new Map<string, number>();

  /** Cumulative image drops reported by ingress, grouped by reason. */
  get droppedFrames(): Readonly<Record<string, number>> {
    return Object.fromEntries(this.drops);
  }

  get clientAck(): number {
    return this.replay.clientAck;
  }

  /** Snapshot of current filtered values per question (`stream.values`). */
  get values(): Record<string, unknown> {
    return this.filterEngine.values;
  }

  private assertSendable(): void {
    if (this._state === "failed") {
      throw this._error ?? new OpenWatchError("stream has failed", "transport_error");
    }
    if (this._state === "closed" || this._state === "closing") {
      throw new OpenWatchError("stream is closed", "closed");
    }
  }

  private readonly startedAt = performance.now();
  private readonly timestamps = new Map<number, number>();
  private lastMs = -1;

  private elapsedMs(): number {
    return Math.floor(performance.now() - this.startedAt);
  }

  private recordTime(seq: number, tMs: number): void {
    this.lastMs = tMs;
    this.timestamps.set(seq, tMs);
    this.timestamps.delete(seq - DEFAULT_MAX_BUFFER_FRAMES);
  }

  sendVp9(vp9: Uint8Array, tMs = Math.max(this.lastMs + 1, this.elapsedMs())): number {
    this.assertSendable();
    if (this.ws.readyState === WebSocket.OPEN && this.ws.bufferedAmount > MAX_WS_BUFFERED_BYTES) {
      throw new OpenWatchError(
        "WebSocket send buffer full (backpressure)",
        "backpressure",
        undefined,
        true,
      );
    }
    if (!Number.isSafeInteger(tMs) || tMs <= this.lastMs) {
      throw new OpenWatchError("t_ms must be a strictly increasing integer", "invalid_config");
    }
    const seq = this.replay.push(vp9, tMs);
    this.recordTime(seq, tMs);
    // While reconnecting or awaiting the server's initial reconnect ack, buffer only;
    // the reconnect replay sends every buffered frame once in strict sequence order.
    if (this._state === "open" && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(packFrame(seq, vp9, tMs));
    }
    return seq;
  }

  /**
   * Push a raw JPEG/PNG/WebP image frame to an image-capable gateway.
   *
   * Skips local VP9 header validation so the edge container transcodes frames to VP9.
   * Frames sent during a reconnect are queued (bounded by `LIMITS.max_outbound_queue`)
   * and flushed in FIFO order upon reattach.
   */
  sendImage(imageBytes: Uint8Array): number {
    this.assertSendable();
    if (imageBytes.byteLength === 0) {
      throw new OpenWatchError("image payload must not be empty", "invalid_config");
    }
    if (this.ws.readyState === WebSocket.OPEN && this.ws.bufferedAmount > MAX_WS_BUFFERED_BYTES) {
      throw new OpenWatchError(
        "WebSocket send buffer full (backpressure)",
        "backpressure",
        undefined,
        true,
      );
    }
    if (
      (this._state !== "open" ||
        this.ws.readyState !== WebSocket.OPEN ||
        this.pendingImages.length > 0) &&
      this.pendingImages.length >= LIMITS.max_outbound_queue
    ) {
      throw new OpenWatchError(
        "outbound image queue full (backpressure)",
        "backpressure",
        undefined,
        true,
      );
    }
    const seq = this.nextImageSeq;
    this.nextImageSeq += 1;
    this.recordTime(seq, this.elapsedMs());
    if (
      this._state === "open" &&
      this.ws.readyState === WebSocket.OPEN &&
      this.pendingImages.length === 0
    ) {
      this.ws.send(imageBytes);
    } else {
      this.pendingImages.push(new Uint8Array(imageBytes));
    }
    return seq;
  }

  async receive(timeoutMs?: number): Promise<FrameResult | null> {
    const next = await this.results.receive(timeoutMs);
    if (next instanceof Error) {
      throw next;
    }
    return next;
  }

  async receiveEvent(timeoutMs?: number): Promise<SignalEvent | null> {
    const item = await this.notifications.receive(timeoutMs);
    if (item instanceof Error) throw item;
    return item;
  }

  async *events(): AsyncGenerator<SignalEvent, void, void> {
    while (true) {
      const ev = await this.receiveEvent();
      if (ev === null) return;
      yield ev;
    }
  }

  async close(opts?: { drainTimeoutMs?: number }): Promise<void> {
    if (this.closePromise !== null) {
      return this.closePromise;
    }
    this.closePromise = this.doClose(opts?.drainTimeoutMs ?? this.endDrainTimeoutMs);
    return this.closePromise;
  }

  private async doClose(drainTimeoutMs: number): Promise<void> {
    this.clearAckTimer();

    this.retry.cancel();

    if (this._state === "open" || this._state === "reconnecting") {
      this._state = "closing";
      if (this.ws.readyState === WebSocket.OPEN) {
        const drainPromise = new Promise<void>((resolve) => {
          let settled = false;
          const done = () => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            if (this.drainResolve === done) {
              this.drainResolve = null;
            }
            resolve();
          };
          const timer = setTimeout(done, Math.max(0, drainTimeoutMs));
          this.drainResolve = done;
        });

        try {
          this.ws.send(JSON.stringify({ type: "end" }));
          await drainPromise;
        } catch {
          this.transitionFailed(new OpenWatchError("failed to send end", "transport_error"));
        }
      }
      try {
        if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
          this.ws.close(1000);
        }
      } catch {
        // Ignore close errors.
      }
      this.transitionClosed();
    } else {
      try {
        if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
          this.ws.close(1000);
        }
      } catch {
        // Ignore close errors.
      }
    }

    if (!this.deleted) {
      this.deleted = true;
      await this.client.deleteStreamBestEffort(this.streamId).catch(() => {});
    }
  }

  private clearAckTimer(): void {
    if (this.ackTimer !== null) {
      clearInterval(this.ackTimer);
      this.ackTimer = null;
    }
  }

  private finishSignalsOnce(reason: string): void {
    if (this.signalsFinished) return;
    this.signalsFinished = true;
    for (const ev of this.filterEngine.finish(reason)) {
      this.pushEvent(ev);
    }
  }

  private transitionClosed(): void {
    if (this._state === "closed" || this._state === "failed") {
      return;
    }
    this._state = "closed";
    this.clearAckTimer();
    this.finishSignalsOnce("stream_ended");
    this.results.close();
    this.notifications.close();
    if (this.drainResolve !== null) {
      this.drainResolve();
    }
  }

  private transitionFailed(err: OpenWatchError): void {
    if (this._state === "closed" || this._state === "failed") {
      return;
    }
    this._state = "failed";
    this._error = err;
    this.retry.cancel();
    this.clearAckTimer();
    try {
      if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
        this.ws.close(1000);
      }
    } catch {
      // Ignore close errors.
    }
    this.results.close(err);
    this.notifications.close(err);
    if (this.drainResolve !== null) {
      this.drainResolve();
    }
  }

  signal(id: string): Signal {
    const signal = this.filterEngine.getSignal(id);
    if (!signal) throw new OpenWatchError("unknown question " + id, "invalid_config");
    return signal;
  }

  private pushEvent(ev: SignalEvent): void {
    if (!this.notifications.push(ev, this.signalsFinished)) {
      this.transitionFailed(new OpenWatchError("undelivered state endings", "queue_full"));
    }
  }

  private async handleServerText(raw: string): Promise<void> {
    try {
      const msg = decodeMessage(raw, this.questionKinds);
      if (msg.type === "ack") {
        this.replay.applyServerAck(msg.seq);
        this.retry.progress(this.replay.clientAck, this.replay.serverAck);
      } else if (msg.type === "dropped") {
        this.drops.set(msg.reason, (this.drops.get(msg.reason) ?? 0) + msg.count);
      } else if (msg.type === "result") {
        const { seq, client_seq: input } = msg;
        if (seq < this.replay.clientAck) return;
        const result: FrameResult = {
          ...msg,
          t: (this.timestamps.get(input ?? seq) ?? this.elapsedMs()) / 1000,
        };
        const emitted = await this.filterEngine.processVerified(
          result,
          this.meta.verifierContext ?? {
            weight: this.meta.model ?? DEFAULT_MODEL,
            ask: async () => {
              throw new OpenWatchError(
                "question verification needs a verifierContext with ask()",
                "invalid_config",
              );
            },
          },
        );
        if (this._state === "failed" || this._state === "closed") return;
        this.replay.recordResultReceived(seq);
        this.retry.progress(this.replay.clientAck, this.replay.serverAck);
        for (const ev of emitted) {
          this.pushEvent(ev);
        }
        this.results.push(result);
      } else if (msg.type === "ended") {
        this.transitionClosed();
      } else if (msg.type === "error") {
        this.transitionFailed(new OpenWatchError(msg.message, msg.code));
      } else {
        // forward-compatible — ignore valid JSON objects with unrecognized string type.
        return;
      }
    } catch (err) {
      this.transitionFailed(
        err instanceof OpenWatchError ? err : new OpenWatchError(String(err), "fatal_protocol"),
      );
    }
  }

  private bindSocket(ws: WebSocket): void {
    // Keep messages and socket closure ordered while an async verifier is running.
    let pending = Promise.resolve();
    let backlog = 0;
    ws.addEventListener("message", (event) => {
      if (ws !== this.ws || this._state === "failed" || this._state === "closed") return;
      if (backlog >= LIMITS.max_result_queue) {
        this.transitionFailed(new OpenWatchError("verification backlog exceeded", "queue_full"));
        return;
      }
      backlog++;
      pending = pending.then(async () => {
        backlog--;
        if (ws !== this.ws || this._state === "closed" || this._state === "failed") {
          return;
        }
        if (typeof event.data !== "string") {
          return;
        }
        await this.handleServerText(event.data);
      });
    });

    ws.addEventListener("close", (event) => {
      void pending.then(() => {
        if (ws !== this.ws) {
          return;
        }
        if (this._state === "closing") {
          if (classifyCloseCode(event.code) === "clean_end") {
            this.transitionClosed();
          } else {
            this.transitionFailed(
              new OpenWatchError(
                `WebSocket closed during drain (${event.code})`,
                "transport_error",
              ),
            );
          }
          return;
        }
        if (this._state === "closed" || this._state === "failed") {
          return;
        }
        const action = classifyCloseCode(event.code);
        if (action === "clean_end") {
          this.transitionClosed();
          return;
        }
        if (action === "reconnect") {
          void this.reconnect();
          return;
        }
        this.transitionFailed(
          new OpenWatchError(event.reason || `WebSocket closed with code ${event.code}`, action),
        );
      });
    });
  }

  private async reconnect(): Promise<void> {
    if (this._state !== "open") return;
    this._state = "reconnecting";

    try {
      const attached = await this.retry.resume(
        this.replay.clientAck,
        this.replay.serverAck,
        () =>
          attachWsUrl(
            this.meta.wsUrl,
            this.meta.token,
            this.replay.clientAck,
            this.nextImageSeq - this.pendingImages.length,
            this.elapsedMs(),
          ),
        (ws, ack) => this.replayOn(ws, ack),
      );
      if (!attached && this._state === "reconnecting") this.transitionClosed();
    } catch (err) {
      this.transitionFailed(
        err instanceof OpenWatchError ? err : new OpenWatchError(String(err), "transport_error"),
      );
    }
  }

  private replayOn(ws: WebSocket, initialAck: number): void {
    this.replay.applyServerAck(initialAck);
    const previous = this.ws;
    this.ws = ws;
    this.bindSocket(ws);
    try {
      for (const frame of this.replay.framesFrom(initialAck)) {
        ws.send(packFrame(frame.seq, frame.vp9, frame.tMs));
      }
      while (this.pendingImages.length) {
        ws.send(this.pendingImages[0]!);
        this.pendingImages.shift();
      }
    } catch (err) {
      // Ignore callbacks from this attempt while the caller retries.
      this.ws = previous;
      throw err;
    }

    this._state = "open";
  }
}
