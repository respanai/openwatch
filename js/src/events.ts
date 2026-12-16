/**
 * Events emitted by a session, and the hub that delivers them.
 *
 * Every event carries `t` (video or capture time in seconds, when it refers to
 * a moment in the video) and `at` (wall-clock seconds when it was emitted).
 * Each class has a `type` string, so events also narrow as a discriminated
 * union. Consumers iterate (`for await (const e of session.subscribe(FrameAnswered))`)
 * or register listeners.
 */

import type { FrameResult, Where } from "./client/types.js";
import { Deferred, now } from "./internal/async.js";
import type { Frame } from "./sources/frame.js";

/** Lifecycle of the server-side stream behind a session. */
export const LeaseState = {
  IDLE: "idle",
  /** 503 engine_starting: the GPU is cold-starting. */
  WARMING: "warming",
  /** 429 / 409 model_busy: every stream slot is taken. */
  WAITING_FOR_SLOT: "waiting_for_slot",
  LIVE: "live",
  /** Replacing the stream (lost, idle-closed, weight change). */
  REOPENING: "reopening",
  CLOSED: "closed",
} as const;
export type LeaseState = (typeof LeaseState)[keyof typeof LeaseState];

interface EventInit {
  t?: number | null;
  at?: number;
}

export class SessionEvent {
  readonly type: string = "event";
  readonly t: number | null;
  readonly at: number;

  constructor(init: EventInit = {}) {
    this.t = init.t ?? null;
    this.at = init.at ?? now();
  }
}

export class SessionStateChanged extends SessionEvent {
  override readonly type = "session_state" as const;
  readonly state: LeaseState;
  readonly previous: LeaseState;
  readonly reason: string;
  readonly streamId: string | null;
  readonly model: string | null;

  constructor(
    init: EventInit & {
      state: LeaseState;
      previous: LeaseState;
      reason: string;
      streamId?: string | null;
      model?: string | null;
    },
  ) {
    super(init);
    this.state = init.state;
    this.previous = init.previous;
    this.reason = init.reason;
    this.streamId = init.streamId ?? null;
    this.model = init.model ?? null;
  }
}

/**
 * Span-03's answers for one frame, with both clocks.
 *
 * `frame` is the exact image that was answered, so a UI can show answers and
 * pixels from the same moment. `lag` is how far the answer trails the moment it
 * describes. `dropped` is how many newer frames were skipped before this one to
 * stay current.
 */
export class FrameAnswered extends SessionEvent {
  override readonly type = "frame_answered" as const;
  /** The answered frame's time. */
  declare readonly t: number;
  readonly result: FrameResult;
  readonly frameIndex: number;
  readonly streamId: string;
  readonly model: string;
  readonly capturedAt: number;
  readonly sentAt: number;
  readonly answeredAt: number;
  readonly dropped: number;
  readonly frame: Frame | null;

  constructor(
    init: EventInit & {
      t: number;
      result: FrameResult;
      frameIndex: number;
      streamId: string;
      model: string;
      capturedAt: number;
      sentAt: number;
      answeredAt: number;
      dropped?: number;
      frame?: Frame | null;
    },
  ) {
    super(init);
    this.result = init.result;
    this.frameIndex = init.frameIndex;
    this.streamId = init.streamId;
    this.model = init.model;
    this.capturedAt = init.capturedAt;
    this.sentAt = init.sentAt;
    this.answeredAt = init.answeredAt;
    this.dropped = init.dropped ?? 0;
    this.frame = init.frame ?? null;
  }

  get lag(): number {
    return this.answeredAt - this.capturedAt;
  }
}

/** The session moved to a new model weight (the model's running memory restarted). */
export class WeightChanged extends SessionEvent {
  override readonly type = "weight_changed" as const;
  readonly previous: string;
  readonly current: string;

  constructor(init: EventInit & { previous: string; current: string }) {
    super(init);
    this.previous = init.previous;
    this.current = init.current;
  }
}

/** A second opinion on a signal event, from a Span-03 `ask` or another model. */
export interface Verification {
  passed: boolean;
  /** Who verified: `"span-03-v14 ask"`, a vision LLM, ... */
  source: string;
  answer?: unknown;
  conf?: number | null;
  detail?: string | null;
}

export interface SignalEventInit extends EventInit {
  t: number;
  name: string;
  /** The model weight that produced the underlying answers. */
  source: string;
  verification?: Verification | null;
}

/** Base class for events derived from a watch's answers over time. */
export class SignalEvent extends SessionEvent {
  override readonly type: string = "signal";
  /** Signal events always refer to a moment in the video. */
  declare readonly t: number;
  readonly name: string;
  readonly source: string;
  readonly verification: Verification | null;

  constructor(init: SignalEventInit) {
    super(init);
    this.name = init.name;
    this.source = init.source;
    this.verification = init.verification ?? null;
  }
}

/** An {@link Event} watch fired. `t` is when it began (its onset). */
export class EventFired extends SignalEvent {
  override readonly type = "event_fired" as const;
  readonly conf: number;
  readonly where: Where | null;

  constructor(init: SignalEventInit & { conf: number; where?: Where | null }) {
    super(init);
    this.conf = init.conf;
    this.where = init.where ?? null;
  }
}

/**
 * A state began and held long enough to count. `t` is when it began.
 *
 * `id` is stable across the state's lifecycle and matches its {@link StateEnded}.
 * `confirmedT` is when the debounce completed.
 */
export class StateStarted extends SignalEvent {
  override readonly type = "state_started" as const;
  readonly id: string;
  readonly value: unknown;
  readonly previous: unknown;
  readonly confirmedT: number;
  readonly conf: number;

  constructor(
    init: SignalEventInit & {
      id: string;
      value: unknown;
      previous: unknown;
      confirmedT: number;
      conf: number;
    },
  ) {
    super(init);
    this.id = init.id;
    this.value = init.value;
    this.previous = init.previous;
    this.confirmedT = init.confirmedT;
    this.conf = init.conf;
  }
}

export type StateEndReason = "changed" | "stale" | "session_ended" | (string & {});

/**
 * A state ended. `t` is the end time, `startT` when it began.
 *
 * `reason` is `"changed"` (another value took over), `"stale"` (no answers for
 * longer than `timeout`) or `"session_ended"`.
 */
export class StateEnded extends SignalEvent {
  override readonly type = "state_ended" as const;
  readonly id: string;
  readonly value: unknown;
  readonly startT: number;
  readonly peakConf: number;
  readonly reason: StateEndReason;

  constructor(
    init: SignalEventInit & {
      id: string;
      value: unknown;
      startT: number;
      peakConf: number;
      reason: StateEndReason;
    },
  ) {
    super(init);
    this.id = init.id;
    this.value = init.value;
    this.startT = init.startT;
    this.peakConf = init.peakConf;
    this.reason = init.reason;
  }

  get duration(): number {
    return (this.t || this.startT) - this.startT;
  }
}

/** A {@link Count} watch moved to a new level (after smoothing and deadband). */
export class CountChanged extends SignalEvent {
  override readonly type = "count_changed" as const;
  readonly value: number;
  readonly previous: number | null;

  constructor(init: SignalEventInit & { value: number; previous: number | null }) {
    super(init);
    this.value = init.value;
    this.previous = init.previous;
  }
}

/** A signal event was checked. If `required` and it failed, the event was suppressed. */
export class VerificationCompleted extends SessionEvent {
  override readonly type = "verification_completed" as const;
  readonly event: SignalEvent;
  readonly verification: Verification;
  readonly required: boolean;

  constructor(
    init: EventInit & { event: SignalEvent; verification: Verification; required: boolean },
  ) {
    super(init);
    this.event = init.event;
    this.verification = init.verification;
    this.required = init.required;
  }
}

/** An application event published with `session.emit(name, data)`. */
export class CustomEvent extends SessionEvent {
  override readonly type = "custom" as const;
  readonly name: string;
  readonly data: Record<string, unknown>;

  constructor(init: EventInit & { name: string; data?: Record<string, unknown> }) {
    super(init);
    this.name = init.name;
    this.data = init.data ?? {};
  }
}

/** A handler threw. The session keeps running. */
export class HandlerFailed extends SessionEvent {
  override readonly type = "handler_failed" as const;
  readonly handler: string;
  readonly error: unknown;
  readonly trigger: SessionEvent;

  constructor(init: EventInit & { handler: string; error: unknown; trigger: SessionEvent }) {
    super(init);
    this.handler = init.handler;
    this.error = init.error;
    this.trigger = init.trigger;
  }
}

export type SessionEndReason = "source_ended" | "stopped" | "max_frames" | "error" | (string & {});

export class SessionEnded extends SessionEvent {
  override readonly type = "session_ended" as const;
  readonly reason: SessionEndReason;
  readonly error: unknown;

  constructor(init: EventInit & { reason: SessionEndReason; error?: unknown }) {
    super(init);
    this.reason = init.reason;
    this.error = init.error ?? null;
  }
}

/** Every event a session publishes, as a discriminated union on `type`. */
export type AnySessionEvent =
  | SessionStateChanged
  | FrameAnswered
  | WeightChanged
  | EventFired
  | StateStarted
  | StateEnded
  | CountChanged
  | VerificationCompleted
  | CustomEvent
  | HandlerFailed
  | SessionEnded;

/** A copy of `event` with `verification` attached. */
export function withVerification<E extends SignalEvent>(event: E, verification: Verification): E {
  const copy = Object.create(Object.getPrototypeOf(event) as object) as E;
  return Object.assign(copy, event, { verification });
}

export type EventClass<E extends SessionEvent = SessionEvent> = abstract new (
  ...args: never[]
) => E;

/** The events a list of event classes yields: their union, or every event for an empty list. */
export type EventsOf<K extends readonly EventClass[]> = K extends readonly []
  ? SessionEvent
  : InstanceType<K[number]>;

export type Listener = (event: SessionEvent) => void;

interface Queue {
  kinds: EventClass[];
  items: SessionEvent[];
  waiter: Deferred<void> | null;
}

/** Fans events out to listeners and async iterators. */
export class EventHub {
  private readonly listeners: Listener[] = [];
  private readonly queues = new Set<Queue>();
  private closed = false;

  constructor(private readonly maxQueue = 1024) {}

  /** `listener(event)` is called synchronously for every event. Errors are logged. */
  addListener(listener: Listener): () => void {
    this.listeners.push(listener);
    return () => {
      const i = this.listeners.indexOf(listener);
      if (i >= 0) this.listeners.splice(i, 1);
    };
  }

  publish(event: SessionEvent): void {
    for (const listener of [...this.listeners]) {
      try {
        listener(event);
      } catch (error) {
        console.error("openwatch: event listener failed", error);
      }
    }
    for (const queue of this.queues) {
      if (queue.kinds.length && !queue.kinds.some((k) => event instanceof k)) continue;
      if (queue.items.length >= this.maxQueue) {
        queue.items.shift(); // a slow reader must not stall the session
        console.warn("openwatch: event queue full; dropped the oldest event");
      }
      queue.items.push(event);
      queue.waiter?.resolve();
    }
  }

  /** Yield events of the given types (all events if none) until the hub closes. */
  subscribe<K extends EventClass[]>(...kinds: K): AsyncIterableIterator<EventsOf<K>> {
    type E = EventsOf<K>;
    const queue: Queue = { kinds, items: [], waiter: null };
    this.queues.add(queue);
    const isClosed = () => this.closed;
    const queues = this.queues;
    async function* iterate(): AsyncGenerator<E> {
      try {
        for (;;) {
          const next = queue.items.shift();
          if (next !== undefined) {
            yield next as E;
            continue;
          }
          if (isClosed()) return;
          queue.waiter = new Deferred();
          await queue.waiter.promise;
          queue.waiter = null;
        }
      } finally {
        queues.delete(queue);
      }
    }
    return iterate();
  }

  close(): void {
    this.closed = true;
    for (const queue of this.queues) queue.waiter?.resolve();
  }
}
