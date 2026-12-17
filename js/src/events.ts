import type { FrameResult, Where } from "./client/types.js";
import { now } from "./internal/async.js";
import type { Frame } from "./sources/frame.js";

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

/** A second opinion on a signal event, from an application verifier. */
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

/** A copy of `event` with `verification` attached. */
export function withVerification<E extends SignalEvent>(event: E, verification: Verification): E {
  const copy = Object.create(Object.getPrototypeOf(event) as object) as E;
  return Object.assign(copy, event, { verification });
}

export type EventClass<E extends SessionEvent = SessionEvent> = abstract new (
  ...args: never[]
) => E;
