/** Signals: per-watch time logic that turns answers into events. */

import type { FrameAnswered, SignalEvent } from "../events.js";
import { observationsFrom, type Observation } from "../observations.js";
import type { Watch, WatchType } from "../watches.js";
import type { Signal } from "./base.js";
import { CountSignal, type CountSignalOptions } from "./count.js";
import { EventSignal, type EventSignalOptions } from "./event.js";
import { LocationSignal, type LocationSignalOptions } from "./location.js";
import { StateSignal, type StateSignalOptions } from "./state.js";

export { EventSelector, Signal, type VerifierContext, type VerifyOptions } from "./base.js";
export { CountSignal, type CountSignalOptions } from "./count.js";
export { EventSignal, type EventSignalOptions } from "./event.js";
export { LocationSignal, type LocationSignalOptions } from "./location.js";
export { StateSignal, type StateSignalOptions } from "./state.js";
export { AskVerifier, type VerifierFn, type VerifierLike } from "./verify.js";

export interface SnakeCaseSignalAliases {
  /** Snake-case alias for `minConf` (matches Python SDK filter configs). */
  min_conf?: number | null;
}

export type SignalOptions =
  | (EventSignalOptions & SnakeCaseSignalAliases)
  | (StateSignalOptions & SnakeCaseSignalAliases)
  | (CountSignalOptions & SnakeCaseSignalAliases)
  | (LocationSignalOptions & SnakeCaseSignalAliases);

const SNAKE_OPTION_ALIASES: Record<string, string> = {
  min_conf: "minConf",
};

/** Normalize snake_case filter aliases (`min_conf`) to camelCase signal options. */
export function normalizeSignalOptions(options: SignalOptions): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(options)) {
    if (value === undefined) continue;
    const mapped = Object.hasOwn(SNAKE_OPTION_ALIASES, key) ? SNAKE_OPTION_ALIASES[key]! : key;
    if (
      mapped !== key &&
      Object.hasOwn(options, mapped) &&
      (options as Record<string, unknown>)[mapped] !== undefined
    ) {
      throw new TypeError(`pass either '${mapped}' or '${key}', not both`);
    }
    out[mapped] = value;
  }
  return out;
}

const DEFAULTS: Record<WatchType, new (watch: Watch, opts?: never) => Signal> = {
  moment: EventSignal,
  yes_no: StateSignal,
  choice: StateSignal,
  number: CountSignal,
  point: LocationSignal,
  box: LocationSignal,
};

/** The default signal for a watch's type, configured with `options`. */
export function signalFor(watch: Watch, options: SignalOptions = {}): Signal {
  const cls = DEFAULTS[watch.type] as new (watch: Watch, opts?: Record<string, unknown>) => Signal;
  return new cls(watch, normalizeSignalOptions(options));
}

/** The signals of one session, fed frame by frame. */
export class SignalSet implements Iterable<Signal> {
  private readonly signals = new Map<string, Signal>();

  constructor(signals: Iterable<Signal> = []) {
    for (const signal of signals) this.add(signal);
  }

  add<S extends Signal>(signal: S): S {
    if (this.signals.has(signal.name)) {
      throw new Error(`a signal for watch '${signal.name}' already exists`);
    }
    this.signals.set(signal.name, signal);
    return signal;
  }

  get(name: string): Signal | undefined {
    return this.signals.get(name);
  }

  has(name: string): boolean {
    return this.signals.has(name);
  }

  get size(): number {
    return this.signals.size;
  }

  [Symbol.iterator](): Iterator<Signal> {
    return this.signals.values();
  }

  get watches(): Watch[] {
    return [...this.signals.values()].map((s) => s.watch);
  }

  /** Observations from one answered frame and the events they cause. */
  process(frame: FrameAnswered): { observations: Observation[]; events: SignalEvent[] } {
    const observations = observationsFrom(frame);
    const events: SignalEvent[] = [];
    for (const observation of observations) {
      const signal = this.signals.get(observation.name);
      if (signal) events.push(...signal.update(observation));
    }
    return { observations, events };
  }

  finish(reason = "session_ended"): SignalEvent[] {
    return [...this.signals.values()].flatMap((s) => s.finish(reason));
  }

  reset(): void {
    for (const signal of this.signals.values()) signal.reset();
  }

  configuration(): Record<string, Record<string, unknown>> {
    return Object.fromEntries([...this.signals].map(([name, s]) => [name, s.options()]));
  }
}
