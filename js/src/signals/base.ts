/** Signal base class and event selectors. */

import type { Answer, AskResult } from "../client/types.js";
import type { EventClass, SessionEvent, SignalEvent, Verification } from "../events.js";
import type { Observation } from "../observations.js";
import { Watch, type WatchLike } from "../watches.js";
import { AskVerifier, type VerifierFn, type VerifierLike } from "./verify.js";

/** What a verifier may use from the session. */
export interface VerifierContext {
  ask(question: WatchLike, opts?: { t?: number }): Promise<AskResult>;
  /** Weight the current stream runs on (`null` before it opens). */
  readonly weight: string | null;
}

/**
 * Matches one kind of event from one signal, optionally filtered.
 *
 * Selectors are what handlers subscribe to: `session.on(down.started, handler)`.
 */
export class EventSelector<S extends SignalEvent = SignalEvent> {
  constructor(
    readonly kind: EventClass<S>,
    readonly name: string,
    readonly predicate: ((event: S) => boolean) | null = null,
  ) {}

  matches(event: SessionEvent): event is S {
    if (!(event instanceof this.kind) || event.name !== this.name) return false;
    return this.predicate === null || this.predicate(event);
  }

  /** A narrower selector, e.g. `down.ended.where((e) => e.duration > 5)`. */
  where(predicate: (event: S) => boolean): EventSelector<S> {
    const previous = this.predicate;
    if (previous === null) return new EventSelector(this.kind, this.name, predicate);
    return new EventSelector(this.kind, this.name, (e) => previous(e) && predicate(e));
  }

  toString(): string {
    return `<${this.kind.name} from '${this.name}'${this.predicate ? " (filtered)" : ""}>`;
  }
}

export interface VerifyOptions {
  /** Suppress events that fail verification (otherwise they are delivered with the result). */
  require?: boolean;
  /** For question checks: whether an answer passes. Defaults to "yes" (or a truthy value). */
  accept?: (answer: Answer) => boolean;
  /** For question checks: fail answers below this confidence. */
  minConf?: number | null;
}

/** Checks that options are known to a signal, like Python keyword arguments. */
export function checkOptions(signal: string, options: object, allowed: readonly string[]): void {
  const unknown = Object.keys(options).filter((k) => !allowed.includes(k));
  if (unknown.length) {
    throw new TypeError(`${signal} got unexpected options: ${unknown.sort().join(", ")}`);
  }
}

/**
 * Turns one watch's observations into lifecycle events.
 *
 * Signals are pure and synchronous: feed observations in time order through
 * {@link update}, call {@link finish} at the end.
 */
export abstract class Signal {
  readonly watch: Watch;
  last: Observation | null = null;
  verifier: VerifierFn | null = null;
  requireVerification = false;

  constructor(watch: Watch) {
    this.watch = watch;
  }

  /**
   * Get a second opinion before handlers see this signal's onset events.
   *
   * `check` is a follow-up question for Span-03 (answered from the stream's
   * memory) or any verifier: a function `(event, session) => Verification` or an
   * object with a `verify` method. With `require: true` events that fail
   * verification are suppressed; otherwise they are delivered with
   * `event.verification` attached.
   */
  verify(check: WatchLike | VerifierLike, opts: VerifyOptions = {}): this {
    if (typeof check === "string" || check instanceof Watch || isQuestionObject(check)) {
      const verifier = new AskVerifier(check, {
        ...(opts.accept ? { accept: opts.accept } : {}),
        minConf: opts.minConf ?? null,
      });
      this.verifier = (event, ctx) => verifier.verify(event, ctx);
    } else {
      if (opts.accept !== undefined || (opts.minConf !== undefined && opts.minConf !== null)) {
        throw new TypeError("accept/minConf apply to question checks only");
      }
      this.verifier =
        typeof check === "function" ? check : (event, ctx) => check.verify(event, ctx);
    }
    this.requireVerification = opts.require ?? false;
    return this;
  }

  get name(): string {
    return this.watch.name;
  }

  /** Consume one observation and return the events it caused. */
  abstract update(observation: Observation): SignalEvent[];

  /** Close any open state (end of session or recording). */
  finish(_reason = "session_ended"): SignalEvent[] {
    return [];
  }

  /** Forget all state (e.g. after the model's memory restarted). */
  abstract reset(): void;

  /** Configuration, for logs and reprs. */
  options(): Record<string, unknown> {
    return {};
  }

  toString(): string {
    const opts = Object.entries(this.options())
      .map(([k, v]) => `${k}=${JSON.stringify(v)}`)
      .join(", ");
    return `${this.constructor.name}(${String(this.watch)}${opts ? `, ${opts}` : ""})`;
  }
}

function isQuestionObject(value: unknown): value is { text: string } {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as { text?: unknown }).text === "string" &&
    typeof (value as { verify?: unknown }).verify !== "function"
  );
}

export type { Verification };
