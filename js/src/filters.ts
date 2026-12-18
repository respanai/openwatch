import {
  EventFired,
  StateStarted,
  StateEnded,
  withVerification,
  type SignalEvent,
} from "./events.js";
import { OpenWatchError } from "./error.js";
import { validateQuestion, type Question } from "./questions.js";
import { type VerifierContext } from "./signals/base.js";
import { observation, type Observation } from "./observations.js";
import {
  CountSignal,
  EventSignal,
  LocationSignal,
  StateSignal,
  signalFor,
  type Signal,
  type SignalOptions,
} from "./signals/index.js";
import { Timeline } from "./timeline.js";
import {
  type FilterOptions,
  type StreamConfig,
  type Answer,
  type FrameResult,
} from "./protocol.js";

/** Validate a Span-03 v2 stream configuration before sending any HTTP request. */
export function prepareFilters(config: StreamConfig): FilterEngine {
  if (!config || typeof config !== "object") {
    throw new OpenWatchError("stream config must be an object", "invalid_config");
  }
  const rates = config.answers_per_s;
  if (
    rates !== undefined &&
    (!rates ||
      typeof rates !== "object" ||
      Array.isArray(rates) ||
      Object.entries(rates).some(
        ([k, v]) =>
          !["yes_no", "count", "choice", "points", "boxes", "moment"].includes(k) ||
          !Number.isInteger(v) ||
          v < 0 ||
          v > 255,
      ))
  ) {
    throw new OpenWatchError("invalid per-kind rates", "invalid_config");
  }
  if (config.res !== undefined) {
    if (typeof config.res !== "number" || !Number.isFinite(config.res) || config.res <= 0) {
      throw new OpenWatchError("res must be a finite number > 0", "invalid_config");
    }
  }
  if (!Array.isArray(config.questions) || config.questions.length === 0) {
    throw new OpenWatchError("questions must be a non-empty array", "invalid_config");
  }
  // Also validate filters and signal construction eagerly so invalid filter options fail before POST.
  return new FilterEngine(config.questions, config.filters);
}

function camelKey(key: string): string {
  return key.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());
}

function normalizeFilterOptions(raw?: FilterOptions): {
  signalKind?: "event" | "state" | "count" | "location";
  opts: SignalOptions;
} {
  if (!raw) {
    return { opts: {} };
  }
  let signalKind: "event" | "state" | "count" | "location" | undefined;
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(raw)) {
    if (v === undefined) continue;
    if (k === "signal") {
      signalKind = v as "event" | "state" | "count" | "location";
      continue;
    }
    out[camelKey(k)] = v;
  }
  return { signalKind, opts: out };
}

function answerToObservation(t: number, ans: Answer): Observation {
  const v = ans.value;
  if ("yes_no" in v) {
    return observation({
      t,
      name: ans.question,
      kind: "yes_no",
      value: v.yes_no,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  if ("count" in v) {
    return observation({
      t,
      name: ans.question,
      kind: "count",
      value: v.count,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  if ("choice" in v) {
    return observation({
      t,
      name: ans.question,
      kind: "choice",
      value: v.choice,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  if ("moment" in v) {
    const fired = v.moment as boolean;
    return observation({
      t,
      name: ans.question,
      kind: "moment",
      value: fired,
      fired,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  if ("points" in v) {
    const pts = v.points as Array<{ x: number; y: number }>;
    const first = pts[0];
    return observation({
      t,
      name: ans.question,
      kind: "points",
      value: pts,
      where: first ? { point: [first.x, first.y], box: null } : null,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  const bxs = v.boxes as Array<{ x0: number; y0: number; x1: number; y1: number }>;
  const first = bxs[0];
  return observation({
    t,
    name: ans.question,
    kind: "boxes",
    value: bxs,
    where: first ? { point: null, box: [first.x0, first.y0, first.x1, first.y1] } : null,
    source: "span-03",
    conf: ans.confidence,
  });
}

/**
 * Integrated Span-03 v2 client-side filter & timeline engine.
 *
 * Maps v2 questions to signals, parses snake_case or camelCase filter options,
 * evaluates incoming v2 frame results (or raw observations), and tracks timeline & values.
 */
export class FilterEngine {
  readonly timeline = new Timeline();
  private readonly signals = new Map<string, Signal>();

  constructor(questions: Question[], filters?: Record<string, FilterOptions>) {
    const validated = questions.map(validateQuestion);
    const knownIds = new Set(validated.map((q) => q.id));
    for (const key of Object.keys(filters ?? {})) {
      if (!knownIds.has(key)) {
        throw new OpenWatchError(
          `filter references unknown question id '${key}'`,
          "invalid_config",
        );
      }
    }
    for (const q of validated) {
      const { signalKind, opts } = normalizeFilterOptions(filters?.[q.id]);
      try {
        if (this.signals.has(q.id)) throw new TypeError("duplicate question id " + q.id);
        let sig: Signal;
        if (signalKind === "event") {
          sig = new EventSignal(q, opts);
        } else if (signalKind === "state") {
          sig = new StateSignal(q, opts);
        } else if (signalKind === "count") {
          sig = new CountSignal(q, opts);
        } else if (signalKind === "location") {
          sig = new LocationSignal(q, opts);
        } else {
          sig = signalFor(q, opts);
        }
        this.signals.set(q.id, sig);
      } catch (err) {
        if (err instanceof OpenWatchError) {
          throw err;
        }
        throw new OpenWatchError(
          err instanceof Error ? err.message : String(err),
          "invalid_config",
        );
      }
    }
  }

  getSignal(id: string): Signal | undefined {
    return this.signals.get(id);
  }

  get values(): Record<string, unknown> {
    return Object.fromEntries(
      Array.from(this.signals, ([name, signal]) => [name, signal.currentValue]),
    );
  }

  private readonly suppressed = new Set<string>();

  private hiddenEnd(event: SignalEvent): boolean {
    return (
      event instanceof StateEnded && this.suppressed.delete(JSON.stringify([event.name, event.id]))
    );
  }

  async processVerified(result: FrameResult, context: VerifierContext): Promise<SignalEvent[]> {
    const accepted: SignalEvent[] = [];
    for (const answer of result.answers ?? []) {
      const observation = answerToObservation(result.t, answer);
      for (let event of this.observe(observation, { gate: false })) {
        if (this.hiddenEnd(event)) continue;
        const signal = this.signals.get(event.name);
        if (signal && !signal.canDeliver(event.t)) continue;
        if (signal?.verifier && (event instanceof StateStarted || event instanceof EventFired)) {
          let verdict;
          try {
            verdict = await signal.verifier(event, context);
            if (typeof verdict?.passed !== "boolean")
              throw new TypeError("invalid verification result");
          } catch (err) {
            throw new OpenWatchError(
              "Verification failed for " + event.name + ": " + String(err),
              "verification_error",
            );
          }
          if (signal.requireVerification && !verdict.passed) {
            if (event instanceof StateStarted)
              this.suppressed.add(JSON.stringify([event.name, event.id]));
            continue;
          }
          event = withVerification(event, verdict);
        }
        if (signal && !signal.admit(event.t)) continue;
        this.timeline.addEvent(event);
        accepted.push(event);
      }
    }
    return accepted;
  }

  processObservation(obs: Observation, opts?: { gate?: boolean }): SignalEvent[] {
    if (this.signals.get(obs.name)?.verifier)
      throw new OpenWatchError(
        "use await processVerified(result, context) with verified signals",
        "invalid_config",
      );
    const events = this.observe(obs, opts);
    for (const event of events) this.timeline.addEvent(event);
    return events;
  }

  private observe(obs: Observation, opts?: { gate?: boolean }): SignalEvent[] {
    const applyGate = opts?.gate !== false;
    this.timeline.addObservation(obs);
    const signal = this.signals.get(obs.name);
    if (!signal) {
      return [];
    }
    const emitted: SignalEvent[] = [];
    for (const ev of signal.update(obs)) {
      if (applyGate && ev instanceof EventFired && !signal.admit(ev.t)) {
        continue;
      }
      emitted.push(ev);
    }
    return emitted;
  }

  processResult(result: FrameResult, opts?: { gate?: boolean }): SignalEvent[] {
    const emitted: SignalEvent[] = [];
    for (const ans of result.answers ?? []) {
      const obs = answerToObservation(result.t, ans);
      emitted.push(...this.processObservation(obs, opts));
    }
    return emitted;
  }

  finish(reason = "stream_ended"): SignalEvent[] {
    const emitted: SignalEvent[] = [];
    for (const signal of this.signals.values()) {
      for (const ev of signal.finish(reason)) {
        if (this.hiddenEnd(ev)) continue;
        this.timeline.addEvent(ev);
        emitted.push(ev);
      }
    }
    return emitted;
  }
}
