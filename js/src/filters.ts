import { EventFired, StateStarted, type SignalEvent } from "./events.js";
import { OpenWatchError } from "./error.js";
import { validateQuestion, type Question } from "./questions.js";
import { type VerifierContext } from "./signals/base.js";
import { observation, type Observation } from "./observations.js";
import { signalFor, StateSignal, type Signal } from "./signals/index.js";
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

const signalTypes = {
  yes_no: "state",
  choice: "state",
  moment: "event",
  count: "count",
  points: "location",
  boxes: "location",
} as const;

function answerToObservation(t: number, ans: Answer): Observation {
  const v = ans.value;
  const base = { t, name: ans.question, source: "span-03", conf: ans.confidence };
  if (v.points !== undefined) {
    const pt = v.points[0];
    return observation({
      ...base,
      kind: "points",
      value: v.points,
      where: pt ? { point: [pt.x, pt.y], box: null } : null,
    });
  }
  if (v.boxes !== undefined) {
    const box = v.boxes[0];
    return observation({
      ...base,
      kind: "boxes",
      value: v.boxes,
      where: box ? { point: null, box: [box.x0, box.y0, box.x1, box.y1] } : null,
    });
  }
  const kind =
    v.yes_no !== undefined
      ? "yes_no"
      : v.count !== undefined
        ? "count"
        : v.choice !== undefined
          ? "choice"
          : "moment";
  return observation({ ...base, kind, value: v[kind], fired: v.moment ?? null });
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
      const { signal, ...options } = filters?.[q.id] ?? {};
      try {
        if (this.signals.has(q.id)) throw new TypeError("duplicate question id " + q.id);
        const sig = signalFor(q, options);
        if (signal !== undefined && signal !== signalTypes[sig.kind]) {
          throw new TypeError("incompatible signal " + signal + " for " + sig.kind);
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

  async processVerified(result: FrameResult, context: VerifierContext): Promise<SignalEvent[]> {
    const accepted: SignalEvent[] = [];
    for (const answer of result.answers ?? []) {
      const observation = answerToObservation(result.t, answer);
      for (let event of this.observe(observation, { gate: false })) {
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
            continue;
          }
          if (
            signal instanceof StateSignal &&
            event instanceof StateStarted &&
            signal.kind === "choice" &&
            signal.requireVerification
          ) {
            for (const ended of signal.commitChoice(event)) {
              this.timeline.addEvent(ended);
              accepted.push(ended);
            }
          }
          event =
            event instanceof StateStarted
              ? new StateStarted({ ...event, verification: verdict })
              : new EventFired({ ...event, verification: verdict });
        }
        if (
          (event instanceof StateStarted || event instanceof EventFired) &&
          signal &&
          !signal.admit(event.t)
        )
          continue;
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
        this.timeline.addEvent(ev);
        emitted.push(ev);
      }
    }
    return emitted;
  }
}
