/**
 * The timeline: client-side memory of a session.
 *
 * The Span-03 server keeps only ~60 s of running memory and stores no answers,
 * so the timeline is the record of what a session saw. It is also what an agent
 * reads: {@link Timeline.toText} renders a compact, time-ordered log.
 */

import {
  CountChanged,
  EventFired,
  SignalEvent,
  StateEnded,
  StateStarted,
  type EventClass,
} from "./events.js";
import { formatG, repr } from "./internal/py.js";
import type { Observation } from "./observations.js";

export interface Segment {
  start: number;
  /** `null` while the state is still open. */
  end: number | null;
  value: unknown;
}

/** Observations and signal events in time order, trimmed to `maxSeconds` of video time. */
export class Timeline {
  private observations: Observation[] = [];
  private signalEvents: SignalEvent[] = [];

  constructor(readonly maxSeconds: number | null = 3600) {}

  get length(): number {
    return this.observations.length;
  }

  // Writing --------------------------------------------------------------------

  addObservation(observation: Observation): void {
    this.observations.push(observation);
    this.trim(observation.t);
  }

  addEvent(event: SignalEvent): void {
    this.signalEvents.push(event);
  }

  private trim(now: number): void {
    if (this.maxSeconds === null) return;
    const horizon = now - this.maxSeconds;
    let i = 0;
    while (i < this.observations.length && this.observations[i]!.t < horizon) i += 1;
    if (i) this.observations.splice(0, i);
    let j = 0;
    while (j < this.signalEvents.length && (this.signalEvents[j]!.t || 0) < horizon) j += 1;
    if (j) this.signalEvents.splice(0, j);
  }

  // Reading --------------------------------------------------------------------

  /** `[oldest t, newest t]` of the observations held. */
  get span(): [number, number] | null {
    if (!this.observations.length) return null;
    return [this.observations[0]!.t, this.observations.at(-1)!.t];
  }

  latest(name: string): Observation | null {
    for (let i = this.observations.length - 1; i >= 0; i -= 1) {
      if (this.observations[i]!.name === name) return this.observations[i]!;
    }
    return null;
  }

  window(start: number, end: number, name?: string): Observation[] {
    return this.observations.filter(
      (o) => start <= o.t && o.t <= end && (name === undefined || o.name === name),
    );
  }

  /** `[t, value, conf]` for one watch. */
  series(name: string): [t: number, value: unknown, conf: number | null][] {
    return this.observations.filter((o) => o.name === name).map((o) => [o.t, o.value, o.conf]);
  }

  events<E extends SignalEvent = SignalEvent>(
    opts: { kind?: EventClass<E>; name?: string; since?: number } = {},
  ): E[] {
    const kind = opts.kind ?? (SignalEvent as unknown as EventClass<E>);
    return this.signalEvents.filter(
      (e): e is E =>
        e instanceof kind &&
        (opts.name === undefined || e.name === opts.name) &&
        (opts.since === undefined || (e.t || 0) >= opts.since),
    );
  }

  /** State segments for a condition or category watch, oldest first. */
  segments(name: string): Segment[] {
    const open = new Map<string, { start: number; value: unknown }>();
    const out: Segment[] = [];
    for (const event of this.signalEvents) {
      if (event.name !== name) continue;
      if (event instanceof StateStarted) {
        open.set(event.id, { start: event.t || 0, value: event.value });
      } else if (event instanceof StateEnded) {
        open.delete(event.id);
        out.push({ start: event.startT, end: event.t, value: event.value });
      }
    }
    for (const { start, value } of open.values()) out.push({ start, end: null, value });
    return out.sort((a, b) => a.start - b.start);
  }

  /** A compact log of what happened, oldest first, for people and LLMs. */
  toText(opts: { since?: number; maxLines?: number } = {}): string {
    const maxLines = opts.maxLines ?? 60;
    const lines: [number, string][] = [];
    const events = this.events(opts.since === undefined ? {} : { since: opts.since });
    for (const event of events) {
      const t = event.t || 0;
      const at = `t=${t.toFixed(1)}s`;
      if (event instanceof EventFired) {
        lines.push([t, `${at}  ${event.name} happened (conf ${event.conf.toFixed(2)})`]);
      } else if (event instanceof StateStarted) {
        const label = event.value === true ? "began" : `became ${repr(event.value)}`;
        lines.push([t, `${at}  ${event.name} ${label}`]);
      } else if (event instanceof StateEnded) {
        lines.push([
          t,
          `${at}  ${event.name} ended after ${event.duration.toFixed(1)}s (${event.reason})`,
        ]);
      } else if (event instanceof CountChanged) {
        lines.push([t, `${at}  ${event.name} = ${formatG(event.value)}`]);
      }
    }
    if (!lines.length) return "(nothing has happened yet)";
    lines.sort((a, b) => a[0] - b[0]);
    let text = lines.map(([, line]) => line);
    if (text.length > maxLines) {
      text = [`... ${text.length - maxLines} earlier lines omitted`, ...text.slice(-maxLines)];
    }
    return text.join("\n");
  }
}
