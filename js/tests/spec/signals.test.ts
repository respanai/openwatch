import type { Where } from "../../src/client/types.js";
/**
 * Shared signal conformance cases (`spec/signals/*.json`).
 *
 * Auto-discovers all JSON files in `spec/signals/` and runs every case through:
 * 1. The v2 `signals` classes (`EventSignal`, `StateSignal`, `CountSignal`, `LocationSignal`), AND
 * 2. The v2 `FilterEngine` (question mapping, option normalization, signal evaluation).
 */

import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  CountChanged,
  CountSignal,
  EventFired,
  EventSignal,
  FilterEngine,
  LocationSignal,
  StateEnded,
  StateSignal,
  StateStarted,
  type Signal,
  type SignalEvent,
  type Question,
} from "../../src/index.js";
import { observation } from "../../src/observations.js";

const SPEC_DIR = join(import.meta.dirname, "../../../spec/signals");
const TOLERANCE = 1e-6;

type Json = Record<string, unknown>;

interface Case {
  description: string;
  signal: "event" | "state" | "count" | "location";
  watch: { name: string; text: string; type: string; options?: string[] };
  options?: Json;
  defaults?: Json;
  observations?: Json[];
  finish?: string[];
  gate?: boolean;
  raises?: boolean;
  expected?: { events: Json[]; final: Json };
}

const SIGNALS = {
  event: EventSignal,
  state: StateSignal,
  count: CountSignal,
  location: LocationSignal,
} as const;

const camel = (key: string) => key.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());

const FIELDS: [new (...args: never[]) => SignalEvent, string, string[]][] = [
  [EventFired, "event_fired", ["t", "name", "source", "conf", "where"]],
  [
    StateStarted,
    "state_started",
    ["t", "name", "source", "id", "value", "previous", "confirmed_t", "conf"],
  ],
  [
    StateEnded,
    "state_ended",
    ["t", "name", "source", "id", "value", "start_t", "peak_conf", "reason", "duration"],
  ],
  [CountChanged, "count_changed", ["t", "name", "source", "value", "previous"]],
];

const FINAL: Record<Case["signal"], string[]> = {
  event: ["count", "last_fired"],
  state: ["value", "active", "since"],
  count: ["value"],
  location: ["box", "point"],
};

function eventDict(event: SignalEvent): Json {
  const entry = FIELDS.find(([cls]) => event instanceof cls);
  if (!entry) throw new Error(`unexpected event ${event.type}`);
  const [, type, fields] = entry;
  const record = event as unknown as Json;
  return { type, ...Object.fromEntries(fields.map((f) => [f, plain(record[camel(f)])])) };
}

function plain(value: unknown): unknown {
  if (value && typeof value === "object" && !Array.isArray(value)) {
    const where = value as { point?: unknown; box?: unknown };
    return { point: where.point ?? null, box: where.box ?? null };
  }
  return value ?? null;
}

function watchToQuestion(w: Case["watch"]): Question {
  if (w.type === "yes_no") return { id: w.name, text: w.text, type: "yes_no" };
  if (w.type === "number") return { id: w.name, text: w.text, type: "count" };
  if (w.type === "moment") return { id: w.name, text: w.text, type: "moment" };
  if (w.type === "choice") {
    return { id: w.name, text: w.text, type: { choice: [...(w.options ?? [])] } };
  }
  if (w.type === "point") return { id: w.name, text: w.text, type: { points: { heatmap: false } } };
  return { id: w.name, text: w.text, type: { boxes: { heatmap: false } } };
}

function runV2Case(c: Case): { events: Json[]; final: Json } {
  const question = watchToQuestion(c.watch);
  const options = Object.fromEntries(
    Object.entries(c.options ?? {}).map(([k, v]) => [camel(k), v]),
  );
  const cls = SIGNALS[c.signal] as new (watch: unknown, opts: Json) => Signal;
  const signal = new cls(question, options);
  const events: SignalEvent[] = [];
  for (const raw of c.observations ?? []) {
    const o = { ...c.defaults, ...raw };
    events.push(
      ...signal.update(
        observation({
          t: o.t as number,
          name: question.id,
          kind: signal.kind,
          value: o.value ?? null,
          source: (o.source as string | undefined) ?? "span-03-v14",
          conf: (o.conf as number | undefined) ?? null,
          where: o.where ? { box: null, point: null, ...(o.where as Partial<Where>) } : null,
          probs: (o.probs as Record<string, number> | undefined) ?? {},
          fired: (o.fired as boolean | null | undefined) ?? null,
          meta: o.onset != null ? { onset: o.onset } : {},
        }),
      ),
    );
  }
  for (const reason of c.finish ?? []) events.push(...signal.finish(reason));
  let delivered = events;
  if (c.gate) {
    const gate = signal as EventSignal;
    delivered = events.filter((e) => !(e instanceof EventFired) || gate.admit(e.t));
  }
  const record = signal as unknown as Json;
  const final = Object.fromEntries(FINAL[c.signal].map((f) => [f, plain(record[camel(f)])]));
  return { events: delivered.map(eventDict), final };
}

function runFilterEngineCase(c: Case): { events: Json[]; final: Json } {
  const q = watchToQuestion(c.watch);
  const engine = new FilterEngine([q], {
    [q.id]: {
      ...(c.options ?? {}),
      signal: c.signal,
    },
  });
  const signal = engine.getSignal(q.id)!;
  const events: SignalEvent[] = [];
  for (const raw of c.observations ?? []) {
    const o = { ...c.defaults, ...raw };
    events.push(
      ...engine.processObservation(
        observation({
          t: o.t as number,
          name: q.id,
          kind: signal.kind,
          value: o.value ?? null,
          source: (o.source as string | undefined) ?? "span-03-v14",
          conf: (o.conf as number | undefined) ?? null,
          where: o.where ? { box: null, point: null, ...(o.where as Partial<Where>) } : null,
          probs: (o.probs as Record<string, number> | undefined) ?? {},
          fired: (o.fired as boolean | null | undefined) ?? null,
          meta: o.onset != null ? { onset: o.onset } : {},
        }),
        { gate: Boolean(c.gate) },
      ),
    );
  }
  for (const reason of c.finish ?? []) {
    events.push(...engine.finish(reason));
  }
  const record = signal as unknown as Json;
  const final = Object.fromEntries(FINAL[c.signal].map((f) => [f, plain(record[camel(f)])]));
  return { events: events.map(eventDict), final };
}

function same(actual: unknown, expected: unknown): boolean {
  if (typeof expected === "number") {
    return typeof actual === "number" && Math.abs(actual - expected) <= TOLERANCE;
  }
  if (Array.isArray(expected)) {
    return (
      Array.isArray(actual) &&
      actual.length === expected.length &&
      expected.every((e, i) => same(actual[i], e))
    );
  }
  if (expected && typeof expected === "object") {
    if (!actual || typeof actual !== "object" || Array.isArray(actual)) return false;
    const a = actual as Json;
    const e = expected as Json;
    const keys = Object.keys(e).sort();
    return (
      JSON.stringify(Object.keys(a).sort()) === JSON.stringify(keys) &&
      keys.every((k) => same(a[k], e[k]))
    );
  }
  return actual === expected;
}

const files = readdirSync(SPEC_DIR)
  .filter((f) => f.endsWith(".json"))
  .sort();

it("auto-discovers all spec/signals/*.json files without pinning", () => {
  expect(files.length).toBeGreaterThanOrEqual(4);
});

for (const file of files) {
  const { cases } = JSON.parse(readFileSync(join(SPEC_DIR, file), "utf8")) as { cases: Case[] };
  describe(`v2 signals: ${file}`, () => {
    for (const c of cases) {
      it(c.description, () => {
        if (c.raises) {
          expect(() => runV2Case(c)).toThrow();
          return;
        }
        const actual = runV2Case(c);
        if (!same(actual.events, c.expected!.events)) {
          expect(actual.events).toEqual(c.expected!.events);
        }
        if (!same(actual.final, c.expected!.final)) {
          expect(actual.final).toEqual(c.expected!.final);
        }
      });
    }
  });

  describe(`v2 FilterEngine (S3): ${file}`, () => {
    for (const c of cases) {
      it(c.description, () => {
        if (c.raises) {
          expect(() => runFilterEngineCase(c)).toThrow();
          return;
        }
        const actual = runFilterEngineCase(c);
        if (!same(actual.events, c.expected!.events)) {
          expect(actual.events).toEqual(c.expected!.events);
        }
        if (!same(actual.final, c.expected!.final)) {
          expect(actual.final).toEqual(c.expected!.final);
        }
      });
    }
  });
}
