import { describe, expect, it } from "vitest";
import {
  AskVerifier,
  Category,
  Condition,
  Count,
  CountSignal,
  Event,
  EventFired,
  EventSignal,
  Location,
  LocationSignal,
  StateSignal,
  StateStarted,
  observation,
  signalFor,
  type AskResult,
  type VerifierContext,
} from "../../src/index.js";

const obs = (t: number, value: unknown, extra: Record<string, unknown> = {}) =>
  observation({
    t,
    name: "light",
    kind: "choice",
    value,
    source: "span-03-v14",
    conf: 0.9,
    ...extra,
  });

describe("selectors", () => {
  it("match by event class, watch name and predicate", () => {
    const light = new StateSignal(new Category("light", ["red", "green"], { name: "light" }), {
      debounce: 0,
    });
    const [started] = light.update(obs(0, "green"));
    expect(started).toBeInstanceOf(StateStarted);
    expect(light.started.matches(started!)).toBe(true);
    expect(light.became("green").matches(started!)).toBe(true);
    expect(light.became("red").matches(started!)).toBe(false);
    expect(light.ended.matches(started!)).toBe(false);
    const other = new StateSignal(new Category("light", ["red", "green"], { name: "other" }));
    expect(other.started.matches(started!)).toBe(false);
    const narrowed = light.started.where((e) => e.conf > 0.5).where((e) => e.t < 1);
    expect(narrowed.matches(started!)).toBe(true);
    expect(String(narrowed)).toBe("<StateStarted from 'light' (filtered)>");
  });

  it("exist for every kind", () => {
    expect(new EventSignal(new Event("x")).fired.kind).toBe(EventFired);
    expect(new CountSignal(new Count("x")).changed.name).toBe("x");
  });
});

describe("signalFor", () => {
  it("picks the default signal per watch type", () => {
    expect(signalFor(new Event("x"))).toBeInstanceOf(EventSignal);
    expect(signalFor(new Condition("x"), { debounce: 1 })).toBeInstanceOf(StateSignal);
    expect(signalFor(new Category("x", ["a", "b"]))).toBeInstanceOf(StateSignal);
    expect(signalFor(new Count("x"))).toBeInstanceOf(CountSignal);
    expect(signalFor(new Location("x"))).toBeInstanceOf(LocationSignal);
    expect(signalFor(new Location("x", { shape: "point" }))).toBeInstanceOf(LocationSignal);
  });

  it("rejects options the signal does not take", () => {
    expect(() => signalFor(new Event("x"), { hysteresis: [0.7, 0.3] })).toThrow(TypeError);
    expect(() => signalFor(new Event("x"), { hysteresis: [0.7, 0.3] })).toThrow(/hysteresis/);
  });

  it("reports options", () => {
    expect(new StateSignal(new Condition("x")).options()).toEqual({
      debounce: [0.6, 1.0],
      hysteresis: null,
      minConf: null,
      timeout: 3,
    });
    expect(String(new EventSignal(new Event("x", { name: "e" }), { throttle: 2 }))).toContain(
      "throttle=2",
    );
  });
});

describe("signal state", () => {
  it("resets but keeps counting ids", () => {
    const s = new StateSignal(new Condition("x", { name: "w" }), { debounce: 0 });
    s.update(obs(0, true));
    s.reset();
    expect([s.value, s.active, s.since, s.last]).toEqual([null, false, null, null]);
    const [again] = s.update(obs(0.2, true));
    expect((again as StateStarted).id).toBe("w-2");
  });

  it("throttle gate resets", () => {
    const s = new EventSignal(new Event("a fall", { name: "m" }), { throttle: 2 });
    expect([0.9, 1.1, 2.8, 3.4].map((t) => s.admit(t))).toEqual([true, false, false, true]);
    s.reset();
    expect(s.admit(3.5)).toBe(true);
  });
});

describe("verify", () => {
  const ctx = (value: unknown, conf = 0.9): VerifierContext => ({
    weight: "span-03-v14",
    ask: async () =>
      ({
        frame: 0,
        t: 0,
        answer: { type: "yes_no", value, conf },
        usage: {},
        timing: {},
      }) as unknown as AskResult,
  });
  const event = new StateStarted({
    t: 0,
    name: "w",
    source: "span-03-v14",
    id: "w-1",
    value: true,
    previous: null,
    confirmedT: 0,
    conf: 0.9,
  });

  it("asks a question and passes on yes", async () => {
    const s = new StateSignal(new Condition("x")).verify("is anyone hurt", { require: true });
    expect(s.requireVerification).toBe(true);
    expect(await s.verifier!(event, ctx(true))).toEqual({
      passed: true,
      source: "span-03-v14 ask",
      answer: true,
      conf: 0.9,
      detail: "is anyone hurt",
    });
    expect((await s.verifier!(event, ctx(false))).passed).toBe(false);
  });

  it("applies accept and minConf to question checks", async () => {
    const s = new StateSignal(new Condition("x")).verify("choice:who|visitor|staff", {
      accept: (a) => a.value === "visitor",
      minConf: 0.5,
    });
    expect((await s.verifier!(event, ctx("visitor"))).passed).toBe(true);
    expect((await s.verifier!(event, ctx("visitor", 0.4))).passed).toBe(false);
    expect((await s.verifier!(event, ctx("staff"))).passed).toBe(false);
  });

  it("takes custom verifiers", async () => {
    const fn = new StateSignal(new Condition("x")).verify(async () => ({
      passed: true,
      source: "llm",
    }));
    expect((await fn.verifier!(event, ctx(false))).source).toBe("llm");
    const obj = new StateSignal(new Condition("x")).verify(new AskVerifier("is it real"));
    expect((await obj.verifier!(event, ctx(true))).passed).toBe(true);
    expect(() =>
      new StateSignal(new Condition("x")).verify(async () => ({ passed: true, source: "x" }), {
        minConf: 0.5,
      }),
    ).toThrow(/question checks only/);
  });
});
