import { describe, expect, it } from "vitest";
import {
  AskVerifier,
  CountChanged,
  CountSignal,
  EventFired,
  EventSignal,
  FilterEngine,
  LocationSignal,
  StateSignal,
  StateStarted,
  observation,
  signalFor,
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
    const light = new StateSignal(
      { id: "light", text: "light", type: { choice: ["red", "green"] } },
      {
        debounce: 0,
      },
    );
    const [started] = light.update(obs(0, "green"));
    expect(started).toBeInstanceOf(StateStarted);
    expect(light.started.matches(started!)).toBe(true);
    expect(light.became("green").matches(started!)).toBe(true);
    expect(light.became("red").matches(started!)).toBe(false);
    expect(light.ended.matches(started!)).toBe(false);
    const other = new StateSignal({
      id: "other",
      text: "light",
      type: { choice: ["red", "green"] },
    });
    expect(other.started.matches(started!)).toBe(false);
    const narrowed = light.started.where((e) => e.conf > 0.5).where((e) => e.t < 1);
    expect(narrowed.matches(started!)).toBe(true);
    expect(String(narrowed)).toBe("<StateStarted from 'light' (filtered)>");
  });

  it("exist for every kind", () => {
    expect(new EventSignal({ id: "x", text: "x", type: "moment" }).fired.kind).toBe(EventFired);
    expect(new CountSignal({ id: "x", text: "x", type: "count" }).changed.name).toBe("x");
  });
});

describe("signalFor", () => {
  it("picks the default signal per watch type", () => {
    expect(signalFor({ id: "x", text: "x", type: "moment" })).toBeInstanceOf(EventSignal);
    expect(signalFor({ id: "x", text: "x", type: "yes_no" }, { debounce: 1 })).toBeInstanceOf(
      StateSignal,
    );
    expect(signalFor({ id: "x", text: "x", type: { choice: ["a", "b"] } })).toBeInstanceOf(
      StateSignal,
    );
    expect(signalFor({ id: "x", text: "x", type: "count" })).toBeInstanceOf(CountSignal);
    expect(signalFor({ id: "x", text: "x", type: { boxes: { heatmap: false } } })).toBeInstanceOf(
      LocationSignal,
    );
    expect(signalFor({ id: "x", text: "x", type: { points: { heatmap: false } } })).toBeInstanceOf(
      LocationSignal,
    );
  });

  it("rejects options the signal does not take", () => {
    expect(() =>
      signalFor({ id: "x", text: "x", type: "moment" }, { hysteresis: [0.7, 0.3] }),
    ).toThrow(TypeError);
    expect(() =>
      signalFor({ id: "x", text: "x", type: "moment" }, { hysteresis: [0.7, 0.3] }),
    ).toThrow(/hysteresis/);
  });

  it("reports options", () => {
    expect(new StateSignal({ id: "x", text: "x", type: "yes_no" }).options()).toEqual({
      debounce: [0.6, 1.0],
      hysteresis: null,
      minConf: null,
      timeout: 3,
    });
    expect(
      String(new EventSignal({ id: "e", text: "x", type: "moment" }, { throttle: 2 })),
    ).toContain("throttle=2");
  });
});

describe("signal state", () => {
  it("resets but keeps counting ids", () => {
    const s = new StateSignal({ id: "w", text: "x", type: "yes_no" }, { debounce: 0 });
    s.update(obs(0, true));
    s.reset();
    expect([s.value, s.active, s.since, s.last]).toEqual([null, false, null, null]);
    const [again] = s.update(obs(0.2, true));
    expect((again as StateStarted).id).toBe("w-2");
  });

  it("throttle gate resets", () => {
    const s = new EventSignal({ id: "m", text: "a fall", type: "moment" }, { throttle: 2 });
    expect([0.9, 1.1, 2.8, 3.4].map((t) => s.admit(t))).toEqual([true, false, false, true]);
    s.reset();
    expect(s.admit(3.5)).toBe(true);
  });
});

describe("verify", () => {
  const ctx = (value: string | boolean, conf = 0.9): VerifierContext => ({
    weight: "span-03-v14",
    ask: async (question) => ({
      question: question.id,
      value: typeof value === "string" ? { choice: value } : { yes_no: value },
      confidence: conf,
    }),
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
    const s = new StateSignal({ id: "x", text: "x", type: "yes_no" }).verify(
      { id: "check", type: "yes_no", text: "is anyone hurt" },
      { require: true },
    );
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

  it("rejects invalid verifier thresholds", () => {
    for (const minConf of [-0.1, 1.1, NaN, Infinity]) {
      expect(
        () => new AskVerifier({ id: "check", text: "is it real", type: "yes_no" }, { minConf }),
      ).toThrow(/minConf/);
    }
  });

  it("rejects invalid verifier confidence", async () => {
    const verifier = new AskVerifier(
      { id: "check", text: "is it real", type: "yes_no" },
      { minConf: 0.7 },
    );
    await expect(verifier.verify(event, ctx(true, NaN))).rejects.toThrow(/confidence/);
  });

  it("applies accept and minConf to question checks", async () => {
    const s = new StateSignal({ id: "x", text: "x", type: "yes_no" }).verify(
      { id: "check", text: "who", type: { choice: ["visitor", "staff"] } },
      {
        accept: (a) => a.value.choice === "visitor",
        minConf: 0.5,
      },
    );
    expect((await s.verifier!(event, ctx("visitor"))).passed).toBe(true);
    expect((await s.verifier!(event, ctx("visitor", 0.4))).passed).toBe(false);
    expect((await s.verifier!(event, ctx("staff"))).passed).toBe(false);
  });

  it("takes custom verifiers", async () => {
    const fn = new StateSignal({ id: "x", text: "x", type: "yes_no" }).verify(async () => ({
      passed: true,
      source: "llm",
    }));
    expect((await fn.verifier!(event, ctx(false))).source).toBe("llm");
    const obj = new StateSignal({ id: "x", text: "x", type: "yes_no" }).verify(
      new AskVerifier({ id: "check", type: "yes_no", text: "is it real" }),
    );
    expect((await obj.verifier!(event, ctx(true))).passed).toBe(true);
    expect(() =>
      new StateSignal({ id: "x", text: "x", type: "yes_no" }).verify(
        async () => ({ passed: true, source: "x" }),
        {
          minConf: 0.5,
        },
      ),
    ).toThrow(/question checks only/);
  });
});

it("preserves count digits in timeline labels", () => {
  for (const value of [1234567, 1.23456789]) {
    const event = new CountChanged({ name: "crowd", value, previous: null, t: 0, source: "test" });
    expect(event.format()).toBe("crowd = " + value);
  }
});

it("keeps the median of large finite counts finite", () => {
  const s = new CountSignal({ id: "n", text: "people?", type: "count" });
  s.update(obs(0, 1e308, { kind: "count", name: "n" }));
  s.update(obs(1, 1.5e308, { kind: "count", name: "n" }));
  expect(s.value).toBe(1.25e308);
});

it("retains the active segment after the start event expires", () => {
  const f = new FilterEngine([{ id: "door", text: "open?", type: "yes_no" }], {
    door: { debounce: 0, timeout: 7200 },
  });
  const feed = (t: number) =>
    f.processResult({
      type: "result",
      seq: t,
      t,
      answers: [{ question: "door", value: { yes_no: true }, confidence: 1 }],
    });
  feed(0);
  feed(3601);
  expect(f.timeline.events()).toEqual([]);
  expect(f.timeline.segments("door")).toEqual([{ start: 0, end: null, value: true }]);
  f.finish();
  expect(f.timeline.segments("door")).toEqual([{ start: 0, end: 3601, value: true }]);
  feed(7202);
  expect(f.timeline.segments("door")).toEqual([{ start: 7202, end: null, value: true }]);
  f.getSignal("door")!.reset();
  expect(f.timeline.segments("door")).toEqual([]);
  feed(7203);
  f.getSignal("door")!.finish();
  expect(f.timeline.segments("door")).toEqual([]);
  f.finish();
  expect(f.timeline.segments("door")).toEqual([]);
});

it("limits timeline text even when the event budget is zero", () => {
  const { timeline } = new FilterEngine([{ id: "door", text: "open?", type: "moment" }]);
  for (const t of [0, 1]) {
    timeline.addEvent(new EventFired({ t, name: "door", source: "test", conf: 1 }));
  }
  expect(timeline.toText({ maxLines: 0 })).toBe("... 2 earlier lines omitted");
  expect(timeline.toText({ maxLines: 1 }).split("\n")).toEqual([
    "... 1 earlier lines omitted",
    timeline.toText().split("\n").at(-1),
  ]);
  for (let t = 2; t < 65; t++) {
    timeline.addEvent(new EventFired({ t, name: "door", source: "test", conf: 1 }));
  }
  expect(timeline.toText({ since: NaN })).toBe(timeline.toText());
  expect(timeline.toText({ maxLines: NaN })).toBe(timeline.toText());
  expect(timeline.toText()).toContain("5 earlier lines omitted");
});

it("keeps the submitted choice options when the caller reuses the array", () => {
  const choice = ["on", "off"];
  const engine = new FilterEngine([{ id: "lamp", text: "On?", type: { choice } }]);
  choice[0] = "other";
  expect(engine.getSignal("lamp")?.question.type).toEqual({ choice: ["on", "off"] });
});

it.each(["points", "boxes"] as const)(
  "isolates %s from submitted and returned coordinates",
  (kind) => {
    const type = kind === "points" ? { points: { heatmap: false } } : { boxes: { heatmap: false } };
    const engine = new FilterEngine([{ id: "p", text: "Where?", type }]);
    const row =
      kind === "points"
        ? { x: 0.1, y: 0.2, score: 0.7 }
        : { x0: 0, y0: 0, x1: 0.2, y1: 0.4, score: 0.7 };
    const expected = [{ ...row }];
    const value = row.x !== undefined ? { points: [row] } : { boxes: [row] };
    engine.processResult({
      type: "result",
      seq: 0,
      t: 0,
      answers: [{ question: "p", value, confidence: 1 }],
    });
    row.score = 0;
    expect(engine.values.p).toEqual(expected);
    const snapshot = engine.values.p as { score: number }[];
    snapshot[0]!.score = 0.2;
    snapshot.length = 0;
    const signal = engine.getSignal("p") as LocationSignal;
    const point = signal.point!;
    point[0] = 0.9;
    const box = signal.box;
    if (box) box[0] = 0.7;
    expect(signal.point).toEqual([0.1, 0.2]);
    expect(engine.values.p).toEqual(expected);
    expect(engine.timeline.latest("p")!.value).toEqual(expected);
  },
);

it("keeps locations submitted through processObservation independent of the caller", () => {
  const engine = new FilterEngine([
    { id: "p", text: "Where?", type: { points: { heatmap: false } } },
  ]);
  const points = [{ x: 0.1, y: 0.2 }];
  const sample = obs(0, points, {
    name: "p",
    kind: "points",
    where: { point: [0.1, 0.2], box: null },
  });
  engine.processObservation(sample);
  points[0]!.x = 1;
  sample.where!.point![0] = 1;
  sample.t = 5;
  expect(engine.values.p).toEqual([{ x: 0.1, y: 0.2 }]);
  expect(engine.timeline.latest("p")).toMatchObject({ t: 0, where: { point: [0.1, 0.2] } });
});
