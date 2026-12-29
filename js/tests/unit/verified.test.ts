import { afterEach, expect, it, vi } from "vitest";
import {
  FilterEngine,
  OpenWatch,
  StateStarted,
  StateEnded,
  type AnswerValue,
  type FrameResult,
  type SignalEvent,
  type VerifierContext,
} from "../../src/index.js";
import { parseServerMessage, validateAndParseAnswer } from "@respan/respan/dist/span03/protocol.js";
import { BoundedQueue } from "@respan/respan/dist/span03/queue.js";

const context = {
  weight: "test",
  ask: async () => {
    throw new Error("no provider");
  },
};
function engine(kind: "moment" | "yes_no") {
  return new FilterEngine(
    [{ id: "door", type: kind, text: "Open?" }],
    kind === "moment" ? {} : { door: { debounce: 0 } },
  );
}
function result(kind: "moment" | "yes_no", active = true, t = 1): FrameResult {
  return {
    type: "result",
    seq: t,
    t,
    answers: [
      {
        question: "door",
        value: kind === "moment" ? { moment: active } : { yes_no: active },
        confidence: 0.99,
      },
    ],
  };
}
it.each(["moment", "yes_no"] as const)("suppresses rejected %s lifecycles", async (kind) => {
  const filters = engine(kind);
  const check = vi.fn(async () => ({ passed: false, source: "check" }));
  filters.getSignal("door")!.verify(check, { require: true });
  expect(await filters.processVerified(result(kind), context)).toEqual([]);
  expect(filters.values["door"]).toBeNull();
  expect(check).toHaveBeenCalledOnce();
  expect(await filters.processVerified(result(kind, false, 2), context)).toEqual([]);
  expect(filters.finish()).toEqual([]);
  expect(filters.timeline.events()).toEqual([]);
});
it("ignores ambiguous offline answers before updating a signal or its timeline", async () => {
  const filters = engine("moment");
  const frame = result("moment");
  Object.assign(frame.answers![0]!.value, { count: 2 });
  expect(filters.processResult(frame)).toEqual([]);
  expect(await filters.processVerified(frame, context)).toEqual([]);
  expect(filters.values["door"]).toBeNull();
  expect(filters.timeline.events()).toEqual([]);
  expect(filters.processResult(result("moment", true, 2))).toHaveLength(1);
});

it("keeps the question and prioritizes kind mismatches in live diagnostics", () => {
  const kinds = new Map([["door", "moment" as const]]);
  const parse = (value: unknown) => validateAndParseAnswer({ question: "door", value }, kinds);
  expect(() => parse({ moment: "false" })).toThrow(
    "malformed server answer for 'door': moment must be boolean",
  );
  expect(() => parse({ count: "x" })).toThrow(
    "malformed server answer for 'door': expected 'moment' value, got 'count'",
  );
});

it("accepts optional undefined siblings on typed answers", () => {
  const filters = engine("moment");
  const frame = result("moment");
  frame.answers![0]!.value = { moment: true, count: undefined };
  expect(filters.processResult(frame)).toHaveLength(1);
  expect(filters.timeline.length).toBe(1);
});

it.each([
  ["moment", "false"],
  ["yes_no", 1],
  ["count", Number.NaN],
  ["points", null],
  ["points", [{ x: 0.1, y: 0.2, score: "0.9" }]],
  ["boxes", [{ x0: 0, y0: 0, x1: 1, y1: 1, score: Number.NaN }]],
  ["points", [{ x: 0, y: Infinity }]],
  ["boxes", [{ x0: 1, y0: 0 }]],
] as const)("ignores malformed offline %s payloads", async (kind, payload) => {
  const type =
    kind === "points"
      ? { points: { heatmap: false } }
      : kind === "boxes"
        ? { boxes: { heatmap: false } }
        : kind;
  const filters = new FilterEngine([{ id: "door", text: "Open?", type }]);
  const frame = result("moment");
  Object.assign(frame.answers![0]!, { value: { [kind]: payload } });
  expect(filters.processResult(frame)).toEqual([]);
  expect(await filters.processVerified(frame, context)).toEqual([]);
  expect(filters.timeline.length).toBe(0);
});

it("attaches an optional verdict before publication", async () => {
  const filters = engine("yes_no");
  const verdict = { passed: false, source: "check" };
  filters.getSignal("door")!.verify(async () => verdict);
  const events = await filters.processVerified(result("yes_no"), context);
  expect(events[0]).toBeInstanceOf(StateStarted);
  expect(events[0]!.verification).toStrictEqual(verdict);
  expect(filters.timeline.events()).toEqual(events);
  expect(filters.finish()).toHaveLength(1);
});
it("propagates verification errors", async () => {
  const filters = engine("yes_no");
  filters
    .getSignal("door")!
    .verify({ id: "check", type: "yes_no", text: "Still open?" }, { require: true });
  await expect(filters.processVerified(result("yes_no"), context)).rejects.toMatchObject({
    code: "verification_error",
  });
  expect(filters.timeline.events()).toEqual([]);
});
it("keeps pending ends when full and appends final ends on close", async () => {
  const filters = engine("yes_no");
  const [start] = filters.processResult(result("yes_no"));
  const [end] = filters.finish();
  const queue = new BoundedQueue<SignalEvent>(2, (e) => e instanceof StateEnded);
  queue.push(end!);
  queue.push(start!);
  queue.push(start!);
  queue.close(null, [end!]);
  expect(await queue.receive()).toBe(end);
  expect(await queue.receive()).toBe(start);
  expect(await queue.receive()).toBe(end);
  expect(await queue.receive()).toBeNull();
});
it("rotates live state endings without interrupting the result stream", async () => {
  const queue = new BoundedQueue<{ id: number }>(2, () => true);
  for (const id of [1, 2, 3]) expect(queue.push({ id })).toBe(true);
  queue.close(null, [{ id: 4 }]);
  for (const id of [2, 3, 4]) expect(await queue.receive(0)).toEqual({ id });
  expect(await queue.receive(0)).toBeNull();
});

it("removes expired readers and wakes all remaining readers on close", async () => {
  const queue = new BoundedQueue<Error>(1);
  await expect(queue.receive(1)).rejects.toMatchObject({ code: "timeout" });
  const first = queue.receive(),
    second = queue.receive(),
    third = queue.receive();
  const item = new Error("item"),
    terminal = new Error("closed");
  queue.push(item);
  queue.close(terminal);
  await expect(first).resolves.toBe(item);
  await expect(second).rejects.toBe(terminal);
  await expect(third).rejects.toBe(terminal);
  await expect(queue.receive(0)).rejects.toBe(terminal);
});
afterEach(() => {
  vi.unstubAllEnvs();
  vi.unstubAllGlobals();
});
it("prefers explicit credentials, then RESPAN_API_KEY", async () => {
  vi.stubEnv("RESPAN_API_KEY", " test-env ");
  vi.stubEnv("OPENWATCH_API_KEY", "other");
  const auth: (string | null)[] = [];
  vi.stubGlobal("fetch", async (_url: string, init: RequestInit) => {
    auth.push(new Headers(init.headers).get("authorization"));
    return Response.json({});
  });
  await new OpenWatch().getStream("s");
  await new OpenWatch({ apiKey: "provided" }).getStream("s");
  expect(auth).toEqual(["Bearer test-env", "Bearer provided"]);
});

it.each([true, false])("throttles delivered moments only (require=%s)", async (require) => {
  const filters = new FilterEngine([{ id: "door", text: "Open?", type: "moment" }], {
    door: { throttle: 5 },
  });
  const calls: number[] = [];
  filters.getSignal("door")!.verify(
    async (event) => {
      calls.push(event.t);
      return { passed: event.t > 1, source: "test" };
    },
    { require },
  );
  for (const t of [1, 2, 3, 4, 7]) {
    await filters.processVerified(result("moment", Boolean(t % 2), t), context);
  }
  expect(calls).toEqual(require ? [1, 3] : [1, 7]);
  if (require) expect(filters.values["door"]).toBe(3);
  expect(filters.timeline.events().map((e) => e.t)).toEqual(require ? [3] : [1, 7]);
});

it("rejects onset verification on count signals", () => {
  const filters = new FilterEngine([{ id: "people", type: "count", text: "How many?" }]);
  expect(() =>
    filters.getSignal("people")!.verify({ id: "check", type: "yes_no", text: "Open?" }),
  ).toThrow("state or moment");
});

it("keeps off debounce after a required verification rejects an onset", async () => {
  const filters = new FilterEngine([{ id: "door", type: "yes_no", text: "Open?" }]);
  const calls: number[] = [];
  filters.getSignal("door")!.verify(
    async (event) => {
      calls.push(event.t);
      return { passed: false, source: "check" };
    },
    { require: true },
  );
  for (let tick = 0; tick < 130; tick++) {
    const active = tick < 100 ? tick % 10 !== 9 : tick >= 115;
    const frame = { ...result("yes_no", active, tick), t: tick / 10 };
    expect(await filters.processVerified(frame, context)).toEqual([]);
    if (tick < 100) expect(filters.values["door"]).toBeNull();
  }
  expect(calls).toEqual([0, 11.5]);
  expect(filters.timeline.events()).toEqual([]);
});

it("keeps the admitted choice if verification rejects the replacement", async () => {
  const f = new FilterEngine(
    [{ id: "light", text: "color?", type: { choice: ["green", "red"] } }],
    { light: { debounce: 0 } },
  );
  f.getSignal("light")!.verify(
    async (event) => ({
      passed: event instanceof StateStarted && event.value === "green",
      source: "local",
    }),
    { require: true },
  );
  for (const [t, choice] of ["green", "red", "red"].entries()) {
    const events = await f.processVerified(
      {
        ...result("yes_no"),
        t,
        answers: [{ question: "light", value: { choice }, confidence: 1, heatmap: null }],
      },
      context,
    );
    expect(events).toHaveLength(t === 0 ? 1 : 0);
    expect(f.values.light).toBe("green");
  }
  expect(f.finish()).toHaveLength(1);
  expect(f.values.light).toBeNull();
});

it("keeps a confirmed no during rejection and rearms only after sustained absence", async () => {
  const f = new FilterEngine([{ id: "door", type: "yes_no", text: "Open?" }], {
    door: { debounce: [0, 1] },
  });
  let calls = 0;
  f.getSignal("door")!.verify(async () => ({ passed: ++calls > 1, source: "local" }), {
    require: true,
  });
  for (const [t, value] of [
    [0, false],
    [1, true],
    [1.1, false],
    [1.2, true],
    [2, false],
    [3, false],
  ] as const) {
    expect(await f.processVerified(result("yes_no", value, t), context)).toEqual([]);
    expect(f.values.door).toBe(false);
  }
  expect(await f.processVerified(result("yes_no", true, 4), context)).toHaveLength(1);
  expect(calls).toBe(2);
});

it.each([
  [true, true],
  [true, false],
  [false, true],
  [false, false],
])("discards late verification after finish (throws=%s, required=%s)", async (throws, required) => {
  const f = engine("yes_no");
  let release!: () => void;
  const check = new Promise<void>((resolve) => {
    release = resolve;
  });
  f.getSignal("door")!.verify(
    async () => {
      await check;
      if (throws) throw new Error("late rejection");
      return { passed: true, source: "local" };
    },
    { require: required },
  );
  const pending = f.processVerified(result("yes_no"), context);
  expect(f.finish()).toEqual([]);
  release();
  expect(await pending).toEqual([]);
  expect(f.values.door).toBeNull();
  expect(f.timeline.events()).toEqual([]);
});

it("reports lost results once and drains the remaining items before failure", async () => {
  const q = new BoundedQueue<{ id: number }>(2);
  for (let id = 0; id < 4; id++) q.push({ id });
  const failure = new Error("failed");
  q.close(failure);
  await expect(q.receive(0)).rejects.toMatchObject({ code: "result_overflow" });
  expect(await q.receive(0)).toEqual({ id: 2 });
  expect(await q.receive(0)).toEqual({ id: 3 });
  await expect(q.receive(0)).rejects.toBe(failure);
});

it("avoids overflow on unbounded and invalid read timeouts", async () => {
  const q = new BoundedQueue<{ id: number }>(1);
  for (const ms of [-1, NaN, 2 ** 31]) await expect(q.receive(ms)).rejects.toThrow(RangeError);
  const pending = q.receive(Infinity);
  await new Promise((resolve) => setTimeout(resolve, 5));
  q.push({ id: 1 });
  expect(await pending).toEqual({ id: 1 });
});

it("retries an interrupted state verification", async () => {
  const f = engine("yes_no");
  const verify = vi.fn(async () => ({ passed: true, source: "local" }));
  verify.mockRejectedValueOnce(new Error("verifier unavailable"));
  f.getSignal("door")!.verify(verify, { require: true });
  await expect(f.processVerified(result("yes_no"), context)).rejects.toMatchObject({
    code: "verification_error",
  });
  const events = await f.processVerified(result("yes_no", true, 2), context);
  expect(verify).toHaveBeenCalledTimes(2);
  expect(events).toHaveLength(1);
  expect(events[0]?.t).toBe(2);
  expect(f.timeline.events()).toEqual(events);
});

it.each([true, false])("discards superseded state verification (reset=%s)", async (reset) => {
  const f = engine("yes_no");
  let release!: () => void;
  const check = new Promise<void>((resolve) => {
    release = resolve;
  });
  const signal = f.getSignal("door")!.verify(
    async (event) => {
      if (event.t === 1) await check;
      return { passed: true, source: "local" };
    },
    { require: true },
  );
  const pending = f.processVerified(result("yes_no"), context);
  if (reset) signal.reset();
  else await f.processVerified(result("yes_no", false, 2), context);
  const newer = await f.processVerified(result("yes_no", true, 3), context);
  release();
  expect(await pending).toEqual([]);
  expect(newer).toHaveLength(1);
  expect(f.timeline.events()).toEqual(newer);
});

it.each(["yes_no", "moment"] as const)("discards late %s checks after reset", async (kind) => {
  for (const failure of [true, false]) {
    const f = engine(kind);
    const signal = f.getSignal("door")!.verify(
      async () => {
        await Promise.resolve();
        if (failure) throw new Error("obsolete check");
        return { passed: true, source: "local" };
      },
      { require: true },
    );
    const pending = f.processVerified(result(kind), context);
    signal.reset();
    expect(await pending).toEqual([]);
    expect(f.values.door).toBeNull();
    expect(f.timeline.events()).toEqual([]);
  }
});

it("preserves a rejected choice through a brief alternative", async () => {
  const f = new FilterEngine([{ id: "light", text: "color?", type: { choice: ["red", "blue"] } }]);
  const calls: number[] = [];
  f.getSignal("light")!.verify(
    async (event) => {
      calls.push(event.t);
      return { passed: false, source: "local" };
    },
    { require: true },
  );
  for (const [t, choice] of [
    [0, "red"],
    [0.6, "red"],
    [0.7, "blue"],
    [0.8, "red"],
    [1.4, "red"],
    [2, "blue"],
    [2.6, "blue"],
  ] as const) {
    await f.processVerified(
      {
        ...result("yes_no"),
        t,
        answers: [{ question: "light", value: { choice }, confidence: 1 }],
      },
      context,
    );
  }
  expect(calls).toEqual([0, 2]);
});

it("uses choice on delay and keeps the peak when returning after rejection", async () => {
  const f = new FilterEngine([{ id: "light", text: "color?", type: { choice: ["green", "red"] } }]);
  const calls: number[] = [];
  f.getSignal("light")!.verify(
    async (event) => {
      calls.push(event.t);
      return { passed: event instanceof StateStarted && event.value === "green", source: "local" };
    },
    { require: true },
  );
  for (const [t, choice, confidence] of [
    [0, "green", 0.8],
    [0.6, "green", 0.8],
    [1, "red", 1],
    [1.6, "red", 1],
    [1.7, "green", 0.99],
    [2.5, "green", 0.7],
    [2.6, "red", 1],
    [3.2, "red", 1],
  ] as const) {
    await f.processVerified(
      { ...result("yes_no"), t, answers: [{ question: "light", value: { choice }, confidence }] },
      context,
    );
  }
  expect(f.finish()[0]).toMatchObject({ peakConf: 0.99 });
  expect(calls).toEqual([0, 1, 2.6]);
});

it.each([{ reason: 42 }, { duration_s: "1.5" }])("rejects malformed ended fields %j", (extra) => {
  expect(() => parseServerMessage(JSON.stringify({ type: "ended", ...extra }))).toThrow(
    expect.objectContaining({ code: "fatal_protocol" }),
  );
});

it("rejects a positional heatmap", () => {
  const answer = { question: "door", value: { yes_no: true }, confidence: 0.9 };
  expect(() => validateAndParseAnswer({ ...answer, heatmap: [1, 1, "AA=="] })).toThrow(
    expect.objectContaining({ code: "fatal_protocol" }),
  );
  const heatmap = { w: 1, h: 1, cells: "AA==" };
  expect(validateAndParseAnswer({ ...answer, heatmap }).heatmap).toEqual(heatmap);
});

it.each([
  ["count", "check", { count: "0" }],
  ["moment", "check", { moment: false, yes_no: true }],
  ["yes_no", "other", { yes_no: true }],
] as const)("rejects a malformed required %s verification", async (type, question, value) => {
  const filters = engine("yes_no");
  filters.getSignal("door")!.verify({ id: "check", type, text: "Check?" }, { require: true });
  const ask = async () => ({
    question,
    value: value as unknown as AnswerValue,
    confidence: 0.9,
  });
  await expect(
    filters.processVerified(result("yes_no"), { ...context, ask }),
  ).rejects.toMatchObject({
    code: "verification_error",
  });
  expect(filters.timeline.events()).toEqual([]);
});

it("checks the expected answer even after an undefined optional sibling", async () => {
  const filters = engine("yes_no");
  filters
    .getSignal("door")!
    .verify({ id: "check", type: "count", text: "How many?" }, { require: true });
  const ask = async () => ({
    question: "check",
    value: { moment: undefined, count: 1 },
    confidence: 0.9,
  });
  expect(await filters.processVerified(result("yes_no"), { ...context, ask })).toHaveLength(1);
});

it("isolates verifier questions from provider edits", async () => {
  const filters = engine("yes_no");
  filters
    .getSignal("door")!
    .verify(
      { id: "check", type: { choice: ["on", "off"] }, text: "Light?" },
      { require: true, accept: (a) => a.value.choice === "on" },
    );
  const provider: VerifierContext = {
    weight: "test",
    ask: async (question) => {
      expect(question.type).toEqual({ choice: ["on", "off"] });
      question.id = "provider";
      if (typeof question.type === "object" && "choice" in question.type)
        question.type.choice.length = 0;
      return { question: "check", value: { choice: "on" }, confidence: 0.9 };
    },
  };
  for (const t of [1, 3]) {
    expect(await filters.processVerified(result("yes_no", true, t), provider)).toHaveLength(1);
    await filters.processVerified(result("yes_no", false, t + 1), provider);
  }
});

it("snapshots verified coordinates before accept", async () => {
  const boxes = [{ x0: 0, y0: 0, x1: 1, y1: 1, score: 0.7 }];
  const filters = engine("yes_no");
  filters.getSignal("door")!.verify(
    { id: "check", type: { boxes: { heatmap: false } }, text: "Where?" },
    {
      require: true,
      accept: () => {
        boxes[0]!.x1 = 99;
        return true;
      },
    },
  );
  const ask = async () => ({ question: "check", value: { boxes }, confidence: 0.9 });
  await filters.processVerified(result("yes_no"), { ...context, ask });
  boxes.length = 0;
  expect(filters.timeline.events()[0]!.verification?.answer).toEqual([
    { x0: 0, y0: 0, x1: 1, y1: 1, score: 0.7 },
  ]);
});

it.each([
  [false, 0.9],
  [true, 0.4],
] as const)("suppresses required yes_no=%s at confidence %s", async (yes_no, confidence) => {
  const filters = engine("yes_no");
  filters
    .getSignal("door")!
    .verify({ id: "check", type: "yes_no", text: "Still open?" }, { require: true, minConf: 0.7 });
  const ask = async () => ({ question: "check", value: { yes_no }, confidence });
  expect(await filters.processVerified(result("yes_no"), { ...context, ask })).toEqual([]);
  expect(filters.timeline.events()).toEqual([]);
  expect(filters.finish()).toEqual([]);
});

it("reports non-JSON stream config before sending it", async () => {
  const fetch = vi.fn(async () => new Response(null, { status: 400 }));
  vi.stubGlobal("fetch", fetch);
  const client = new OpenWatch({ apiKey: "test", baseUrl: "https://example.test" });
  const cycle: Record<string, unknown> = {};
  cycle.self = cycle;
  for (const invalid of [cycle, 1n, Infinity, Number.NaN]) {
    const config = {
      questions: [{ id: "door", type: "yes_no" as const, text: "Open?" }],
      metadata: { nested: { invalid } },
    };
    await expect(client.createStream(config)).rejects.toMatchObject({ code: "invalid_config" });
    await expect(client.connect(config)).rejects.toMatchObject({ code: "invalid_config" });
  }
  expect(fetch).not.toHaveBeenCalled();
});

it("records each verdict independently when the same object is reused", async () => {
  const filters = engine("moment");
  const verdict = { passed: true, source: "first", answer: "original" };
  filters.getSignal("door")!.verify(async () => verdict);
  await filters.processVerified(result("moment"), context);
  verdict.source = "second";
  verdict.answer = "changed";
  expect(filters.timeline.events()[0]!.verification).toEqual({
    passed: true,
    source: "first",
    answer: "original",
  });
});

it("uses the OpenWatch key and endpoint independently of the Respan gateway environment", async () => {
  vi.stubEnv("RESPAN_GATEWAY_URL", "https://other.example");
  vi.stubEnv("RESPAN_API_KEY", undefined);
  vi.stubEnv("SPAN03_API_KEY", undefined);
  vi.stubEnv("OPENWATCH_BASE_URL", undefined);
  vi.stubEnv("OPENWATCH_API_KEY", undefined);
  expect(() => new OpenWatch()).toThrow("set RESPAN_API_KEY");
  vi.stubEnv("OPENWATCH_API_KEY", "legacy");
  const requests: Request[] = [];
  vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
    requests.push(new Request(url, init));
    return Response.json({});
  });
  await new OpenWatch().getStream("s");
  vi.stubEnv("OPENWATCH_BASE_URL", " https://proxy.example/ ");
  await new OpenWatch().getStream("s");
  expect(requests.map((r) => r.url)).toEqual([
    "https://gateway.respan.ai/v1/streams/s",
    "https://proxy.example/v1/streams/s",
  ]);
  expect(requests.map((r) => r.headers.get("authorization"))).toEqual([
    "Bearer legacy",
    "Bearer legacy",
  ]);
});
