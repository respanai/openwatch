import { afterEach, expect, it, vi } from "vitest";
import {
  FilterEngine,
  OpenWatch,
  StateStarted,
  StateEnded,
  type FrameResult,
  type SignalEvent,
} from "../../src/index.js";
import { BoundedQueue } from "../../src/queue.js";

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
it("attaches an optional verdict before publication", async () => {
  const filters = engine("yes_no");
  const verdict = { passed: false, source: "check" };
  filters.getSignal("door")!.verify(async () => verdict);
  const events = await filters.processVerified(result("yes_no"), context);
  expect(events[0]).toBeInstanceOf(StateStarted);
  expect(events[0]!.verification).toEqual(verdict);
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
afterEach(() => vi.unstubAllEnvs());
it("prefers explicit credentials, then RESPAN_API_KEY", () => {
  vi.stubEnv("RESPAN_API_KEY", " test-env ");
  vi.stubEnv("OPENWATCH_API_KEY", "other");
  expect(new OpenWatch()).toMatchObject({ apiKey: "test-env" });
  expect(new OpenWatch({ apiKey: "provided" })).toMatchObject({ apiKey: "provided" });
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
