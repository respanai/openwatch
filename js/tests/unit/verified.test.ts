import { afterEach, expect, it, vi } from "vitest";
import {
  FilterEngine,
  OpenWatch,
  Stream,
  StateStarted,
  StateEnded,
  type FrameResult,
  type SignalEvent,
} from "../../src/index.js";
import { LIMITS } from "../../src/streaming.js";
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
function result(kind: string, active = true, t = 1): FrameResult {
  return {
    type: "result",
    seq: t,
    t,
    answers: [{ question: "door", value: { [kind]: active }, confidence: 0.99 }],
  };
}
it.each(["moment", "yes_no"] as const)("suppresses rejected %s lifecycles", async (kind) => {
  const filters = engine(kind);
  const check = vi.fn(async () => ({ passed: false, source: "check" }));
  filters.getSignal("door")!.verify(check, { require: true });
  expect(await filters.processVerified(result(kind), context)).toEqual([]);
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
it("keeps pending ends when full and appends final ends on close", () => {
  const filters = engine("yes_no");
  const [start] = filters.processResult(result("yes_no"));
  const [end] = filters.finish();
  expect(end).toBeInstanceOf(StateEnded);
  const eventQueue: SignalEvent[] = [
    end!,
    ...Array<SignalEvent>(LIMITS.max_event_queue - 1).fill(start!),
  ];
  const stream = Object.assign(Object.create(Stream.prototype) as object, {
    eventQueue,
    eventWaiters: [],
    filterEngine: { finish: () => [end] },
  }) as unknown as {
    pushEvent: (ev: SignalEvent) => void;
    finishSignalsOnce: (reason: string) => void;
  };
  stream.pushEvent(start!);
  expect(eventQueue[0]).toBe(end);
  stream.finishSignalsOnce("stream_ended");
  expect(eventQueue.filter((e) => e === end)).toHaveLength(2);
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
  expect(filters.timeline.events().map((e) => e.t)).toEqual(require ? [3] : [1, 7]);
});
