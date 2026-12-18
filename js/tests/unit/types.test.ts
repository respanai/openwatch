import * as sdk from "../../src/index.js";
import { it, expect } from "vitest";
it("exposes only the v2 question API", () => {
  for (const key of [
    "Watch",
    "Session",
    "ExistingVideo",
    "SignalSet",
    "observationsFrom",
    "parseWatch",
  ]) {
    expect(sdk).not.toHaveProperty(key);
  }
});

it("validates explicit signal types and normalizes aliases exactly once", () => {
  const questions = [{ id: "door", type: "yes_no" as const, text: "Open?" }];
  const filters = new sdk.FilterEngine(questions, { door: { signal: "state", min_conf: 0.7 } });
  expect(filters.getSignal("door")).toMatchObject({ minConf: 0.7 });
  expect(() => new sdk.FilterEngine(questions, { door: { signal: "event" } })).toThrow(
    /incompatible/,
  );
  expect(() => new sdk.FilterEngine(questions, { door: { minConf: 0.1, min_conf: 0.7 } })).toThrow(
    /either/,
  );
});
