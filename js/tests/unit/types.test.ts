import { describe, expect, it } from "vitest";
import {
  answerValues,
  boxPixels,
  findModel,
  getAnswer,
  parseFrameResult,
  parseModelList,
  pointPixels,
  qualifyModel,
  resolveModel,
  sameWeight,
  stripGeneration,
  weightOf,
  type Where,
} from "../../src/client/types.js";

const LIVE_MODELS = {
  latest: "v14",
  generation: "span-03",
  models: [
    { name: "span-03", weight: "v14", fps_allowed: [5, 6, 8, 10] },
    { name: "span-03-v14", weight: "v14", fps_allowed: [5, 6, 8, 10] },
    { name: "span-03-v12", weight: "v12-6000", fps_allowed: null },
    { name: "v12-6000", weight: null, fps_allowed: null },
    { name: "v14", weight: null, fps_allowed: [5, 6, 8, 10] },
  ],
};

describe("models", () => {
  it("resolves aliases like the live server", () => {
    const models = parseModelList(LIVE_MODELS);
    expect(resolveModel(models, "span-03")).toBe("span-03-v14");
    expect(resolveModel(models)).toBe("span-03-v14");
    expect(resolveModel(models, "span-03-v12")).toBe("span-03-v12");
    expect(resolveModel(models, "v12-6000")).toBe("span-03-v12");
    expect(weightOf(models, "span-03")).toBe("v14");
    expect(weightOf(models, "span-03-v12")).toBe("v12-6000");
    expect(findModel(models, "span-03-v12")?.fps_allowed).toEqual([]); // null on the wire
  });

  it("has name helpers", () => {
    expect(qualifyModel("v14")).toBe("span-03-v14");
    expect(qualifyModel("span-03-v14")).toBe("span-03-v14");
    expect(stripGeneration("span-03-v14")).toBe("v14");
    expect(sameWeight("v14", "span-03-v14")).toBe(true);
    expect(sameWeight("v14", null)).toBe(false);
  });
});

describe("frame results", () => {
  it("tolerate unknown fields and null lists", () => {
    const result = parseFrameResult({
      frame: 3,
      t: 0.6,
      answers: [
        { name: "door", type: "yes_no", value: true, conf: 0.9, new_field: 1 },
        {
          name: "cup",
          type: "box",
          value: [0.1, 0.2, 0.3, 0.4],
          where: { box: [0.1, 0.2, 0.3, 0.4] },
          instances: null,
          probs: null,
        },
      ],
      timing: { server_ms: 950.5 },
      extra: "kept",
    });
    expect(getAnswer(result, "door")?.value).toBe(true);
    expect((getAnswer(result, "door") as unknown as Record<string, unknown>).new_field).toBe(1);
    expect(getAnswer(result, "cup")?.where?.box).toEqual([0.1, 0.2, 0.3, 0.4]);
    expect(getAnswer(result, "cup")?.instances).toEqual([]);
    expect(getAnswer(result, "cup")?.probs).toEqual({});
    expect(answerValues(result)).toEqual({ door: true, cup: [0.1, 0.2, 0.3, 0.4] });
    expect(result.usage).toEqual({});
    expect((result as unknown as Record<string, unknown>).extra).toBe("kept");
    expect(getAnswer(result, "nope")).toBeUndefined();
  });

  it("accept point/box instances without a time", () => {
    const result = parseFrameResult({
      frame: 0,
      t: 0,
      answers: [
        {
          name: "cup",
          type: "box",
          value: [0.1, 0.2, 0.3, 0.4],
          conf: 0.4,
          instances: [{ conf: 0.4, where: { box: [0.1, 0.2, 0.3, 0.4] } }],
        },
      ],
    });
    expect(result.answers[0]!.instances[0]!.t).toBeNull();
  });

  it("converts locations to pixels", () => {
    const where: Where = { point: [0.5, 0.25], box: [0.1, 0.2, 0.3, 0.4] };
    expect(boxPixels(where, 640, 360)).toEqual([64, 72, 192, 144]);
    expect(pointPixels(where, 640, 360)).toEqual([320, 90]);
    expect(boxPixels({ point: null, box: null }, 640, 360)).toBeNull();
    expect(boxPixels(null, 640, 360)).toBeNull();
  });
});
