import * as sdk from "../../src/index.js";
import { it, expect } from "vitest";
import { boxPixels, pointPixels, type Where } from "../../src/client/types.js";

it("converts locations to pixels", () => {
  const where: Where = { point: [0.5, 0.25], box: [0.1, 0.2, 0.3, 0.4] };
  expect(boxPixels(where, 640, 360)).toEqual([64, 72, 192, 144]);
  expect(pointPixels(where, 640, 360)).toEqual([320, 90]);
  expect(boxPixels({ point: null, box: null }, 640, 360)).toBeNull();
  expect(boxPixels(null, 640, 360)).toBeNull();
});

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
