import { expect, it } from "vitest";
import { InputWindow } from "@respan/respan/dist/span03/internal/relay.js";
import { maxSegment } from "@respan/respan/dist/span03/internal/input.js";

it("uses one outstanding unit if both window fields are absent", () => {
  const window = new InputWindow({});
  expect(window.reserve(1)).toBe(0);
  expect(window.reserve(1)).toBeUndefined();
  window.acknowledge(1);
  expect(window.reserve(maxSegment)).toBe(1);
});

it.each([
  { input_window: 1 },
  { input_window_bytes: maxSegment },
  { input_window: null, input_window_bytes: null },
  ...[0, -1, 33, 2.5, true, "2"].map((input_window) => ({
    input_window,
    input_window_bytes: maxSegment,
  })),
  ...[0, maxSegment - 1, 2 * maxSegment + 1, maxSegment + 0.5, true, "16777216"].map(
    (input_window_bytes) => ({ input_window: 8, input_window_bytes }),
  ),
])("rejects malformed window %j", (ack) => {
  expect(() => new InputWindow(ack)).toThrow("Invalid relay input window");
});

it("accounts for payload bytes and cumulative ACKs independently of packet count", () => {
  const window = new InputWindow({ input_window: 3, input_window_bytes: maxSegment });
  expect(window.reserve(1)).toBe(0);
  expect(window.reserve(1)).toBe(1);
  expect(window.reserve(maxSegment - 1)).toBeUndefined();
  window.acknowledge(1);
  expect(window.reserve(maxSegment - 1)).toBe(2);
  expect(window.full).toBe(true);
  expect(window.reserve(1)).toBeUndefined();
  for (const next of [1, 0, 4, 2.5, true, "2", null])
    expect(() => window.acknowledge(next)).toThrow("Invalid relay acknowledgement");
  window.acknowledge(3);
  expect(window.empty).toBe(true);
  expect([window.reserve(10), window.reserve(10), window.reserve(10)]).toEqual([3, 4, 5]);
  expect(window.reserve(1)).toBeUndefined();
  window.acknowledge(6);
  expect(window.reserve(maxSegment)).toBe(6);
});
