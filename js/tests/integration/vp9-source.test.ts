import { describe, expect, it } from "vitest";
import { Vp9Source } from "../../src/node.js";
import { parseVp9Header } from "@respan/respan/dist/span03/vp9.js";

describe("Node VP9 source", () => {
  it("checks settings and cancellation before starting a worker", async () => {
    expect(() => new Vp9Source("test", { fps: 0 })).toThrow(RangeError);
    const signal = AbortSignal.abort();
    await expect(new Vp9Source("test").frames(signal).next()).rejects.toBe(signal.reason);
  });
  const input = process.env.OPENWATCH_TEST_VIDEO;
  it.skipIf(!input).each(["auto", "ffmpeg", "gstreamer"] as const)(
    "captures a file with %s",
    async (backend) => {
      const source = new Vp9Source(input!, { backend });
      const frames = [];
      for await (const frame of source.frames()) frames.push(frame);
      expect(source.backend).toBe(backend === "ffmpeg" ? "ffmpeg" : "gstreamer");
      expect(frames.length).toBe(10);
      expect(parseVp9Header(frames[0]!)).toMatchObject({
        isKeyframe: true,
        width: 640,
        height: 360,
      });
    },
    30_000, // Allow cold GStreamer startup and the worker’s 20s read deadline.
  );
});
