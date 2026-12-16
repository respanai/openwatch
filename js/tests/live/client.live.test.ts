/**
 * Calls the real Span-03 preview. Opt-in: `npm run test:live` with SPAN03_API_KEY set.
 *
 * The preview is shared (8 stream slots; a span-03-v14 stream costs 4), so these
 * tests open one stream at a time and always close it.
 */

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  Category,
  Condition,
  Count,
  Location,
  OpenWatch,
  Span03,
  getAnswer,
  resolveModel,
  type FrameResult,
} from "../../src/index.js";

const live = Boolean(process.env.SPAN03_API_KEY);
const fixtures = [0, 1, 2].map((s) =>
  readFileSync(join(import.meta.dirname, `../fixtures/testsrc-${s}.jpg`)),
);
const frames = fixtures.map((b) => new Uint8Array(b));

describe.skipIf(!live)("live preview", () => {
  it("serves health and models", async () => {
    const client = new Span03();
    const health = await client.waitUntilReady();
    expect(health.ready).toBe(true);
    const models = await client.models();
    expect(resolveModel(models)).toMatch(/^span-03-/);
  });

  it("runs a stream round trip", async () => {
    const client = new Span03({ onWait: (w) => console.log(`waiting: ${w.reason} ${w.seconds}s`) });
    const info = await client.createStream(
      [
        new Condition("is there a colorful test pattern", { name: "pattern" }),
        new Count("vertical color bars", { name: "bars" }),
        new Category("main color at the center", ["red", "green", "blue", "other"], {
          name: "center",
        }),
        new Location("the white square", { name: "square" }),
      ],
      { width: 640, height: 360, fps: 5 },
    );
    try {
      expect(info.stream_id).toBeTruthy();
      let last: FrameResult | undefined;
      for (const [i, frame] of frames.entries()) {
        last = await client.sendFrame(info.stream_id, i * 0.2, frame);
        expect(last.answers.map((a) => a.name)).toEqual(["pattern", "bars", "center", "square"]);
      }
      expect(typeof getAnswer(last!, "pattern")?.value).toBe("boolean");
      expect(typeof getAnswer(last!, "bars")?.value).toBe("number");
      const ask = await client.ask(info.stream_id, "is the image a test pattern");
      expect(ask.answer.type).toBe("yes_no");
      console.log("answers", JSON.stringify(last!.answers.map((a) => [a.name, a.value, a.conf])));
    } finally {
      const closed = await client.closeStream(info.stream_id);
      expect(closed.closed).toBe(true);
    }
  });

  it("runs client.live.connect with filters, signals, and ask", async () => {
    const client = new OpenWatch();
    const conn = await client.live.connect({
      watches: {
        pattern: { type: "yes_no", text: "is there a colorful test pattern" },
        bars: { type: "number", text: "vertical color bars" },
      },
      filters: { pattern: { debounce: 0 } },
      fps: 5,
      queuePolicy: "block",
    });
    const allFrames = [...frames, ...frames, ...frames];
    let answered = 0;
    conn.on("result", () => {
      answered += 1;
    });
    try {
      for (const [i, frame] of allFrames.entries()) {
        await conn.send(frame, { t: i * 0.2 });
      }
      const asked = (await conn.ask("number:how many colors are visible")).answer.value;
      await conn.close();
      expect(answered).toBe(9);
      console.log(conn.timeline.toText(), "asked:", asked);
    } finally {
      await conn.close();
    }
  });
});
