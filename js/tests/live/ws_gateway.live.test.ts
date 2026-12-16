/**
 * Live E2E smoke test against the real `respan-v1` WebSocket gateway.
 *
 * Run opt-in:
 *   RESPAN_API_KEY=your_api_key \
 *   OPENWATCH_BASE_URL=https://gateway.respan.ai \
 *   OPENWATCH_MODEL=span-03 \
 *   npm run test:live -- tests/live/ws_gateway.live.test.ts
 */

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { OpenWatch } from "../../src/index.js";

const apiKey =
  process.env.RESPAN_API_KEY || process.env.OPENWATCH_API_KEY || process.env.SPAN03_API_KEY;
const model = process.env.OPENWATCH_MODEL || "span-03";

const frames = [0, 1].map(
  (i) => new Uint8Array(readFileSync(join(import.meta.dirname, `../fixtures/testsrc-${i}.jpg`))),
);

describe.skipIf(!apiKey)("live gateway respan-v1 WebSocket", () => {
  it("completes a full POST /v1/streams -> WSS subprotocol auth -> DELETE round trip against the gateway", async () => {
    const client = new OpenWatch({ apiKey: apiKey! });
    const conn = await client.live.connect({
      model,
      watches: {
        door: { type: "yes_no", text: "Is the door open?" },
        light: { type: "choice", text: "Traffic light color", options: ["red", "green"] },
        people: { type: "number", text: "How many people are visible?" },
      },
      filters: { door: { debounce: 0 } },
    });
    try {
      await conn.send(frames[0]!, { t: 0 });
      await conn.send(frames[1]!, { t: 0.5 });
      const r0 = await conn.receive();
      const r1 = await conn.receive();
      expect(r0?.frame).toBe(0);
      expect(r1?.frame).toBe(1);
      expect(r0?.answers.length).toBeGreaterThanOrEqual(1);
      expect(r1?.answers.length).toBeGreaterThanOrEqual(1);
      expect(conn.streamId).toBeTruthy();
      console.log(
        "[ts live.connect]",
        conn.streamId,
        r0?.answers.map((a) => [a.name, a.value]),
        r1?.answers.map((a) => [a.name, a.value]),
      );
    } finally {
      await conn.close();
    }
  });
});
