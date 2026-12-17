import { readFile } from "node:fs/promises";
import { it, expect } from "vitest";
import { OpenWatch } from "../../src/index.js";
const image = process.env.OPENWATCH_LIVE_IMAGE;
it.skipIf(!image || !process.env.OPENWATCH_BASE_URL || !process.env.RESPAN_API_KEY)(
  "receives a v2 image answer",
  async () => {
    const data = await readFile(image!);
    const stream = await new OpenWatch().connect({
      questions: [{ id: "door", type: "yes_no", text: "Is the door open?" }],
    });
    try {
      stream.sendImage(data);
      const result = await stream.receive(30_000);
      expect(result?.error).toBeFalsy();
      expect(result?.answers?.length).toBeGreaterThan(0);
    } finally {
      await stream.close();
    }
  },
);
