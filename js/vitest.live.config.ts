import { fileURLToPath } from "node:url";
import { defineConfig } from "vitest/config";

// Calls the real Span-03 preview. Needs explicit test configuration; see CONTRIBUTING.md.
export default defineConfig({
  resolve: {
    alias: { "#openwatch-capture": fileURLToPath(new URL("./src/watch-node.ts", import.meta.url)) },
  },
  test: {
    include: ["tests/live/**/*.test.ts"],
    environment: "node",
    testTimeout: 600_000,
    fileParallelism: false,
  },
});
