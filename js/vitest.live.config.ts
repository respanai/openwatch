import { defineConfig } from "vitest/config";

// Calls the real Span-03 preview. Needs explicit test configuration; see CONTRIBUTING.md.
export default defineConfig({
  test: {
    include: ["tests/live/**/*.test.ts"],
    environment: "node",
    testTimeout: 600_000,
    fileParallelism: false,
  },
});
