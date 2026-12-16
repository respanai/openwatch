import { defineConfig } from "vitest/config";

// Calls the real Span-03 preview. Needs SPAN03_API_KEY; see CONTRIBUTING.md.
export default defineConfig({
  test: {
    include: ["tests/live/**/*.test.ts"],
    environment: "node",
    testTimeout: 600_000,
    fileParallelism: false,
  },
});
