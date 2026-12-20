import { fileURLToPath } from "node:url";
import { defineConfig } from "vitest/config";

export default defineConfig({
  resolve: {
    alias: { "#openwatch-capture": fileURLToPath(new URL("./src/watch-node.ts", import.meta.url)) },
  },
  test: {
    include: [
      "tests/unit/**/*.test.ts",
      "tests/integration/**/*.test.ts",
      "tests/spec/**/*.test.ts",
    ],
    environment: "node",
  },
});
