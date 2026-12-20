import { defineConfig } from "tsup";

export default defineConfig({
  entry: [
    "src/index.ts",
    "src/next.ts",
    "src/node.ts",
    "src/watch-node.ts",
    "src/watch-browser.ts",
  ],
  format: ["esm"],
  target: "es2022",
  platform: "neutral",
  external: [/^node:/, "#openwatch-capture"],
  dts: true,
  sourcemap: true,
  clean: true,
  splitting: true,
  treeshake: true,
});
