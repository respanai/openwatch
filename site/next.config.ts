import type { NextConfig } from "next";

// A static site: every page is built ahead, and out/ is served as files at openwatch.dev.
export default { output: "export", images: { unoptimized: true }, agentRules: false, experimental: { agentUpgrade: false } } as NextConfig;
