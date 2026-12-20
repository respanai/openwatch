import { Vp9Source } from "./node.js";
import { OpenWatchError } from "./error.js";

export { openAsBlob as openFile } from "node:fs";
export { rtsp } from "./internal/worker.js";
export { capture } from "./watch-browser.js";

export function encode(source: unknown, fps: number, res: number, signal: AbortSignal) {
  if (typeof source !== "string" || /^https?:\/\//i.test(source))
    throw new OpenWatchError(
      "Local encoding in Node requires a file path or RTSP URL",
      "invalid_config",
    );
  return new Vp9Source(source, { fps, res }).frames(signal);
}
