/** openwatch: build real-time video applications and agents on Span-03. */

export { VERSION } from "./version.js";
export type { Where } from "./client/types.js";
export { imageBytes, sniffImageType, type FrameData, type ImageType } from "./client/image.js";
export { observation, type Observation } from "./observations.js";
export * from "./signals/index.js";
export { Timeline, type Segment } from "./timeline.js";
export {
  CountChanged,
  EventFired,
  StateStarted,
  StateEnded,
  type SignalEvent,
  type Verification,
} from "./events.js";
export { OpenWatchError } from "./error.js";
export { type Question, type QuestionKind } from "./questions.js";
export {
  type Answer,
  type FrameResult,
  type StreamConfig,
  type CreateStreamResponse,
  type FilterOptions,
  type StreamState,
} from "./protocol.js";
export { OpenWatch, type OpenWatchOptions } from "./api.js";
export { FilterEngine } from "./filters.js";
export { Stream } from "./stream.js";
export { WebCodecsVp9Encoder } from "./webcodecs.js";
