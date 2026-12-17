/** openwatch: build real-time video applications and agents on Span-03. */

export { VERSION } from "./version.js";
export type { AskResult, Where } from "./client/types.js";
export { imageBytes, sniffImageType, type FrameData, type ImageType } from "./client/image.js";
export {
  Category,
  Condition,
  Count,
  Event,
  Location,
  MAX_OPTIONS,
  MIN_OPTIONS,
  WATCH_TYPES,
  Watch,
  coerceWatch,
  coerceWatches,
  parseWatch,
  type LocationShape,
  type QuestionSpec,
  type WatchLike,
  type WatchOptions,
  type WatchSpec,
  type WatchType,
  type WatchesInput,
} from "./watches.js";
export { observation, observationsFrom, type Observation } from "./observations.js";
export * from "./signals/index.js";
export * from "./sources/index.js";
export { Timeline, type Segment } from "./timeline.js";
export {
  CountChanged,
  EventFired,
  StateStarted,
  StateEnded,
  type SignalEvent,
  type Verification,
} from "./events.js";
export {
  FilterEngine,
  OpenWatch,
  OpenWatchError,
  Stream,
  WebCodecsVp9Encoder,
  type OpenWatchOptions,
  type StreamConfig,
  type FrameResult,
  type Question,
  type QuestionKind,
  type FilterOptions,
  type StreamState,
  type Answer,
  type CreateStreamResponse,
} from "./streaming.js";
