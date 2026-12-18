/** Composed v2 API. Leaf modules never import this entry point. */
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
