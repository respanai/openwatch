import { Span, SpanError, type SpanOptions } from "@respan/respan/span03";
import { apiKey, defaultGateway, gateway } from "./gateway.js";

export { VERSION } from "./version.js";
export {
  imageBytes,
  sniffImageType,
  observation,
  Timeline,
  CountChanged,
  EventFired,
  StateStarted,
  StateEnded,
  SignalEvent,
  SpanError as OpenWatchError,
  Question,
  FilterEngine,
  Stream,
  WebCodecsVp9Encoder,
  EventSelector,
  Signal,
  CountSignal,
  EventSignal,
  LocationSignal,
  StateSignal,
  AskVerifier,
  signalFor,
} from "@respan/respan/span03";
export type {
  Where,
  FrameData,
  ImageType,
  Observation,
  Segment,
  Verification,
  QuestionKind,
  QuestionInput,
  Questions,
  Answer,
  AnswerValue,
  FrameResult,
  StreamConfig,
  CreateStreamResponse,
  FilterOptions,
  StreamState,
  SpanOptions as OpenWatchOptions,
  ConnectOptions,
  WatchOptions,
  WatchSource,
  VerifierContext,
  VerifyOptions,
  CountSignalOptions,
  EventSignalOptions,
  LocationSignalOptions,
  StateSignalOptions,
  VerifierFn,
  VerifierLike,
  SignalOptions,
} from "@respan/respan/span03";

export class OpenWatch extends Span {
  constructor(options?: SpanOptions) {
    const baseUrl = gateway(options?.baseUrl);
    const key = options?.apiKey?.trim() ?? apiKey();
    // Only an explicitly configured proxy may be used without credentials.
    if (!key && !baseUrl) {
      throw new SpanError(
        "set RESPAN_API_KEY or configure an authenticating proxy",
        "invalid_config",
      );
    }
    super({ ...options, apiKey: key, baseUrl: baseUrl || defaultGateway });
  }
}
