import { OpenWatchError } from "./error.js";
import { type Question } from "./questions.js";
import { type VerifierContext } from "./signals/base.js";
import { type SignalOptions } from "./signals/index.js";

export const DEFAULT_MODEL = "span-03";

/** Canonical Span-03 v2 client connection states (`spec/protocol/state_machine.json`). */
export const STREAM_STATES = [
  "connecting",
  "open",
  "reconnecting",
  "closing",
  "closed",
  "failed",
] as const;

export type StreamState = (typeof STREAM_STATES)[number];

/** Canonical Span-03 v2 timeouts in seconds (`spec/protocol/state_machine.json`). */
export const TIMEOUTS_S = {
  http_request: 30,
  ws_connect: 15,
  end_drain: 5,
  ack_interval: 1,
  default_hold_seconds: 60,
} as const;

/** Canonical Span-03 v2 queue bounds (`spec/protocol/state_machine.json`). */
export const LIMITS = {
  max_result_queue: 1024,
  max_event_queue: 1024,
  max_outbound_queue: 1024,
  /** Ack after this many new results even when `ack_interval` has not passed. */
  ack_every_results: 32,
} as const;

/** Canonical Span-03 v2 retryable HTTP statuses (`spec/protocol/state_machine.json`). */
export const HTTP_RETRY_STATUSES = [429, 500, 502, 503, 504] as const;

export type HttpErrorType =
  | "invalid_request"
  | "auth"
  | "out_of_credits"
  | "not_found"
  | "conflict"
  | "rate_limited"
  | "server_error";

export interface HttpErrorInfo {
  errorType: HttpErrorType;
  retryable: boolean;
}

/** Classify a Span-03 v2 HTTP status code into its canonical error type and retryability. */
export function classifyHttpError(status: number, bodyCode?: string): HttpErrorInfo {
  switch (status) {
    case 400:
    case 422:
      return { errorType: "invalid_request", retryable: false };
    case 401:
    case 403:
      return { errorType: "auth", retryable: false };
    case 402:
      return { errorType: "out_of_credits", retryable: false };
    case 404:
      return { errorType: "not_found", retryable: false };
    case 409:
      return { errorType: "conflict", retryable: false };
    case 429:
      return { errorType: "rate_limited", retryable: true };
    case 500:
    case 502:
    case 503:
    case 504:
      return { errorType: "server_error", retryable: true };
    default:
      if (bodyCode === "out_of_credits") {
        return { errorType: "out_of_credits", retryable: false };
      }
      if (status >= 500) {
        return { errorType: "server_error", retryable: true };
      }
      return { errorType: "invalid_request", retryable: false };
  }
}

/** Canonical Span-03 v2 WebSocket close code policy shared across all six OpenWatch SDKs. */
export type CloseAction =
  | "clean_end"
  | "reconnect"
  | "fatal_auth"
  | "fatal_not_found"
  | "fatal_conflict"
  | "fatal_protocol"
  | "fatal_credits";

/** Classify a Span-03 v2 WebSocket close code into its canonical {@link CloseAction}. */
export function classifyCloseCode(code: number): CloseAction {
  switch (code) {
    case 1000:
      return "clean_end";
    case 1001:
    case 1005:
    case 1006:
    case 1011:
    case 1012:
    case 1013:
      return "reconnect";
    case 4001:
      return "fatal_auth";
    case 4004:
      return "fatal_not_found";
    case 4009:
      return "fatal_conflict";
    case 4400:
    case 4408: // no ack for 60 s
    case 4413:
    case 4029:
    case 4503:
      return "fatal_protocol";
    case 4402:
      return "fatal_credits";
    default:
      // A newer server may add codes; reattach within the hold window.
      return "reconnect";
  }
}

export type FilterOptions = SignalOptions & {
  /** Optional explicit signal kind assertion (`event`, `state`, `count`, `location`). */
  signal?: "event" | "state" | "count" | "location";
  [key: string]: unknown;
};

export interface StreamConfig {
  verifierContext?: VerifierContext;
  model?: string;
  res?: number;
  questions: Question[];
  /** Optional per-question client-side filter options (`debounce`, `hysteresis`, `throttle`, etc.). */
  filters?: Record<string, FilterOptions>;
  /** @internal */
  answers_per_s?: Partial<
    Record<"yes_no" | "count" | "choice" | "points" | "boxes" | "moment", number>
  >;
  metadata?: Record<string, unknown>;
}

export interface CreateStreamResponse {
  id: string;
  ws_url: string;
  token: string;
  hold_seconds?: number;
}

export interface Heatmap {
  w: number;
  h: number;
  cells: string;
}

interface AnswerFields {
  yes_no: boolean;
  count: number;
  choice: string;
  moment: boolean;
  points: Array<{ x: number; y: number; score?: number }>;
  boxes: Array<{ x0: number; y0: number; x1: number; y1: number; score?: number }>;
}

/** Each answer carries exactly one question kind. */
export type AnswerValue = {
  [K in keyof AnswerFields]: Pick<AnswerFields, K> &
    Partial<Record<Exclude<keyof AnswerFields, K>, never>>;
}[keyof AnswerFields];

export interface Answer {
  question: string;
  value: AnswerValue;
  confidence: number;
  heatmap?: Heatmap | null;
}

export interface FrameResult {
  type: "result";
  seq: number;
  client_seq?: number;
  t: number;
  answers?: Answer[];
  error?: unknown;
  latency_ms?: number;
}

export function raiseForHttpStatus(status: number, ok: boolean, text: string): void {
  if (ok) {
    return;
  }
  let bodyCode: string | undefined;
  let message = text.trim() || `HTTP ${status}`;
  try {
    const parsed = JSON.parse(text) as Record<string, unknown>;
    if (typeof parsed.error === "string") {
      bodyCode = parsed.error;
    } else if (parsed.error && typeof parsed.error === "object") {
      const nested = parsed.error as Record<string, unknown>;
      if (typeof nested.code === "string") bodyCode = nested.code;
      if (typeof nested.message === "string") message = nested.message;
    }
    if (typeof parsed.message === "string") {
      message = parsed.message;
    }
  } catch {
    // Plain-text error response.
  }
  const mapped = classifyHttpError(status, bodyCode);
  throw new OpenWatchError(message, mapped.errorType, status, mapped.retryable, bodyCode);
}

const ANSWER_VALUE_KEYS = ["yes_no", "count", "choice", "moment", "points", "boxes"] as const;
export type AnswerValueKey = (typeof ANSWER_VALUE_KEYS)[number];

export function validateAndParseAnswer(
  raw: unknown,
  questionKinds?: ReadonlyMap<string, AnswerValueKey>,
): Answer {
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    throw new OpenWatchError("malformed server answer: expected object", "fatal_protocol");
  }
  const ans = raw as Record<string, unknown>;
  if (typeof ans.question !== "string" || ans.question.length === 0) {
    throw new OpenWatchError("malformed server answer: missing question id", "fatal_protocol");
  }
  // default missing confidence to 0.0 so min_conf filters are never bypassed.
  let confidence = 0.0;
  if (ans.confidence !== undefined && ans.confidence !== null) {
    if (typeof ans.confidence !== "number" || !Number.isFinite(ans.confidence)) {
      throw new OpenWatchError(
        `malformed server answer for '${ans.question}': confidence must be a finite number`,
        "fatal_protocol",
      );
    }
    confidence = ans.confidence;
  }
  const val = ans.value;
  if (!val || typeof val !== "object" || Array.isArray(val)) {
    throw new OpenWatchError(
      `malformed server answer for '${ans.question}': value must be an object`,
      "fatal_protocol",
    );
  }
  const v = val as Record<string, unknown>;
  const presentKeys = ANSWER_VALUE_KEYS.filter((k) => k in v);
  if (presentKeys.length !== 1) {
    throw new OpenWatchError(
      `malformed server answer for '${ans.question}': unrecognized or ambiguous value payload`,
      "fatal_protocol",
    );
  }
  const actualKey = presentKeys[0]!;
  const expectedKey = questionKinds?.get(ans.question);
  if (expectedKey !== undefined && actualKey !== expectedKey) {
    throw new OpenWatchError(
      `malformed server answer for '${ans.question}': expected '${expectedKey}' value, got '${actualKey}'`,
      "fatal_protocol",
    );
  }
  if (actualKey === "yes_no") {
    if (typeof v.yes_no !== "boolean") {
      throw new OpenWatchError(
        `malformed server answer for '${ans.question}': yes_no must be boolean`,
        "fatal_protocol",
      );
    }
  } else if (actualKey === "count") {
    if (typeof v.count !== "number" || !Number.isFinite(v.count)) {
      throw new OpenWatchError(
        `malformed server answer for '${ans.question}': count must be a finite number`,
        "fatal_protocol",
      );
    }
  } else if (actualKey === "choice") {
    if (typeof v.choice !== "string") {
      throw new OpenWatchError(
        `malformed server answer for '${ans.question}': choice must be string`,
        "fatal_protocol",
      );
    }
  } else if (actualKey === "moment") {
    if (typeof v.moment !== "boolean") {
      throw new OpenWatchError(
        `malformed server answer for '${ans.question}': moment must be boolean`,
        "fatal_protocol",
      );
    }
  } else if (actualKey === "points") {
    if (!Array.isArray(v.points)) {
      throw new OpenWatchError(
        `malformed server answer for '${ans.question}': points must be array`,
        "fatal_protocol",
      );
    }
    for (const pt of v.points) {
      const p = pt as Record<string, unknown> | null;
      if (
        !p ||
        typeof p !== "object" ||
        typeof p.x !== "number" ||
        !Number.isFinite(p.x) ||
        typeof p.y !== "number" ||
        !Number.isFinite(p.y)
      ) {
        throw new OpenWatchError(
          `malformed server answer for '${ans.question}': invalid point entry`,
          "fatal_protocol",
        );
      }
    }
  } else {
    if (!Array.isArray(v.boxes)) {
      throw new OpenWatchError(
        `malformed server answer for '${ans.question}': boxes must be array`,
        "fatal_protocol",
      );
    }
    for (const bx of v.boxes) {
      const b = bx as Record<string, unknown> | null;
      if (
        !b ||
        typeof b !== "object" ||
        typeof b.x0 !== "number" ||
        !Number.isFinite(b.x0) ||
        typeof b.y0 !== "number" ||
        !Number.isFinite(b.y0) ||
        typeof b.x1 !== "number" ||
        !Number.isFinite(b.x1) ||
        typeof b.y1 !== "number" ||
        !Number.isFinite(b.y1)
      ) {
        throw new OpenWatchError(
          `malformed server answer for '${ans.question}': invalid box entry`,
          "fatal_protocol",
        );
      }
    }
  }

  return {
    question: ans.question,
    value: v as AnswerValue,
    confidence,
    heatmap: (ans.heatmap as Heatmap | null | undefined) ?? null,
  };
}

export function parseServerMessage(raw: string): Record<string, unknown> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new OpenWatchError("malformed server message: invalid JSON", "fatal_protocol");
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new OpenWatchError("malformed server message: expected JSON object", "fatal_protocol");
  }
  const msg = parsed as Record<string, unknown>;
  if (typeof msg.type !== "string" || msg.type.trim().length === 0) {
    throw new OpenWatchError(
      "malformed server message: missing or non-string type",
      "fatal_protocol",
    );
  }
  return msg;
}

export function validateAckSeq(msg: Record<string, unknown>): number {
  if (typeof msg.seq !== "number" || !Number.isInteger(msg.seq) || msg.seq < 0) {
    throw new OpenWatchError(
      "malformed server ack message: seq must be a non-negative integer",
      "fatal_protocol",
    );
  }
  return msg.seq;
}

type ServerMessage =
  | { type: "ack"; seq: number }
  | { type: "dropped"; reason: string; count: number }
  | { type: "ended" | "unknown" }
  | { type: "error"; code: string; message: string }
  | Omit<FrameResult, "t">;

export function decodeMessage(
  raw: string,
  kinds: ReadonlyMap<string, AnswerValueKey>,
): ServerMessage {
  const msg = parseServerMessage(raw);
  switch (msg.type) {
    case "ack":
      return { type: "ack", seq: validateAckSeq(msg) };
    case "dropped": {
      const { count, reason } = msg;
      if (
        typeof reason !== "string" ||
        typeof count !== "number" ||
        !Number.isSafeInteger(count) ||
        count <= 0
      ) {
        throw new OpenWatchError("invalid dropped notification", "fatal_protocol");
      }

      return { type: "dropped", count, reason };
    }
    case "result": {
      const input = msg.client_seq;
      if (
        input !== undefined &&
        (typeof input !== "number" || !Number.isSafeInteger(input) || input < 0)
      ) {
        throw new OpenWatchError("invalid client_seq", "fatal_protocol");
      }
      if (typeof msg.seq !== "number" || !Number.isInteger(msg.seq) || msg.seq < 0) {
        throw new OpenWatchError(
          "malformed server result: seq must be a non-negative integer",
          "fatal_protocol",
        );
      }
      const seq = msg.seq;
      let answers: Answer[] = [];
      if (msg.answers !== undefined) {
        if (!Array.isArray(msg.answers)) {
          throw new OpenWatchError(
            "malformed server result: answers must be an array",
            "fatal_protocol",
          );
        }
        answers = msg.answers.map((a) => validateAndParseAnswer(a, kinds));
      }
      if (
        msg.latency_ms !== undefined &&
        (typeof msg.latency_ms !== "number" || !Number.isFinite(msg.latency_ms))
      ) {
        throw new OpenWatchError(
          "malformed server result: latency_ms must be a finite number",
          "fatal_protocol",
        );
      }

      return {
        type: "result",
        seq,
        client_seq: input,
        answers,
        error: msg.error,
        latency_ms: msg.latency_ms,
      };
    }
    case "error":
      return {
        type: "error",
        code: typeof msg.code === "string" ? msg.code : "fatal_protocol",
        message: typeof msg.message === "string" ? msg.message : "server error",
      };
    case "ended":
      return { type: "ended" };
    default:
      return { type: "unknown" };
  }
}
