/**
 * Span-03 v2 VP9 streaming client, VP9 bitstream header inspector,
 * keyframe-aligned 5-minute replay buffer, integrated Signal/Filter/Timeline engine,
 * image sending (`sendImage`), and WebCodecs VP9 encoder helper.
 *
 * Zero runtime dependencies — works in Node 22+, Cloudflare Workers, and browsers.
 */

import {
  EventFired,
  StateStarted,
  StateEnded,
  withVerification,
  type SignalEvent,
} from "./events.js";
import type { VerifierContext } from "./signals/base.js";
import { DEFAULT_BASE_URL, env, resolveBaseUrl } from "./internal/gateway.js";
import { observation, type Observation } from "./observations.js";
import {
  CountSignal,
  EventSignal,
  LocationSignal,
  SignalSet,
  StateSignal,
  signalFor,
  type Signal,
  type SignalOptions,
} from "./signals/index.js";
import { Timeline } from "./timeline.js";
import { coerceWatch, type Watch } from "./watches.js";

export const DEFAULT_GATEWAY_URL = DEFAULT_BASE_URL;
export const DEFAULT_MODEL = "span-03";
export const FRAME_HEADER_BYTES = 16;
export const MAX_VP9_FRAME_BYTES = 1024 * 1024;
export const DEFAULT_MAX_BUFFER_BYTES = 40 * 1024 * 1024;
export const DEFAULT_MAX_BUFFER_FRAMES = 3_600;
export const MAX_WS_BUFFERED_BYTES = 16 * 1024 * 1024;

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
} as const;

/** Canonical Span-03 v2 retryable HTTP statuses (`spec/protocol/state_machine.json`). */
export const HTTP_RETRY_STATUSES = [429, 500, 502, 503, 504] as const;

/** Safe retryable HTTP statuses for `POST /v1/streams` stream creation (N3). */
const POST_CREATE_RETRY_STATUSES: readonly number[] = [429, 503];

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

export class OpenWatchError extends Error {
  readonly code: string;
  readonly status?: number;
  readonly retryable: boolean;
  readonly bodyCode?: string;

  constructor(
    message: string,
    code = "error",
    status?: number,
    retryable = false,
    bodyCode?: string,
  ) {
    super(message);
    this.name = "OpenWatchError";
    this.code = code;
    this.status = status;
    this.retryable = retryable;
    this.bodyCode = bodyCode;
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
      return "fatal_protocol";
    case 4402:
      return "fatal_credits";
    default:
      return "fatal_protocol";
  }
}

export type QuestionKind =
  | "yes_no"
  | "count"
  | "moment"
  | { choice: string[] }
  | { points: { heatmap: boolean } }
  | { boxes: { heatmap: boolean } };

export interface Question {
  id: string;
  text: string;
  type: QuestionKind;
}

export type FilterOptions = SignalOptions & {
  /** Optional explicit signal kind assertion (`event`, `state`, `count`, `location`). */
  signal?: "event" | "state" | "count" | "location";
  [key: string]: unknown;
};

export interface StreamConfig {
  verifierContext?: VerifierContext;
  model?: string;
  fps?: number;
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

export interface Answer {
  question: string;
  value: Record<string, unknown>;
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

export interface Vp9FrameInfo {
  profile: number;
  isKeyframe: boolean;
  showFrame: boolean;
  width?: number;
  height?: number;
}

/** Validate a single Span-03 v2 question against `spec/protocol/questions.json`. */
export function validateQuestion(q: unknown): Question {
  if (!q || typeof q !== "object" || Array.isArray(q)) {
    throw new OpenWatchError("question must be an object", "invalid_config");
  }
  const rec = q as Record<string, unknown>;
  if (typeof rec.id !== "string" || rec.id.trim().length === 0) {
    throw new OpenWatchError("question id must be a non-empty string", "invalid_config");
  }
  if (typeof rec.text !== "string" || rec.text.trim().length === 0) {
    throw new OpenWatchError(
      `question '${rec.id}' text must be a non-empty string`,
      "invalid_config",
    );
  }
  const t = rec.type;
  if (t === "yes_no" || t === "count" || t === "moment") {
    return { id: rec.id, text: rec.text, type: t };
  }
  if (t && typeof t === "object" && !Array.isArray(t)) {
    const typeObj = t as Record<string, unknown>;
    const keys = Object.keys(typeObj);
    if (keys.length === 1 && keys[0] === "choice") {
      const choices = typeObj.choice;
      if (!Array.isArray(choices) || choices.length < 2) {
        throw new OpenWatchError(
          `choice question '${rec.id}' must have at least 2 options`,
          "invalid_config",
        );
      }
      const seen = new Set<string>();
      for (const opt of choices) {
        if (typeof opt !== "string" || opt.trim().length === 0) {
          throw new OpenWatchError(
            `choice question '${rec.id}' options must be non-empty strings`,
            "invalid_config",
          );
        }
        if (seen.has(opt)) {
          throw new OpenWatchError(
            `choice question '${rec.id}' contains duplicate option '${opt}'`,
            "invalid_config",
          );
        }
        seen.add(opt);
      }
      return { id: rec.id, text: rec.text, type: { choice: choices as string[] } };
    }
    if (keys.length === 1 && (keys[0] === "points" || keys[0] === "boxes")) {
      const cfg = typeObj[keys[0]];
      if (
        !cfg ||
        typeof cfg !== "object" ||
        Array.isArray(cfg) ||
        typeof (cfg as Record<string, unknown>).heatmap !== "boolean"
      ) {
        throw new OpenWatchError(
          `${keys[0]} question '${rec.id}' must specify { heatmap: boolean }`,
          "invalid_config",
        );
      }
      const heatmap = (cfg as { heatmap: boolean }).heatmap;
      return {
        id: rec.id,
        text: rec.text,
        type: keys[0] === "points" ? { points: { heatmap } } : { boxes: { heatmap } },
      };
    }
  }
  throw new OpenWatchError(`question '${rec.id}' has unknown type`, "invalid_config");
}

/** Validate a Span-03 v2 stream configuration before sending any HTTP request. */
function prepareFilters(config: StreamConfig): FilterEngine {
  if (!config || typeof config !== "object") {
    throw new OpenWatchError("stream config must be an object", "invalid_config");
  }
  const rates = config.answers_per_s;
  if (
    rates !== undefined &&
    (!rates ||
      typeof rates !== "object" ||
      Array.isArray(rates) ||
      Object.entries(rates).some(
        ([k, v]) =>
          !["yes_no", "count", "choice", "points", "boxes", "moment"].includes(k) ||
          !Number.isInteger(v) ||
          v < 0 ||
          v > 255,
      ))
  ) {
    throw new OpenWatchError("invalid per-kind rates", "invalid_config");
  }
  if (config.fps !== undefined) {
    if (typeof config.fps !== "number" || !Number.isFinite(config.fps) || config.fps <= 0) {
      throw new OpenWatchError("fps must be a finite number > 0", "invalid_config");
    }
  }
  if (config.res !== undefined) {
    if (typeof config.res !== "number" || !Number.isFinite(config.res) || config.res <= 0) {
      throw new OpenWatchError("res must be a finite number > 0", "invalid_config");
    }
  }
  if (!Array.isArray(config.questions) || config.questions.length === 0) {
    throw new OpenWatchError("questions must be a non-empty array", "invalid_config");
  }
  const seenIds = new Set<string>();
  for (const q of config.questions) {
    const validated = validateQuestion(q);
    if (seenIds.has(validated.id)) {
      throw new OpenWatchError(`duplicate question id '${validated.id}'`, "invalid_config");
    }
    seenIds.add(validated.id);
  }
  // Also validate filters and signal construction eagerly so invalid filter options fail before POST.
  return new FilterEngine(config.questions, config.filters);
}

class BitReader {
  private bitPos = 0;

  constructor(private readonly data: Uint8Array) {}

  readBit(): number {
    const byteIdx = this.bitPos >> 3;
    if (byteIdx >= this.data.length) {
      throw new OpenWatchError("truncated VP9 header", "invalid_vp9");
    }
    const bitInByte = 7 - (this.bitPos & 7);
    this.bitPos += 1;
    return ((this.data[byteIdx] ?? 0) >> bitInByte) & 1;
  }

  readBits(n: number): number {
    let val = 0;
    for (let i = 0; i < n; i += 1) {
      val = (val << 1) | this.readBit();
    }
    return val;
  }
}

export function parseVp9Header(data: Uint8Array): Vp9FrameInfo {
  if (data.length === 0) {
    throw new OpenWatchError("empty VP9 frame", "invalid_vp9");
  }
  if (data.length > MAX_VP9_FRAME_BYTES) {
    throw new OpenWatchError(
      `VP9 frame exceeds ${MAX_VP9_FRAME_BYTES} byte limit (${data.length} bytes)`,
      "invalid_vp9",
    );
  }
  const r = new BitReader(data);
  if (r.readBits(2) !== 0b10) {
    throw new OpenWatchError("invalid VP9 frame marker (expected 0b10)", "invalid_vp9");
  }
  const profileLow = r.readBit();
  const profileHigh = r.readBit();
  const profile = (profileHigh << 1) | profileLow;
  if (profile === 3) {
    if (r.readBit() !== 0) {
      throw new OpenWatchError("invalid VP9 profile 3 reserved bit", "invalid_vp9");
    }
  }
  const showExisting = r.readBit() === 1;
  if (showExisting) {
    r.readBits(3);
    return { profile, isKeyframe: false, showFrame: true };
  }
  const isKeyframe = r.readBit() === 0;
  const showFrame = r.readBit() === 1;
  r.readBit(); // error_resilient_mode

  let width: number | undefined;
  let height: number | undefined;
  if (isKeyframe) {
    const s0 = r.readBits(8);
    const s1 = r.readBits(8);
    const s2 = r.readBits(8);
    if (s0 !== 0x49 || s1 !== 0x83 || s2 !== 0x42) {
      throw new OpenWatchError("invalid VP9 keyframe sync code", "invalid_vp9");
    }
    if (profile >= 2) {
      r.readBit();
    }
    const colorSpace = r.readBits(3);
    if (colorSpace !== 7) {
      r.readBit();
      if (profile === 1 || profile === 3) {
        r.readBits(2);
        r.readBit();
      }
    } else if (profile === 1 || profile === 3) {
      r.readBit();
    }
    width = r.readBits(16) + 1;
    height = r.readBits(16) + 1;
  }

  return { profile, isKeyframe, showFrame, width, height };
}

export function syntheticVp9Keyframe(
  width: number,
  height: number,
  payload: Uint8Array = new Uint8Array([0xaa, 0xbb]),
): Uint8Array {
  const w = Math.max(width, 1) - 1;
  const h = Math.max(height, 1) - 1;
  const bits: number[] = [1, 0, 0, 0, 0, 0, 1, 0];
  for (const b of [0x49, 0x83, 0x42]) {
    for (let i = 7; i >= 0; i -= 1) {
      bits.push((b >> i) & 1);
    }
  }
  bits.push(0, 0, 0, 0);
  for (let i = 15; i >= 0; i -= 1) {
    bits.push((w >> i) & 1);
  }
  for (let i = 15; i >= 0; i -= 1) {
    bits.push((h >> i) & 1);
  }
  while (bits.length % 8 !== 0) {
    bits.push(0);
  }
  const headerLen = bits.length / 8;
  const out = new Uint8Array(headerLen + payload.length);
  for (let i = 0; i < headerLen; i += 1) {
    let byte = 0;
    for (let j = 0; j < 8; j += 1) {
      byte = (byte << 1) | (bits[i * 8 + j] ?? 0);
    }
    out[i] = byte;
  }
  out.set(payload, headerLen);
  return out;
}

export function syntheticVp9Delta(payload: Uint8Array = new Uint8Array([0xcc, 0xdd])): Uint8Array {
  const out = new Uint8Array(2 + payload.length);
  out[0] = 0x86;
  out[1] = 0x00;
  out.set(payload, 2);
  return out;
}

export function encodeFrame(
  seq: number | bigint,
  vp9: Uint8Array,
  tMs: number | bigint = 0,
): Uint8Array {
  const seqBig = typeof seq === "bigint" ? seq : BigInt(seq);
  if (
    (typeof tMs === "number" && !Number.isSafeInteger(tMs)) ||
    tMs < 0 ||
    tMs > 0xffffffffffffffffn
  ) {
    throw new OpenWatchError("invalid t_ms", "invalid_config");
  }
  if (seqBig < 0n || seqBig > 0xffffffffffffffffn) {
    throw new OpenWatchError("seq must be >= 0", "invalid_config");
  }
  parseVp9Header(vp9);
  const out = new Uint8Array(FRAME_HEADER_BYTES + vp9.length);
  const view = new DataView(out.buffer);
  view.setBigUint64(0, seqBig, false);
  view.setBigUint64(8, BigInt(tMs), false);
  out.set(vp9, FRAME_HEADER_BYTES);
  return out;
}

export function decodeFrame(payload: Uint8Array): { seq: number; vp9: Uint8Array } {
  if (payload.length <= FRAME_HEADER_BYTES) {
    throw new OpenWatchError("v2 binary frame shorter than 16-byte frame header", "invalid_vp9");
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const seq = Number(view.getBigUint64(0, false));
  const vp9 = payload.subarray(FRAME_HEADER_BYTES);
  parseVp9Header(vp9);
  return { seq, vp9 };
}

export interface BufferedVp9Frame {
  tMs: number;
  seq: number;
  vp9: Uint8Array;
  isKeyframe: boolean;
}

export class Vp9ReplayBuffer {
  private frames: BufferedVp9Frame[] = [];
  private totalBytes = 0;
  private nextSeq = 0;
  private _serverAck = 0;
  private _clientAck = 0;
  private readonly maxFrames: number;
  private readonly maxBytes: number;

  constructor(opts?: { maxFrames?: number; maxBytes?: number }) {
    this.maxFrames = Math.max(opts?.maxFrames ?? DEFAULT_MAX_BUFFER_FRAMES, 1);
    this.maxBytes = Math.max(opts?.maxBytes ?? DEFAULT_MAX_BUFFER_BYTES, 1);
  }

  get serverAck(): number {
    return this._serverAck;
  }

  get clientAck(): number {
    return this._clientAck;
  }

  get length(): number {
    return this.frames.length;
  }

  push(vp9: Uint8Array, tMs = 0): number {
    const info = parseVp9Header(vp9);
    if (this.nextSeq === 0 && !info.isKeyframe) {
      throw new OpenWatchError("first frame (seq 0) must be a VP9 keyframe", "invalid_vp9");
    }
    const seq = this.nextSeq;
    this.nextSeq += 1;
    this.frames.push({ seq, tMs, vp9: new Uint8Array(vp9), isKeyframe: info.isKeyframe });
    this.totalBytes += vp9.length;
    this.enforceBounds();
    return seq;
  }

  applyServerAck(ackSeq: number): void {
    if (ackSeq > this._serverAck) {
      this._serverAck = ackSeq;
    }
    this.trimBelowKeyframeBoundary(this._serverAck);
  }

  recordResultReceived(seq: number): void {
    if (seq + 1 > this._clientAck) {
      this._clientAck = seq + 1;
    }
  }

  framesFrom(ackSeq: number): BufferedVp9Frame[] {
    if (this.frames.length === 0) {
      return [];
    }
    const pos = this.frames.findIndex((f) => f.seq >= ackSeq);
    if (pos < 0) {
      return [];
    }
    let startIdx = pos;
    if (!this.frames[pos]!.isKeyframe) {
      for (let i = pos - 1; i >= 0; i -= 1) {
        if (this.frames[i]!.isKeyframe) {
          startIdx = i;
          break;
        }
      }
    }
    // Invariant: never return a replay slice starting on a delta frame.
    if (!this.frames[startIdx]!.isKeyframe) {
      const nextKf = this.frames.findIndex((f, i) => i > startIdx && f.isKeyframe);
      if (nextKf < 0) {
        return [];
      }
      startIdx = nextKf;
    }
    return this.frames.slice(startIdx);
  }

  private trimBelowKeyframeBoundary(targetSeq: number): void {
    let trimBefore = targetSeq;
    const pos = this.frames.findIndex((f) => f.seq >= targetSeq);
    if (pos >= 0 && !this.frames[pos]!.isKeyframe) {
      for (let i = pos - 1; i >= 0; i -= 1) {
        if (this.frames[i]!.isKeyframe) {
          trimBefore = this.frames[i]!.seq;
          break;
        }
      }
    }
    let dropCount = 0;
    while (dropCount < this.frames.length && this.frames[dropCount]!.seq < trimBefore) {
      dropCount += 1;
    }
    if (dropCount > 0) {
      const removed = this.frames.splice(0, dropCount);
      for (const r of removed) {
        this.totalBytes -= r.vp9.length;
      }
    }
  }

  private enforceBounds(): void {
    while (
      (this.frames.length > this.maxFrames || this.totalBytes > this.maxBytes) &&
      this.frames.length > 0
    ) {
      const nextKf = this.frames.findIndex((f, i) => i > 0 && f.isKeyframe);
      if (nextKf > 0) {
        const removed = this.frames.splice(0, nextKf);
        for (const r of removed) {
          this.totalBytes -= r.vp9.length;
        }
      } else if (this.frames.length === 1 && this.frames[0]!.isKeyframe) {
        // Keep a single keyframe even if it alone exceeds maxBytes.
        break;
      } else {
        // P7: Single GOP exceeds cap with no later keyframe — clear cleanly rather than
        // dropping the keyframe and leaving an undecodable delta frame at the head.
        this.frames.length = 0;
        this.totalBytes = 0;
        break;
      }
    }
  }
}

function attachWsUrl(
  wsUrl: string,
  token: string,
  ack: number,
  imageBase = 0,
  imageElapsedMs = 0,
): string {
  const url = new URL(wsUrl);
  url.searchParams.set("token", token);
  url.searchParams.set("ack", String(ack));
  if (imageBase > 0) {
    url.searchParams.set("image_base", String(imageBase));
    url.searchParams.set("image_elapsed_ms", String(imageElapsedMs));
  } else {
    url.searchParams.delete("image_base");
    url.searchParams.delete("image_elapsed_ms");
  }
  return url.toString();
}

function raiseForHttpStatus(status: number, ok: boolean, text: string): void {
  if (ok) {
    return;
  }
  let bodyCode: string | undefined;
  let message = text.trim() || `HTTP ${status}`;
  try {
    const parsed = JSON.parse(text) as Record<string, unknown>;
    if (typeof parsed.error === "string") {
      bodyCode = parsed.error;
    } else if (
      parsed.error &&
      typeof parsed.error === "object" &&
      typeof (parsed.error as Record<string, unknown>).code === "string"
    ) {
      bodyCode = (parsed.error as Record<string, unknown>).code as string;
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

function questionToWatch(q: Question): Watch {
  if (q.type === "yes_no") return coerceWatch({ name: q.id, text: q.text, type: "yes_no" });
  if (q.type === "count") return coerceWatch({ name: q.id, text: q.text, type: "number" });
  if (q.type === "moment") return coerceWatch({ name: q.id, text: q.text, type: "moment" });
  if ("choice" in q.type) {
    return coerceWatch({ name: q.id, text: q.text, type: "choice", options: q.type.choice });
  }
  if ("points" in q.type) return coerceWatch({ name: q.id, text: q.text, type: "point" });
  return coerceWatch({ name: q.id, text: q.text, type: "box" });
}

function camelKey(key: string): string {
  return key.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());
}

function normalizeFilterOptions(raw?: FilterOptions): {
  signalKind?: "event" | "state" | "count" | "location";
  opts: SignalOptions;
} {
  if (!raw) {
    return { opts: {} };
  }
  let signalKind: "event" | "state" | "count" | "location" | undefined;
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(raw)) {
    if (v === undefined) continue;
    if (k === "signal") {
      signalKind = v as "event" | "state" | "count" | "location";
      continue;
    }
    out[camelKey(k)] = v;
  }
  return { signalKind, opts: out };
}

const ANSWER_VALUE_KEYS = ["yes_no", "count", "choice", "moment", "points", "boxes"] as const;
type AnswerValueKey = (typeof ANSWER_VALUE_KEYS)[number];

function expectedAnswerKey(kind: QuestionKind): AnswerValueKey {
  if (typeof kind === "string") {
    return kind;
  }
  if ("choice" in kind) {
    return "choice";
  }
  if ("points" in kind) {
    return "points";
  }
  return "boxes";
}

function validateAndParseAnswer(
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
  // N19: default missing confidence to 0.0 so min_conf filters are never bypassed.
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
    value: v,
    confidence,
    heatmap: (ans.heatmap as Heatmap | null | undefined) ?? null,
  };
}

function answerToObservation(t: number, ans: Answer): Observation {
  const v = ans.value;
  if ("yes_no" in v) {
    return observation({
      t,
      name: ans.question,
      kind: "yes_no",
      value: v.yes_no,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  if ("count" in v) {
    return observation({
      t,
      name: ans.question,
      kind: "number",
      value: v.count,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  if ("choice" in v) {
    return observation({
      t,
      name: ans.question,
      kind: "choice",
      value: v.choice,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  if ("moment" in v) {
    const fired = v.moment as boolean;
    return observation({
      t,
      name: ans.question,
      kind: "moment",
      value: fired,
      fired,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  if ("points" in v) {
    const pts = v.points as Array<{ x: number; y: number }>;
    const first = pts[0];
    return observation({
      t,
      name: ans.question,
      kind: "point",
      value: pts,
      where: first ? { point: [first.x, first.y], box: null } : null,
      source: "span-03",
      conf: ans.confidence,
    });
  }
  const bxs = v.boxes as Array<{ x0: number; y0: number; x1: number; y1: number }>;
  const first = bxs[0];
  return observation({
    t,
    name: ans.question,
    kind: "box",
    value: bxs,
    where: first ? { point: null, box: [first.x0, first.y0, first.x1, first.y1] } : null,
    source: "span-03",
    conf: ans.confidence,
  });
}

/**
 * Integrated Span-03 v2 client-side filter & timeline engine.
 *
 * Maps v2 questions to watches/signals, parses snake_case or camelCase filter options,
 * evaluates incoming v2 frame results (or raw observations), and tracks timeline & values.
 */
export class FilterEngine {
  readonly timeline = new Timeline();
  private readonly signals = new SignalSet();

  constructor(questions: Question[], filters?: Record<string, FilterOptions>) {
    const knownIds = new Set(questions.map((q) => q.id));
    for (const key of Object.keys(filters ?? {})) {
      if (!knownIds.has(key)) {
        throw new OpenWatchError(
          `filter references unknown question id '${key}'`,
          "invalid_config",
        );
      }
    }
    for (const rawQ of questions) {
      const q = validateQuestion(rawQ);
      const { signalKind, opts } = normalizeFilterOptions(filters?.[q.id]);
      try {
        const watch = questionToWatch(q);
        let sig: Signal;
        if (signalKind === "event") {
          sig = new EventSignal(watch, opts);
        } else if (signalKind === "state") {
          sig = new StateSignal(watch, opts);
        } else if (signalKind === "count") {
          sig = new CountSignal(watch, opts);
        } else if (signalKind === "location") {
          sig = new LocationSignal(watch, opts);
        } else {
          sig = signalFor(watch, opts);
        }
        this.signals.add(sig);
      } catch (err) {
        if (err instanceof OpenWatchError) {
          throw err;
        }
        throw new OpenWatchError(
          err instanceof Error ? err.message : String(err),
          "invalid_config",
        );
      }
    }
  }

  getSignal(id: string): Signal | undefined {
    return this.signals.get(id);
  }

  get values(): Record<string, unknown> {
    const out: Record<string, unknown> = {};
    for (const signal of this.signals) {
      if (signal instanceof StateSignal) {
        out[signal.name] = signal.value;
      } else if (signal instanceof EventSignal) {
        out[signal.name] = signal.lastFired;
      } else if (signal instanceof CountSignal) {
        out[signal.name] = signal.value;
      } else if (signal instanceof LocationSignal) {
        out[signal.name] = signal.watch.type === "point" ? signal.point : signal.box;
      }
    }
    return out;
  }

  private readonly suppressed = new Set<string>();

  private hiddenEnd(event: SignalEvent): boolean {
    return (
      event instanceof StateEnded && this.suppressed.delete(JSON.stringify([event.name, event.id]))
    );
  }

  async processVerified(result: FrameResult, context: VerifierContext): Promise<SignalEvent[]> {
    const accepted: SignalEvent[] = [];
    for (const answer of result.answers ?? []) {
      const observation = answerToObservation(result.t, answer);
      for (let event of this.observe(observation)) {
        if (this.hiddenEnd(event)) continue;
        const signal = this.signals.get(event.name);
        if (signal?.verifier && (event instanceof StateStarted || event instanceof EventFired)) {
          let verdict;
          try {
            verdict = await signal.verifier(event, context);
            if (typeof verdict?.passed !== "boolean")
              throw new TypeError("invalid verification result");
          } catch (err) {
            throw new OpenWatchError(
              "Verification failed for " + event.name + ": " + String(err),
              "verification_error",
            );
          }
          if (signal.requireVerification && !verdict.passed) {
            if (event instanceof StateStarted)
              this.suppressed.add(JSON.stringify([event.name, event.id]));
            continue;
          }
          event = withVerification(event, verdict);
        }
        this.timeline.addEvent(event);
        accepted.push(event);
      }
    }
    return accepted;
  }

  processObservation(obs: Observation, opts?: { gate?: boolean }): SignalEvent[] {
    if (this.signals.get(obs.name)?.verifier)
      throw new OpenWatchError(
        "use await processVerified(result, context) with verified signals",
        "invalid_config",
      );
    const events = this.observe(obs, opts);
    for (const event of events) this.timeline.addEvent(event);
    return events;
  }

  private observe(obs: Observation, opts?: { gate?: boolean }): SignalEvent[] {
    const applyGate = opts?.gate !== false;
    this.timeline.addObservation(obs);
    const signal = this.signals.get(obs.name);
    if (!signal) {
      return [];
    }
    const emitted: SignalEvent[] = [];
    for (const ev of signal.update(obs)) {
      if (
        applyGate &&
        ev instanceof EventFired &&
        signal instanceof EventSignal &&
        !signal.admit(ev.t)
      ) {
        continue;
      }
      emitted.push(ev);
    }
    return emitted;
  }

  processResult(result: FrameResult, opts?: { gate?: boolean }): SignalEvent[] {
    const emitted: SignalEvent[] = [];
    for (const ans of result.answers ?? []) {
      const obs = answerToObservation(result.t, ans);
      emitted.push(...this.processObservation(obs, opts));
    }
    return emitted;
  }

  finish(reason = "stream_ended"): SignalEvent[] {
    const emitted: SignalEvent[] = [];
    for (const ev of this.signals.finish(reason)) {
      if (this.hiddenEnd(ev)) continue;
      this.timeline.addEvent(ev);
      emitted.push(ev);
    }
    return emitted;
  }
}

function parseServerMessage(raw: string): Record<string, unknown> {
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

function extractFatalHandshakeError(event: Event): OpenWatchError | null {
  const ev = event as unknown as {
    message?: unknown;
    reason?: unknown;
    status?: unknown;
    statusCode?: unknown;
    error?: unknown;
  };
  const errObj =
    ev.error && typeof ev.error === "object"
      ? (ev.error as {
          message?: unknown;
          status?: unknown;
          statusCode?: unknown;
          cause?: unknown;
        })
      : null;
  const causeObj =
    errObj?.cause && typeof errObj.cause === "object"
      ? (errObj.cause as { message?: unknown; status?: unknown; statusCode?: unknown })
      : null;

  const numericCandidates = [
    ev.status,
    ev.statusCode,
    errObj?.status,
    errObj?.statusCode,
    causeObj?.status,
    causeObj?.statusCode,
  ];
  let status: number | null = null;
  for (const cand of numericCandidates) {
    if (typeof cand === "number" && Number.isInteger(cand)) {
      status = cand;
      break;
    }
  }

  const textParts = [ev.message, ev.reason, errObj?.message, causeObj?.message].filter(
    (s): s is string => typeof s === "string" && s.trim().length > 0,
  );
  const combined = textParts.join("; ");

  if (status === null && combined.length > 0) {
    const match =
      /(?:HTTP(?:\/[\d.]+)?|status(?:\s+code)?|unexpected\s+server\s+response)\s*:?\s*(401|402|403|404|409)\b/i.exec(
        combined,
      ) ?? /^\s*(401|402|403|404|409)\b/.exec(combined);
    if (match?.[1]) {
      status = Number.parseInt(match[1], 10);
    }
  }

  if (status === 401 || status === 403) {
    return new OpenWatchError(
      combined || `WebSocket handshake HTTP ${status}`,
      "fatal_auth",
      status,
      false,
    );
  }
  if (status === 404) {
    return new OpenWatchError(
      combined || "WebSocket handshake HTTP 404",
      "fatal_not_found",
      404,
      false,
    );
  }
  if (status === 402) {
    return new OpenWatchError(
      combined || "WebSocket handshake HTTP 402",
      "fatal_credits",
      402,
      false,
    );
  }
  if (status === 409) {
    return new OpenWatchError(
      combined || "WebSocket handshake HTTP 409",
      "fatal_conflict",
      409,
      false,
    );
  }
  return null;
}

function validateAckSeq(msg: Record<string, unknown>): number {
  if (typeof msg.seq !== "number" || !Number.isInteger(msg.seq) || msg.seq < 0) {
    throw new OpenWatchError(
      "malformed server ack message: seq must be a non-negative integer",
      "fatal_protocol",
    );
  }
  return msg.seq;
}

export class Stream {
  readonly streamId: string;
  private readonly filterEngine: FilterEngine;
  private readonly questionKinds = new Map<string, AnswerValueKey>();
  private ws: WebSocket;
  private readonly replay = new Vp9ReplayBuffer();
  private readonly queue: Array<FrameResult | Error | null> = [];
  private readonly waiters: Array<(val: FrameResult | Error | null) => void> = [];
  private readonly eventQueue: Array<SignalEvent | null> = [];
  private readonly eventWaiters: Array<(val: SignalEvent | null) => void> = [];
  private readonly pendingImages: Uint8Array[] = [];
  private ackTimer: ReturnType<typeof setInterval> | null = null;
  private lastSentAck = 0;
  private nextImageSeq = 0;
  private _state: StreamState = "open";
  private _error: OpenWatchError | null = null;
  private signalsFinished = false;
  private reconnecting = false;
  private awaitingReplayAck = false;
  private reconnectDeadline: number | null = null;
  private lastAttachedAt = Date.now();
  private preDropClientAck = 0;
  private preDropServerAck = 0;
  private pendingReconnectWs: WebSocket | null = null;
  private drainResolve: (() => void) | null = null;
  private deleted = false;
  private closePromise: Promise<void> | null = null;
  private readonly wsConnectTimeoutMs: number;
  private readonly endDrainTimeoutMs: number;

  constructor(
    private readonly client: OpenWatch,
    private readonly meta: {
      id: string;
      wsUrl: string;
      token: string;
      holdSeconds: number;
      fps: number;
      questions?: Question[];
      verifierContext?: VerifierContext;
      model?: string;
      engine: FilterEngine;
      initialServerAck?: number;
      wsConnectTimeoutMs?: number;
      endDrainTimeoutMs?: number;
    },
    ws: WebSocket,
  ) {
    this.streamId = meta.id;
    this.ws = ws;
    this.lastAttachedAt = Date.now();
    this.wsConnectTimeoutMs = meta.wsConnectTimeoutMs ?? TIMEOUTS_S.ws_connect * 1000;
    this.endDrainTimeoutMs = meta.endDrainTimeoutMs ?? TIMEOUTS_S.end_drain * 1000;
    this.filterEngine = meta.engine;
    for (const q of meta.questions ?? []) {
      this.questionKinds.set(q.id, expectedAnswerKey(q.type));
    }
    if (meta.initialServerAck !== undefined && meta.initialServerAck > 0) {
      this.replay.applyServerAck(meta.initialServerAck);
    }
    this.bindSocket(ws);
    this.ackTimer = setInterval(() => {
      if (this._state !== "open" || this.ws.readyState !== WebSocket.OPEN) {
        return;
      }
      const cur = this.replay.clientAck;
      if (cur > this.lastSentAck) {
        try {
          this.ws.send(JSON.stringify({ type: "ack", seq: cur }));
          this.lastSentAck = cur;
        } catch {
          // Ignore send errors on closing socket.
        }
      }
    }, TIMEOUTS_S.ack_interval * 1000);
  }

  get state(): StreamState {
    return this._state;
  }

  get error(): OpenWatchError | null {
    return this._error;
  }

  get timeline(): Timeline {
    return this.filterEngine.timeline;
  }

  get serverAck(): number {
    return this.replay.serverAck;
  }

  private readonly drops = new Map<string, number>();

  /** Cumulative image drops reported by ingress, grouped by reason. */
  get droppedFrames(): Readonly<Record<string, number>> {
    return Object.fromEntries(this.drops);
  }

  get clientAck(): number {
    return this.replay.clientAck;
  }

  /** Snapshot of current filtered values per question (`stream.values`). */
  get values(): Record<string, unknown> {
    return this.filterEngine.values;
  }

  private assertSendable(): void {
    if (this._state === "failed") {
      throw this._error ?? new OpenWatchError("stream has failed", "transport_error");
    }
    if (this._state === "closed" || this._state === "closing") {
      throw new OpenWatchError("stream is closed", "closed");
    }
  }

  private readonly startedAt = performance.now();
  private readonly timestamps = new Map<number, number>();
  private lastMs = -1;

  private elapsedMs(): number {
    return Math.floor(performance.now() - this.startedAt);
  }

  private recordTime(seq: number, tMs: number): void {
    this.lastMs = tMs;
    this.timestamps.set(seq, tMs);
    this.timestamps.delete(seq - DEFAULT_MAX_BUFFER_FRAMES);
  }

  sendVp9(vp9: Uint8Array, tMs = Math.max(this.lastMs + 1, this.elapsedMs())): number {
    this.assertSendable();
    if (this.ws.readyState === WebSocket.OPEN && this.ws.bufferedAmount > MAX_WS_BUFFERED_BYTES) {
      throw new OpenWatchError(
        "WebSocket send buffer full (backpressure)",
        "backpressure",
        undefined,
        true,
      );
    }
    if (!Number.isSafeInteger(tMs) || tMs <= this.lastMs) {
      throw new OpenWatchError("t_ms must be a strictly increasing integer", "invalid_config");
    }
    const seq = this.replay.push(vp9, tMs);
    this.recordTime(seq, tMs);
    const wire = encodeFrame(seq, vp9, tMs);
    // While reconnecting or awaiting the server's initial reconnect ack, buffer only;
    // the reconnect replay sends every buffered frame once in strict sequence order.
    if (!this.reconnecting && !this.awaitingReplayAck && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(wire);
    }
    return seq;
  }

  /**
   * Push a raw JPEG/PNG/WebP image frame to an ingress edge transcoder (e.g. `span-ingress`).
   *
   * Skips local VP9 header validation so the edge container transcodes frames to VP9.
   * Frames sent during a reconnect are queued (bounded by `LIMITS.max_outbound_queue`)
   * and flushed in FIFO order upon reattach.
   */
  sendImage(imageBytes: Uint8Array): number {
    this.assertSendable();
    if (imageBytes.byteLength === 0) {
      throw new OpenWatchError("image payload must not be empty", "invalid_config");
    }
    if (this.ws.readyState === WebSocket.OPEN && this.ws.bufferedAmount > MAX_WS_BUFFERED_BYTES) {
      throw new OpenWatchError(
        "WebSocket send buffer full (backpressure)",
        "backpressure",
        undefined,
        true,
      );
    }
    if (
      (this.reconnecting ||
        this.awaitingReplayAck ||
        this.ws.readyState !== WebSocket.OPEN ||
        this.pendingImages.length > 0) &&
      this.pendingImages.length >= LIMITS.max_outbound_queue
    ) {
      throw new OpenWatchError(
        "outbound image queue full (backpressure)",
        "backpressure",
        undefined,
        true,
      );
    }
    const seq = this.nextImageSeq;
    this.nextImageSeq += 1;
    this.recordTime(seq, this.elapsedMs());
    if (
      !this.reconnecting &&
      !this.awaitingReplayAck &&
      this.ws.readyState === WebSocket.OPEN &&
      this.pendingImages.length === 0
    ) {
      this.ws.send(imageBytes);
    } else {
      this.pendingImages.push(new Uint8Array(imageBytes));
    }
    return seq;
  }

  async receive(timeoutMs?: number): Promise<FrameResult | null> {
    const next = await this.nextItem(timeoutMs);
    if (next instanceof Error) {
      throw next;
    }
    return next;
  }

  async receiveEvent(timeoutMs?: number): Promise<SignalEvent | null> {
    if (this.eventQueue.length > 0) {
      return this.eventQueue.shift()!;
    }
    if (this._state === "closed" || this._state === "failed") {
      return null;
    }
    return new Promise((resolve) => {
      let timer: ReturnType<typeof setTimeout> | null = null;
      const wrapped = (val: SignalEvent | null) => {
        if (timer !== null) clearTimeout(timer);
        resolve(val);
      };
      this.eventWaiters.push(wrapped);
      if (timeoutMs !== undefined) {
        timer = setTimeout(() => {
          const idx = this.eventWaiters.indexOf(wrapped);
          if (idx >= 0) this.eventWaiters.splice(idx, 1);
          resolve(null);
        }, timeoutMs);
      }
    });
  }

  async *events(): AsyncGenerator<SignalEvent, void, void> {
    while (true) {
      const ev = await this.receiveEvent();
      if (ev === null) return;
      yield ev;
    }
  }

  async close(opts?: { drainTimeoutMs?: number }): Promise<void> {
    if (this.closePromise !== null) {
      return this.closePromise;
    }
    this.closePromise = this.doClose(opts?.drainTimeoutMs ?? this.endDrainTimeoutMs);
    return this.closePromise;
  }

  private async doClose(drainTimeoutMs: number): Promise<void> {
    this.clearAckTimer();

    if (this.pendingReconnectWs !== null) {
      try {
        this.pendingReconnectWs.close(1000);
      } catch {
        // Ignore close errors.
      }
      this.pendingReconnectWs = null;
    }

    if (this._state === "open" || this._state === "reconnecting") {
      this._state = "closing";
      if (this.ws.readyState === WebSocket.OPEN) {
        const drainPromise = new Promise<void>((resolve) => {
          let settled = false;
          const done = () => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            if (this.drainResolve === done) {
              this.drainResolve = null;
            }
            resolve();
          };
          const timer = setTimeout(done, Math.max(0, drainTimeoutMs));
          this.drainResolve = done;
        });

        try {
          this.ws.send(JSON.stringify({ type: "end" }));
          await drainPromise;
        } catch {
          this.transitionFailed(new OpenWatchError("failed to send end", "transport_error"));
        }
      }
      try {
        if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
          this.ws.close(1000);
        }
      } catch {
        // Ignore close errors.
      }
      this.transitionClosed();
    } else {
      try {
        if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
          this.ws.close(1000);
        }
      } catch {
        // Ignore close errors.
      }
    }

    if (!this.deleted) {
      this.deleted = true;
      await this.client.deleteStreamBestEffort(this.streamId).catch(() => {});
    }
  }

  private clearAckTimer(): void {
    if (this.ackTimer !== null) {
      clearInterval(this.ackTimer);
      this.ackTimer = null;
    }
  }

  private finishSignalsOnce(reason: string): void {
    if (this.signalsFinished) return;
    this.signalsFinished = true;
    for (const ev of this.filterEngine.finish(reason)) {
      this.pushEvent(ev);
    }
  }

  private transitionClosed(): void {
    if (this._state === "closed" || this._state === "failed") {
      return;
    }
    this._state = "closed";
    this.clearAckTimer();
    this.finishSignalsOnce("stream_ended");
    while (this.waiters.length > 0) {
      this.waiters.shift()!(null);
    }
    while (this.eventWaiters.length > 0) {
      this.eventWaiters.shift()!(null);
    }
    if (this.drainResolve !== null) {
      this.drainResolve();
    }
  }

  private transitionFailed(err: OpenWatchError): void {
    if (this._state === "closed" || this._state === "failed") {
      return;
    }
    this._state = "failed";
    this._error = err;
    this.clearAckTimer();
    try {
      if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
        this.ws.close(1000);
      }
    } catch {
      // Ignore close errors.
    }
    if (this.waiters.length > 0) {
      while (this.waiters.length > 0) {
        this.waiters.shift()!(err);
      }
    } else {
      this.pushItem(err);
    }
    while (this.eventWaiters.length > 0) {
      this.eventWaiters.shift()!(null);
    }
    if (this.drainResolve !== null) {
      this.drainResolve();
    }
  }

  signal(id: string): Signal {
    const signal = this.filterEngine.getSignal(id);
    if (!signal) throw new OpenWatchError("unknown question " + id, "invalid_config");
    return signal;
  }

  private pushEvent(ev: SignalEvent): void {
    const waiter = this.eventWaiters.shift();
    if (waiter) {
      waiter(ev);
      return;
    }
    // After close there can only be one final end per active signal.
    if (!this.signalsFinished && this.eventQueue.length >= LIMITS.max_event_queue) {
      const index = this.eventQueue.findIndex((e) => !(e instanceof StateEnded));
      if (index < 0 && !(ev instanceof StateEnded)) return;
      if (index < 0) {
        this.transitionFailed(new OpenWatchError("undelivered state endings", "queue_full"));
        return;
      }
      this.eventQueue.splice(index, 1);
    }
    this.eventQueue.push(ev);
  }

  private pushItem(item: FrameResult | Error | null): void {
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter(item);
      return;
    }
    if (item === null) {
      return;
    }
    if (this.queue.length >= LIMITS.max_result_queue) {
      // P8: bound queue at 1024 while always preserving terminal errors.
      this.queue.shift();
    }
    this.queue.push(item);
  }

  private nextItem(timeoutMs?: number): Promise<FrameResult | Error | null> {
    if (this.queue.length > 0) {
      return Promise.resolve(this.queue.shift()!);
    }
    if (this._state === "failed") {
      return Promise.resolve(
        this._error ?? new OpenWatchError("stream has failed", "transport_error"),
      );
    }
    if (this._state === "closed") {
      return Promise.resolve(null);
    }
    return new Promise((resolve) => {
      let timer: ReturnType<typeof setTimeout> | null = null;
      const wrapped = (val: FrameResult | Error | null) => {
        if (timer !== null) {
          clearTimeout(timer);
        }
        resolve(val);
      };
      this.waiters.push(wrapped);
      if (timeoutMs !== undefined) {
        timer = setTimeout(() => {
          const idx = this.waiters.indexOf(wrapped);
          if (idx >= 0) {
            this.waiters.splice(idx, 1);
          }
          resolve(null);
        }, timeoutMs);
      }
    });
  }

  private async handleServerText(raw: string): Promise<void> {
    let msg: Record<string, unknown>;
    try {
      msg = parseServerMessage(raw);
    } catch (err) {
      this.transitionFailed(
        err instanceof OpenWatchError ? err : new OpenWatchError(String(err), "fatal_protocol"),
      );
      return;
    }

    try {
      if (msg.type === "ack") {
        const ackSeq = validateAckSeq(msg);
        this.replay.applyServerAck(ackSeq);
        if (this.reconnectDeadline !== null && ackSeq > this.preDropServerAck) {
          // Forward progress made: clear persistent reconnect deadline (P3).
          this.reconnectDeadline = null;
        }
      } else if (msg.type === "dropped") {
        const { count, reason } = msg;
        if (
          typeof reason !== "string" ||
          typeof count !== "number" ||
          !Number.isSafeInteger(count) ||
          count <= 0
        ) {
          throw new OpenWatchError("invalid dropped notification", "fatal_protocol");
        }
        this.drops.set(reason, (this.drops.get(reason) ?? 0) + count);
      } else if (msg.type === "result") {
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
          answers = msg.answers.map((a) => validateAndParseAnswer(a, this.questionKinds));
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

        // P4: drop duplicate results with seq < clientAck BEFORE delivery and BEFORE filter evaluation.
        if (seq < this.replay.clientAck) {
          return;
        }
        const result: FrameResult = {
          type: "result",
          seq,
          ...(input === undefined ? {} : { client_seq: input }),
          t: (this.timestamps.get(input ?? seq) ?? this.elapsedMs()) / 1000,
          answers,
          error: msg.error,
          latency_ms: msg.latency_ms,
        };
        const emitted = await this.filterEngine.processVerified(
          result,
          this.meta.verifierContext ?? {
            weight: this.meta.model ?? DEFAULT_MODEL,
            ask: async () => {
              throw new OpenWatchError(
                "question verification needs a verifierContext with ask()",
                "invalid_config",
              );
            },
          },
        );
        if (this._state === "failed" || this._state === "closed") return;
        this.replay.recordResultReceived(seq);
        if (this.reconnectDeadline !== null && this.replay.clientAck > this.preDropClientAck) {
          // Forward progress made: clear persistent reconnect deadline (P3).
          this.reconnectDeadline = null;
        }

        for (const ev of emitted) {
          this.pushEvent(ev);
        }
        this.pushItem(result);
      } else if (msg.type === "ended") {
        this.transitionClosed();
      } else if (msg.type === "error") {
        const errCode = typeof msg.code === "string" ? msg.code : "fatal_protocol";
        const errMsg = typeof msg.message === "string" ? msg.message : "server error";
        this.transitionFailed(new OpenWatchError(errMsg, errCode));
      } else {
        // N7: forward-compatible — ignore valid JSON objects with unrecognized string type.
        return;
      }
    } catch (err) {
      this.transitionFailed(
        err instanceof OpenWatchError ? err : new OpenWatchError(String(err), "fatal_protocol"),
      );
    }
  }

  private bindSocket(ws: WebSocket): void {
    // Keep messages and socket closure ordered while an async verifier is running.
    let pending = Promise.resolve();
    let backlog = 0;
    ws.addEventListener("message", (event) => {
      if (ws !== this.ws || this._state === "failed" || this._state === "closed") return;
      if (backlog >= LIMITS.max_result_queue) {
        this.transitionFailed(new OpenWatchError("verification backlog exceeded", "queue_full"));
        return;
      }
      backlog++;
      pending = pending.then(async () => {
        backlog--;
        if (ws !== this.ws || this._state === "closed" || this._state === "failed") {
          return;
        }
        if (typeof event.data !== "string") {
          return;
        }
        await this.handleServerText(event.data);
      });
    });

    ws.addEventListener("close", (event) => {
      void pending.then(() => {
        if (ws !== this.ws) {
          return;
        }
        if (this._state === "closing") {
          if (classifyCloseCode(event.code) === "clean_end") {
            this.transitionClosed();
          } else {
            this.transitionFailed(
              new OpenWatchError(
                `WebSocket closed during drain (${event.code})`,
                "transport_error",
              ),
            );
          }
          return;
        }
        if (this._state === "closed" || this._state === "failed") {
          return;
        }
        const action = classifyCloseCode(event.code);
        if (action === "clean_end") {
          this.transitionClosed();
          return;
        }
        if (action === "reconnect") {
          void this.reconnect();
          return;
        }
        this.transitionFailed(
          new OpenWatchError(event.reason || `WebSocket closed with code ${event.code}`, action),
        );
      });
    });
  }

  private async reconnect(): Promise<void> {
    if (
      this.reconnecting ||
      this._state === "closing" ||
      this._state === "closed" ||
      this._state === "failed"
    ) {
      return;
    }
    this.reconnecting = true;
    this.awaitingReplayAck = true;
    this._state = "reconnecting";

    const holdMs = Math.max(this.meta.holdSeconds, 0) * 1000;
    const now = Date.now();
    // N4: clear stale reconnectDeadline if stream remained attached for >= hold_seconds.
    if (this.reconnectDeadline !== null && now - this.lastAttachedAt >= holdMs) {
      this.reconnectDeadline = null;
    }
    // P3 & P17: single persistent deadline (first_drop + hold_seconds) with NO 5s floor.
    // Does not reset on reattach ack unless forward progress is made.
    if (this.reconnectDeadline === null) {
      this.reconnectDeadline = now + holdMs;
      this.preDropClientAck = this.replay.clientAck;
      this.preDropServerAck = this.replay.serverAck;
    }
    const deadline = this.reconnectDeadline;
    let attempt = 0;

    try {
      while (Date.now() < deadline && this._state === "reconnecting") {
        attempt += 1;
        const delay = Math.min(200 * 2 ** Math.min(attempt - 1, 4), 3000);
        const remainingBeforeSleep = deadline - Date.now();
        if (remainingBeforeSleep <= 0) {
          break;
        }
        await new Promise((r) => setTimeout(r, Math.min(delay, remainingBeforeSleep)));
        if (this._state !== "reconnecting" || Date.now() >= deadline) {
          break;
        }
        const remainingForAttempt = deadline - Date.now();
        if (remainingForAttempt <= 0) {
          break;
        }
        const url = attachWsUrl(
          this.meta.wsUrl,
          this.meta.token,
          this.replay.clientAck,
          this.nextImageSeq - this.pendingImages.length,
          this.elapsedMs(),
        );
        const outcome = await this.attemptReconnect(
          url,
          Math.min(this.wsConnectTimeoutMs, remainingForAttempt),
        );
        if (outcome.kind === "reconnected") {
          return;
        }
        if (outcome.kind === "clean_end") {
          this.transitionClosed();
          return;
        }
        if (outcome.kind === "fatal") {
          this.transitionFailed(outcome.error);
          return;
        }
      }
      if (this._state === "reconnecting") {
        this.transitionFailed(
          new OpenWatchError("failed to reconnect within hold_seconds", "transport_error"),
        );
      }
    } finally {
      this.reconnecting = false;
    }
  }

  private attemptReconnect(
    url: string,
    attemptTimeoutMs: number,
  ): Promise<
    | { kind: "reconnected" }
    | { kind: "clean_end" }
    | { kind: "fatal"; error: OpenWatchError }
    | { kind: "retry" }
  > {
    return new Promise((resolve) => {
      let settled = false;
      const ws = new WebSocket(url);
      this.pendingReconnectWs = ws;

      const cleanup = () => {
        clearTimeout(timer);
        if (this.pendingReconnectWs === ws) {
          this.pendingReconnectWs = null;
        }
        ws.removeEventListener("message", onMessage);
        ws.removeEventListener("close", onClose);
        ws.removeEventListener("error", onError);
      };

      const finish = (
        result:
          | { kind: "reconnected" }
          | { kind: "clean_end" }
          | { kind: "fatal"; error: OpenWatchError }
          | { kind: "retry" },
      ) => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(result);
      };

      const timer = setTimeout(
        () => {
          try {
            ws.close();
          } catch {
            // Ignore close errors on timeout.
          }
          finish({ kind: "retry" });
        },
        Math.max(attemptTimeoutMs, 1),
      );

      const onMessage = (event: MessageEvent) => {
        if (typeof event.data !== "string") {
          return;
        }
        let msg: Record<string, unknown>;
        try {
          msg = parseServerMessage(event.data);
        } catch (err) {
          try {
            ws.close(1000);
          } catch {
            // ignore
          }
          finish({
            kind: "fatal",
            error:
              err instanceof OpenWatchError
                ? err
                : new OpenWatchError(String(err), "fatal_protocol"),
          });
          return;
        }

        if (msg.type === "ack") {
          let ackSeq: number;
          try {
            ackSeq = validateAckSeq(msg);
          } catch (err) {
            try {
              ws.close(1000);
            } catch {
              // ignore
            }
            finish({
              kind: "fatal",
              error:
                err instanceof OpenWatchError
                  ? err
                  : new OpenWatchError(String(err), "fatal_protocol"),
            });
            return;
          }
          if (settled) return;
          if (this._state !== "reconnecting") {
            try {
              ws.close(1000);
            } catch {
              // ignore
            }
            finish({ kind: "clean_end" });
            return;
          }
          settled = true;
          cleanup();
          this.ws = ws;
          this.lastAttachedAt = Date.now();
          this._state = "open";
          this.bindSocket(ws);
          this.replay.applyServerAck(ackSeq);
          if (this.reconnectDeadline !== null && ackSeq > this.preDropServerAck) {
            // Forward progress made: clear persistent reconnect deadline (P3).
            this.reconnectDeadline = null;
          }
          for (const frame of this.replay.framesFrom(ackSeq)) {
            if (ws.readyState === WebSocket.OPEN) {
              ws.send(encodeFrame(frame.seq, frame.vp9, frame.tMs));
            }
          }
          // TS2: flush queued images in FIFO order after reattach.
          while (this.pendingImages.length > 0 && ws.readyState === WebSocket.OPEN) {
            const img = this.pendingImages.shift()!;
            ws.send(img);
          }
          this.awaitingReplayAck = false;
          resolve({ kind: "reconnected" });
        } else if (msg.type === "ended") {
          try {
            ws.close(1000);
          } catch {
            // Ignore close errors.
          }
          finish({ kind: "clean_end" });
        } else if (msg.type === "error") {
          try {
            ws.close(1000);
          } catch {
            // ignore
          }
          const errCode = typeof msg.code === "string" ? msg.code : "fatal_protocol";
          const errMsg = typeof msg.message === "string" ? msg.message : "server error";
          finish({ kind: "fatal", error: new OpenWatchError(errMsg, errCode) });
        } else if (msg.type === "result") {
          try {
            ws.close(1000);
          } catch {
            // ignore
          }
          finish({
            kind: "fatal",
            error: new OpenWatchError(
              `expected ack on reconnect, got '${String(msg.type)}'`,
              "fatal_protocol",
            ),
          });
        }
        // N7: ignore unrecognized string message types while waiting for reconnect ack.
      };

      const onClose = (event: CloseEvent) => {
        const handshakeFatal = extractFatalHandshakeError(event);
        if (handshakeFatal !== null) {
          finish({ kind: "fatal", error: handshakeFatal });
          return;
        }
        const action = classifyCloseCode(event.code);
        if (action === "clean_end") {
          finish({ kind: "clean_end" });
          return;
        }
        if (action === "reconnect") {
          finish({ kind: "retry" });
          return;
        }
        // Permanent close codes (4001, 4004, 4009, 4400, 4402) fail immediately.
        finish({
          kind: "fatal",
          error: new OpenWatchError(
            event.reason || `WebSocket closed with code ${event.code}`,
            action,
          ),
        });
      };

      const onError = (event: Event) => {
        // P9: fail immediately when handshake error exposes HTTP 401/403/404.
        const handshakeFatal = extractFatalHandshakeError(event);
        if (handshakeFatal !== null) {
          try {
            ws.close(1000);
          } catch {
            // ignore
          }
          finish({ kind: "fatal", error: handshakeFatal });
        }
      };

      ws.addEventListener("message", onMessage);
      ws.addEventListener("close", onClose);
      ws.addEventListener("error", onError);
    });
  }
}

function openWebSocketAndAwaitAck(
  url: string,
  timeoutMs: number,
): Promise<{ ws: WebSocket; initialAck: number }> {
  return new Promise((resolve, reject) => {
    let settled = false;
    const ws = new WebSocket(url);

    const cleanup = () => {
      clearTimeout(timer);
      ws.removeEventListener("message", onMessage);
      ws.removeEventListener("close", onClose);
      ws.removeEventListener("error", onError);
    };

    const fail = (err: OpenWatchError) => {
      if (settled) return;
      settled = true;
      cleanup();
      try {
        if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
          ws.close(1000);
        }
      } catch {
        // ignore
      }
      reject(err);
    };

    const timer = setTimeout(
      () => {
        fail(new OpenWatchError("WebSocket connect timed out", "transport_error", undefined, true));
      },
      Math.max(timeoutMs, 1),
    );

    const onMessage = (event: MessageEvent) => {
      if (typeof event.data !== "string") {
        return;
      }
      let msg: Record<string, unknown>;
      try {
        msg = parseServerMessage(event.data);
      } catch (err) {
        fail(
          err instanceof OpenWatchError ? err : new OpenWatchError(String(err), "fatal_protocol"),
        );
        return;
      }
      if (msg.type === "ack") {
        let initialAck: number;
        try {
          initialAck = validateAckSeq(msg);
        } catch (err) {
          fail(
            err instanceof OpenWatchError ? err : new OpenWatchError(String(err), "fatal_protocol"),
          );
          return;
        }
        if (settled) return;
        settled = true;
        cleanup();
        resolve({ ws, initialAck });
      } else if (msg.type === "ended") {
        fail(new OpenWatchError("stream closed before initial ack", "closed"));
      } else if (msg.type === "error") {
        const errCode = typeof msg.code === "string" ? msg.code : "fatal_protocol";
        const errMsg = typeof msg.message === "string" ? msg.message : "server error";
        fail(new OpenWatchError(errMsg, errCode));
      } else if (msg.type === "result") {
        fail(
          new OpenWatchError(
            `expected initial ack from server, got '${String(msg.type)}'`,
            "fatal_protocol",
          ),
        );
      }
      // N7: ignore unrecognized string message types while waiting for initial ack.
    };

    const onClose = (event: CloseEvent) => {
      const handshakeFatal = extractFatalHandshakeError(event);
      if (handshakeFatal !== null) {
        fail(handshakeFatal);
        return;
      }
      const action = classifyCloseCode(event.code);
      if (action === "clean_end") {
        fail(new OpenWatchError(event.reason || "stream closed before initial ack", "closed"));
        return;
      }
      if (action === "reconnect") {
        fail(
          new OpenWatchError(
            event.reason || `WebSocket closed with code ${event.code}`,
            "transport_error",
            undefined,
            true,
          ),
        );
        return;
      }
      fail(new OpenWatchError(event.reason || `WebSocket closed with code ${event.code}`, action));
    };

    const onError = (event: Event) => {
      const handshakeFatal = extractFatalHandshakeError(event);
      if (handshakeFatal !== null) {
        fail(handshakeFatal);
      }
    };

    ws.addEventListener("message", onMessage);
    ws.addEventListener("close", onClose);
    ws.addEventListener("error", onError);
  });
}

function parseRetryAfterMs(headerVal: string | null): number | null {
  if (!headerVal) return null;
  const sec = Number(headerVal);
  if (Number.isFinite(sec) && sec >= 0) {
    return Math.min(sec * 1000, 10_000);
  }
  const dateMs = Date.parse(headerVal);
  if (Number.isFinite(dateMs)) {
    return Math.min(Math.max(dateMs - Date.now(), 0), 10_000);
  }
  return null;
}

export interface OpenWatchOptions {
  apiKey?: string;
  /** API root. Defaults to `OPENWATCH_BASE_URL`, then the public gateway. */
  baseUrl?: string;
  httpTimeoutMs?: number;
  wsConnectTimeoutMs?: number;
  endDrainTimeoutMs?: number;
  maxHttpRetries?: number;
}

export class OpenWatch {
  private readonly apiKey: string;
  private readonly baseUrl: string;
  private readonly httpTimeoutMs: number;
  private readonly wsConnectTimeoutMs: number;
  private readonly endDrainTimeoutMs: number;
  private readonly maxHttpRetries: number;

  constructor(opts?: OpenWatchOptions) {
    const gateway = resolveBaseUrl(opts?.baseUrl);
    this.baseUrl = gateway.baseUrl;
    this.apiKey = (
      opts?.apiKey ??
      (env("RESPAN_API_KEY")?.trim() ||
        env("OPENWATCH_API_KEY")?.trim() ||
        env("SPAN03_API_KEY")?.trim() ||
        "")
    ).trim();
    if (this.apiKey.startsWith("op://"))
      throw new OpenWatchError("resolve the API key before connecting", "invalid_config");
    if (!this.apiKey && !gateway.configured)
      throw new OpenWatchError(
        "set RESPAN_API_KEY or configure an authenticating proxy",
        "invalid_config",
      );
    this.httpTimeoutMs = opts?.httpTimeoutMs ?? TIMEOUTS_S.http_request * 1000;
    this.wsConnectTimeoutMs = opts?.wsConnectTimeoutMs ?? TIMEOUTS_S.ws_connect * 1000;
    this.endDrainTimeoutMs = opts?.endDrainTimeoutMs ?? TIMEOUTS_S.end_drain * 1000;
    this.maxHttpRetries = opts?.maxHttpRetries ?? 3;
  }

  private headers(): Record<string, string> {
    const out: Record<string, string> = { "Content-Type": "application/json" };
    if (this.apiKey) {
      out.Authorization = `Bearer ${this.apiKey}`;
    }
    return out;
  }

  private async fetchWithTimeoutAndRetry(
    url: string,
    init: RequestInit,
    opts?: {
      allowRetry?: boolean;
      retryStatuses?: readonly number[];
      retryTransportErrors?: boolean;
      timeoutMs?: number;
    },
  ): Promise<{ status: number; ok: boolean; text: string }> {
    const allowRetry = opts?.allowRetry ?? true;
    const retryStatuses = opts?.retryStatuses ?? HTTP_RETRY_STATUSES;
    const retryTransportErrors = opts?.retryTransportErrors ?? true;
    const timeoutMs = opts?.timeoutMs ?? this.httpTimeoutMs;
    const maxAttempts = allowRetry ? this.maxHttpRetries + 1 : 1;
    let lastErr: unknown;

    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), timeoutMs);
      let resp: Response;
      let text: string;
      try {
        // N19: keep AbortController timer active through both headers AND body read.
        resp = await fetch(url, { ...init, signal: controller.signal });
        text = await resp.text();
      } catch (err) {
        const isAbort =
          err instanceof Error && (err.name === "AbortError" || err.name === "TimeoutError");
        lastErr = new OpenWatchError(
          isAbort
            ? `HTTP request timed out after ${timeoutMs}ms`
            : err instanceof Error
              ? err.message
              : String(err),
          "transport_error",
          undefined,
          true,
        );
        if (allowRetry && retryTransportErrors && attempt < maxAttempts) {
          const backoff = Math.min(200 * 2 ** (attempt - 1), 3000);
          await new Promise((r) => setTimeout(r, backoff));
          continue;
        }
        throw lastErr;
      } finally {
        clearTimeout(timer);
      }

      if (allowRetry && attempt < maxAttempts && retryStatuses.includes(resp.status)) {
        const retryAfter = parseRetryAfterMs(resp.headers.get("retry-after"));
        const delay = retryAfter ?? Math.min(200 * 2 ** (attempt - 1), 3000);
        await new Promise((r) => setTimeout(r, delay));
        continue;
      }

      return { status: resp.status, ok: resp.ok, text };
    }

    throw lastErr instanceof Error
      ? lastErr
      : new OpenWatchError("HTTP request failed", "transport_error");
  }

  async createStream(config: StreamConfig): Promise<CreateStreamResponse> {
    prepareFilters(config);
    return this.postStream(config);
  }

  private async postStream(config: StreamConfig): Promise<CreateStreamResponse> {
    const body = {
      model: config.model ?? DEFAULT_MODEL,
      res: config.res ?? 640,
      questions: config.questions,
      answers_per_s: config.answers_per_s,
      ...(config.metadata ? { metadata: config.metadata } : {}),
    };
    // N3: attach UUID4 Idempotency-Key and only retry HTTP 429/503 (never 500/502/504 or timeouts).
    const res = await this.fetchWithTimeoutAndRetry(
      `${this.baseUrl}/v1/streams`,
      {
        method: "POST",
        headers: {
          ...this.headers(),
          "Idempotency-Key": globalThis.crypto.randomUUID(),
        },
        body: JSON.stringify(body),
      },
      {
        allowRetry: true,
        retryStatuses: POST_CREATE_RETRY_STATUSES,
        retryTransportErrors: false,
      },
    );
    raiseForHttpStatus(res.status, res.ok, res.text);
    try {
      return JSON.parse(res.text) as CreateStreamResponse;
    } catch (err) {
      throw new OpenWatchError(
        `invalid createStream JSON: ${err instanceof Error ? err.message : String(err)}`,
        "transport_error",
      );
    }
  }

  async getStream(streamId: string): Promise<Record<string, unknown>> {
    const res = await this.fetchWithTimeoutAndRetry(`${this.baseUrl}/v1/streams/${streamId}`, {
      method: "GET",
      headers: this.headers(),
    });
    raiseForHttpStatus(res.status, res.ok, res.text);
    try {
      return JSON.parse(res.text) as Record<string, unknown>;
    } catch (err) {
      throw new OpenWatchError(
        `invalid getStream JSON: ${err instanceof Error ? err.message : String(err)}`,
        "transport_error",
      );
    }
  }

  async deleteStream(
    streamId: string,
    opts?: { allowRetry?: boolean; timeoutMs?: number },
  ): Promise<void> {
    const res = await this.fetchWithTimeoutAndRetry(
      `${this.baseUrl}/v1/streams/${streamId}`,
      {
        method: "DELETE",
        headers: this.headers(),
      },
      {
        allowRetry: opts?.allowRetry ?? true,
        timeoutMs: opts?.timeoutMs,
      },
    );
    if (res.status !== 404) {
      raiseForHttpStatus(res.status, res.ok, res.text);
    }
  }

  /** N12: single best-effort DELETE with short timeout (<= 5s) and no retry loop. */
  async deleteStreamBestEffort(streamId: string): Promise<void> {
    const shortTimeoutMs = Math.min(this.httpTimeoutMs, this.endDrainTimeoutMs, 5000);
    await this.deleteStream(streamId, { allowRetry: false, timeoutMs: shortTimeoutMs });
  }

  async connect(config: StreamConfig): Promise<Stream> {
    // TS1 & TS3: validate config & questions eagerly BEFORE POST /v1/streams.
    const engine = prepareFilters(config);
    const created = await this.postStream(config);
    const url = attachWsUrl(created.ws_url, created.token, 0);

    // P5 & TS1: wait for ws_initial_ack before returning; DELETE stream on attach failure.
    let ws: WebSocket;
    let initialAck: number;
    try {
      const opened = await openWebSocketAndAwaitAck(url, this.wsConnectTimeoutMs);
      ws = opened.ws;
      initialAck = opened.initialAck;
    } catch (err) {
      await this.deleteStreamBestEffort(created.id).catch(() => {});
      throw err;
    }

    try {
      return new Stream(
        this,
        {
          id: created.id,
          wsUrl: created.ws_url,
          token: created.token,
          holdSeconds: created.hold_seconds ?? TIMEOUTS_S.default_hold_seconds,
          fps: config.fps ?? 5,
          questions: config.questions,
          engine,
          verifierContext: config.verifierContext,
          model: config.model,
          initialServerAck: initialAck,
          wsConnectTimeoutMs: this.wsConnectTimeoutMs,
          endDrainTimeoutMs: this.endDrainTimeoutMs,
        },
        ws,
      );
    } catch (err) {
      try {
        ws.close(1000);
      } catch {
        // ignore
      }
      await this.deleteStreamBestEffort(created.id).catch(() => {});
      throw err;
    }
  }
}

/**
 * Browser WebCodecs VP9 encoder helper.
 *
 * Encodes VideoFrame inputs into raw VP9 chunks (no WebM container), forcing a keyframe on
 * frame 0 and every 2 seconds as required by Span-03 v2.
 */
export class WebCodecsVp9Encoder {
  private readonly keyframeIntervalFrames: number;
  private frameIndex = 0;
  private encoder: {
    configure(cfg: Record<string, unknown>): void;
    encode(frame: unknown, opts: { keyFrame: boolean }): void;
    flush(): Promise<void>;
    close(): void;
  };

  constructor(opts: {
    width: number;
    height: number;
    fps?: number;
    bitrate?: number;
    onChunk: (vp9Bytes: Uint8Array, isKeyframe: boolean) => void;
    onError?: (err: Error) => void;
  }) {
    const g = globalThis as unknown as {
      VideoEncoder?: new (init: {
        output: (chunk: {
          byteLength: number;
          type: string;
          copyTo(dst: Uint8Array): void;
        }) => void;
        error: (err: Error) => void;
      }) => {
        configure(cfg: Record<string, unknown>): void;
        encode(frame: unknown, opts: { keyFrame: boolean }): void;
        flush(): Promise<void>;
        close(): void;
      };
    };
    if (!g.VideoEncoder) {
      throw new OpenWatchError(
        "WebCodecs VideoEncoder is not available in this runtime; use stream.sendImage() with span-ingress or encode VP9 with GStreamer/FFmpeg",
        "unsupported_runtime",
      );
    }
    const fps = opts.fps ?? 5;
    this.keyframeIntervalFrames = Math.max(1, fps * 2);
    this.encoder = new g.VideoEncoder({
      output: (chunk) => {
        const buf = new Uint8Array(chunk.byteLength);
        chunk.copyTo(buf);
        opts.onChunk(buf, chunk.type === "key");
      },
      error: (err) => {
        opts.onError?.(err);
      },
    });
    this.encoder.configure({
      codec: "vp09.00.10.08",
      width: opts.width,
      height: opts.height,
      framerate: fps,
      bitrate: opts.bitrate ?? 600_000,
      latencyMode: "realtime",
    });
  }

  encode(videoFrame: unknown): void {
    const keyFrame = this.frameIndex % this.keyframeIntervalFrames === 0;
    this.frameIndex += 1;
    this.encoder.encode(videoFrame, { keyFrame });
  }

  async flush(): Promise<void> {
    await this.encoder.flush();
  }

  close(): void {
    this.encoder.close();
  }
}
