/**
 * Response types for the Span-03 API.
 *
 * Responses are plain objects (safe to store in UI state or serialize). The
 * parsers keep unknown fields and treat `null` as empty for list and map
 * fields, because the preview API adds fields often and some weights report
 * `null` where others report `[]`.
 */

export const GENERATION = "span-03";

export type Box = [x0: number, y0: number, x1: number, y1: number];
export type Point = [x: number, y: number];

/** A location as fractions of the frame: x grows right, y grows down, both in [0, 1]. */
export interface Where {
  point: Point | null;
  box: Box | null;
}

/** One occurrence on a frame (up to 8). Moments carry `t`; point/box instances may not. */
export interface Instance {
  t: number | null;
  conf: number;
  where: Where | null;
}

/**
 * One watch's answer on one frame, or the answer to an `ask`.
 *
 * `value` depends on `type`: a boolean for `yes_no` and `moment`, one of the
 * options for `choice`, a raw number for `number`, `[x, y]` for `point` and
 * `[x0, y0, x1, y1]` for `box`. `conf` is uncalibrated: use it to rank, and
 * compare it only within one weight.
 */
export interface Answer {
  type: string;
  name: string | null;
  t: number | null;
  value: unknown;
  conf: number;
  p_yes: number | null;
  where: Where | null;
  probs: Record<string, number>;
  fired: boolean | null;
  instances: Instance[];
}

/** Answers for one frame, one per watch, in declaration order. */
export interface FrameResult {
  frame: number;
  t: number;
  answers: Answer[];
  client_seq: number | null;
  latency_ms: number | null;
  usage: Record<string, unknown>;
  timing: Record<string, unknown>;
}

export interface AskResult {
  frame: number;
  t: number;
  answer: Answer;
  usage: Record<string, unknown>;
  timing: Record<string, unknown>;
}

export interface StreamInfo {
  stream_id: string;
  source: string | null;
  status: string | null;
  model: string | null;
  width: number | null;
  height: number | null;
  fps: number | null;
  model_width: number | null;
  model_height: number | null;
  memory_window_secs: number | null;
  idle_timeout_secs: number | null;
  max_duration_secs: number | null;
  watches: Record<string, unknown>[];
  frames: Record<string, unknown>[] | number | null;
  next_frames_cursor: number | null;
  last_t: number | null;
  last_active_at: string | null;
  size_bytes: number | null;
  close_reason: string | null;
  error: Record<string, unknown> | null;
  progress: Record<string, unknown> | null;
  probe: Record<string, unknown> | null;
  opened_at: number | null;
  idle_close_s: number | null;
  ws_url: string | null;
  ws_token: string | null;
  ws_token_expires_at: string | number | null;
}

export interface CloseResult {
  stream_id: string;
  frames: number;
  usage: Record<string, unknown>;
  closed: boolean;
}

/** Single-use WebSocket token returned by `POST /v1/streams` or `POST /v1/streams/{id}/ws-token`. */
export interface StreamToken {
  token: string;
  ws_token: string;
  ws_url: string | null;
  ws_token_expires_at: string | number | null;
  expires_at: number | null;
}

/** Metadata header for an HTTP existing-video analysis stream. */
export interface VideoStreamHeader {
  video_id: string;
  model: string | null;
  fps: number | null;
  width: number | null;
  height: number | null;
  duration: number | null;
}

/** Terminal summary for an HTTP existing-video analysis stream. */
export interface VideoStreamDone {
  video_id: string;
  frames: number;
  usage: Record<string, unknown>;
}

/** Complete result of analysing an existing video over HTTP. */
export interface VideoAnalysis {
  video_id: string;
  model: string | null;
  fps: number | null;
  width: number | null;
  height: number | null;
  duration: number | null;
  frames: FrameResult[];
  usage: Record<string, unknown>;
}

export interface Health {
  ok: boolean;
  state: string;
  model: string | null;
  streams: number | null;
  slots_used: number | null;
  slots: number | null;
  pointer_date: string | null;
  /** `ok` and `state === "ready"`. */
  ready: boolean;
}

export interface ModelInfo {
  name: string;
  weight: string | null;
  trained: string | null;
  notes: string | null;
  max_fps: number | null;
  fps_allowed: number[];
  backend: string | null;
  slot_cost: number | null;
  limits: string[];
}

export interface ModelList {
  latest: string | null;
  generation: string;
  models: ModelInfo[];
}

// Parsing ------------------------------------------------------------------------

type Raw = Record<string, unknown>;

function obj(value: unknown, what: string): Raw {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new TypeError(`expected ${what} to be an object, got ${JSON.stringify(value)}`);
  }
  return value as Raw;
}

function num(value: unknown, fallback: number): number;
function num(value: unknown, fallback: null): number | null;
function num(value: unknown, fallback: number | null): number | null {
  return typeof value === "number" ? value : fallback;
}

function str(value: unknown): string | null {
  return typeof value === "string" ? value : null;
}

function list<T>(value: unknown, parse: (item: unknown) => T): T[] {
  return Array.isArray(value) ? value.map(parse) : [];
}

function record<T = unknown>(value: unknown): Record<string, T> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? { ...(value as Record<string, T>) }
    : {};
}

function required(raw: Raw, key: string, what: string): unknown {
  if (raw[key] === undefined || raw[key] === null) {
    throw new TypeError(`${what} response is missing '${key}'`);
  }
  return raw[key];
}

function tuple<T extends number[]>(value: unknown, length: number): T | null {
  if (!Array.isArray(value) || value.length !== length) return null;
  return value.map(Number) as T;
}

export function parseWhere(value: unknown): Where | null {
  if (value === null || value === undefined) return null;
  const raw = obj(value, "where");
  return { ...raw, point: tuple<Point>(raw.point, 2), box: tuple<Box>(raw.box, 4) };
}

export function parseInstance(value: unknown): Instance {
  const raw = obj(value, "instance");
  return { ...raw, t: num(raw.t, null), conf: num(raw.conf, 0), where: parseWhere(raw.where) };
}

export function parseAnswer(value: unknown): Answer {
  const raw = obj(value, "answer");
  return {
    ...raw,
    type: String(required(raw, "type", "answer")),
    name: str(raw.name),
    t: num(raw.t, null),
    value: raw.value ?? null,
    conf: num(raw.conf, 0),
    p_yes: num(raw.p_yes, null),
    where: parseWhere(raw.where),
    probs: record<number>(raw.probs),
    fired: typeof raw.fired === "boolean" ? raw.fired : null,
    instances: list(raw.instances, parseInstance),
  };
}

export function parseFrameResult(value: unknown): FrameResult {
  const raw = obj(value, "frame result");
  return {
    ...raw,
    frame: Number(required(raw, "frame", "frame")),
    t: Number(required(raw, "t", "frame")),
    answers: list(raw.answers, parseAnswer),
    client_seq: num(raw.client_seq, null),
    latency_ms: num(raw.latency_ms, null),
    usage: record(raw.usage),
    timing: record(raw.timing),
  };
}

export function parseAskResult(value: unknown): AskResult {
  const raw = obj(value, "ask result");
  return {
    ...raw,
    frame: Number(required(raw, "frame", "ask")),
    t: Number(required(raw, "t", "ask")),
    answer: parseAnswer(required(raw, "answer", "ask")),
    usage: record(raw.usage),
    timing: record(raw.timing),
  };
}

export function parseStreamInfo(value: unknown): StreamInfo {
  const raw = obj(value, "stream");
  const rawFrames = Array.isArray(raw.frames)
    ? raw.frames.map((item) => record(item))
    : num(raw.frames, null);
  return {
    ...raw,
    stream_id: String(required(raw, "stream_id", "stream")),
    source: str(raw.source),
    status: str(raw.status),
    model: str(raw.model),
    width: num(raw.width, null),
    height: num(raw.height, null),
    fps: num(raw.fps, null),
    model_width: num(raw.model_width, null),
    model_height: num(raw.model_height, null),
    memory_window_secs: num(raw.memory_window_secs, null),
    idle_timeout_secs: num(raw.idle_timeout_secs, null),
    max_duration_secs: num(raw.max_duration_secs, null),
    watches: list(raw.watches, (w) => record(w)),
    frames: rawFrames,
    next_frames_cursor: num(raw.next_frames_cursor, null),
    last_t: num(raw.last_t, null),
    last_active_at: str(raw.last_active_at),
    size_bytes: num(raw.size_bytes, null),
    close_reason: str(raw.close_reason),
    error:
      typeof raw.error === "object" && raw.error !== null && !Array.isArray(raw.error)
        ? record(raw.error)
        : null,
    progress:
      typeof raw.progress === "object" && raw.progress !== null && !Array.isArray(raw.progress)
        ? record(raw.progress)
        : null,
    probe:
      typeof raw.probe === "object" && raw.probe !== null && !Array.isArray(raw.probe)
        ? record(raw.probe)
        : null,
    opened_at: num(raw.opened_at, null),
    idle_close_s: num(raw.idle_close_s, null),
    ws_url: str(raw.ws_url),
    ws_token: str(raw.ws_token),
    ws_token_expires_at:
      typeof raw.ws_token_expires_at === "string" || typeof raw.ws_token_expires_at === "number"
        ? raw.ws_token_expires_at
        : null,
  };
}

export function parseCloseResult(value: unknown): CloseResult {
  const raw = obj(value, "close result");
  return {
    ...raw,
    stream_id: String(required(raw, "stream_id", "close")),
    frames: num(raw.frames, 0),
    usage: record(raw.usage),
    closed: typeof raw.closed === "boolean" ? raw.closed : true,
  };
}

export function parseStreamToken(value: unknown): StreamToken {
  const raw = obj(value, "stream token");
  const rawToken = raw.ws_token ?? raw.token;
  if (typeof rawToken !== "string" || !rawToken) {
    throw new TypeError("stream token response is missing 'ws_token'");
  }
  return {
    ...raw,
    token: rawToken,
    ws_token: rawToken,
    ws_url: str(raw.ws_url),
    ws_token_expires_at:
      typeof raw.ws_token_expires_at === "string" || typeof raw.ws_token_expires_at === "number"
        ? raw.ws_token_expires_at
        : null,
    expires_at: num(raw.expires_at, null),
  };
}

export function parseVideoStreamHeader(value: unknown): VideoStreamHeader {
  const raw = obj(value, "video header");
  return {
    ...raw,
    video_id: String(required(raw, "video_id", "video header")),
    model: str(raw.model),
    fps: num(raw.fps, null),
    width: num(raw.width, null),
    height: num(raw.height, null),
    duration: num(raw.duration, null),
  };
}

export function parseVideoStreamDone(value: unknown): VideoStreamDone {
  const raw = obj(value, "video done");
  return {
    ...raw,
    video_id: String(required(raw, "video_id", "video done")),
    frames: num(raw.frames, 0),
    usage: record(raw.usage),
  };
}

export function parseVideoAnalysis(value: unknown): VideoAnalysis {
  const raw = obj(value, "video analysis");
  return {
    ...raw,
    video_id: String(required(raw, "video_id", "video analysis")),
    model: str(raw.model),
    fps: num(raw.fps, null),
    width: num(raw.width, null),
    height: num(raw.height, null),
    duration: num(raw.duration, null),
    frames: list(raw.frames, parseFrameResult),
    usage: record(raw.usage),
  };
}

export function parseHealth(value: unknown): Health {
  const raw = obj(value, "health");
  const ok = raw.ok === true;
  const state = str(raw.state) ?? "unknown";
  return {
    ...raw,
    ok,
    state,
    model: str(raw.model),
    streams: num(raw.streams, null),
    slots_used: num(raw.slots_used, null),
    slots: num(raw.slots, null),
    pointer_date: str(raw.pointer_date),
    ready: ok && state === "ready",
  };
}

export function parseModelInfo(value: unknown): ModelInfo {
  const raw = obj(value, "model");
  return {
    ...raw,
    name: String(required(raw, "name", "model")),
    weight: str(raw.weight),
    trained: str(raw.trained),
    notes: str(raw.notes),
    max_fps: num(raw.max_fps, null),
    fps_allowed: list(raw.fps_allowed, Number),
    backend: str(raw.backend),
    slot_cost: num(raw.slot_cost, null),
    limits: list(raw.limits, String),
  };
}

export function parseModelList(value: unknown): ModelList {
  const raw = obj(value, "model list");
  return {
    ...raw,
    latest: str(raw.latest),
    generation: str(raw.generation) ?? GENERATION,
    models: list(raw.models, parseModelInfo),
  };
}

// Helpers --------------------------------------------------------------------------

/** The answer of the watch named `name`, or `undefined`. */
export function getAnswer(result: FrameResult, name: string): Answer | undefined {
  return result.answers.find((a) => a.name === name);
}

/** `{watch name: value}` for one frame. */
export function answerValues(result: FrameResult): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const a of result.answers) if (a.name !== null) out[a.name] = a.value;
  return out;
}

/** The box in pixels of a `width` x `height` image. */
export function boxPixels(where: Where | null, width: number, height: number): Box | null {
  if (!where?.box) return null;
  const [x0, y0, x1, y1] = where.box;
  return [
    Math.round(x0 * width),
    Math.round(y0 * height),
    Math.round(x1 * width),
    Math.round(y1 * height),
  ];
}

/** The point in pixels of a `width` x `height` image. */
export function pointPixels(where: Where | null, width: number, height: number): Point | null {
  if (!where?.point) return null;
  return [Math.round(where.point[0] * width), Math.round(where.point[1] * height)];
}

// Model names ------------------------------------------------------------------------

/** `v14` -> `span-03-v14`. Full names are returned unchanged. */
export function qualifyModel(name: string, generation = GENERATION): string {
  if (!name || name.startsWith(generation)) return name;
  return `${generation}-${name}`;
}

/** `span-03-v14` -> `v14`, the form `/health` reports. */
export function stripGeneration(name: string, generation = GENERATION): string {
  const prefix = `${generation}-`;
  return name.startsWith(prefix) ? name.slice(prefix.length) : name;
}

export function sameWeight(
  a: string | null | undefined,
  b: string | null | undefined,
  generation = GENERATION,
): boolean {
  if (a == null || b == null) return false;
  return stripGeneration(a, generation) === stripGeneration(b, generation);
}

/** Entry for a served name: `span-03`, `span-03-v14`, `v14`, `span-03-v12`, ... */
export function findModel(list: ModelList, name: string): ModelInfo | undefined {
  const exact = list.models.find((m) => m.name === name);
  if (exact) return exact;
  const wanted = qualifyModel(name, list.generation);
  return list.models.find((m) => qualifyModel(m.name, list.generation) === wanted);
}

/** Weight id behind a name: `span-03` -> `v14`, `span-03-v12` -> `v12-6000`. */
export function weightOf(list: ModelList, name: string): string {
  const info = findModel(list, name);
  if (info?.weight) return info.weight;
  if (name === list.generation && list.latest) return list.latest;
  return stripGeneration(name, list.generation);
}

/** Pinnable name a name points at: `span-03` -> `span-03-v14`. */
export function resolveModel(list: ModelList, name: string = GENERATION): string {
  const weight = weightOf(list, name);
  const names = list.models
    .filter((m) => m.name !== list.generation && (m.weight === weight || m.name === weight))
    .map((m) => m.name);
  const prefixed = names.filter((n) => n.startsWith(list.generation));
  return prefixed[0] ?? names[0] ?? qualifyModel(weight, list.generation);
}
