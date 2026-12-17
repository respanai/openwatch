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
