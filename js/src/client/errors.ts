/**
 * Typed errors for the Span-03 API.
 *
 * Every non-2xx response becomes a {@link Span03Error} subclass. The API's own
 * error code (`"unknown_stream"`, `"time_not_increasing"`, ...) is kept on
 * {@link Span03Error.code}.
 */

export interface Span03ErrorInit {
  status?: number | null;
  code?: string | null;
  body?: unknown;
  retryAfter?: number | null;
  cause?: unknown;
}

/** Base class for all errors raised by the Span-03 client. */
export class Span03Error extends Error {
  /** HTTP status, or `null` when no response was received. */
  readonly status: number | null;
  /** The API's error code, e.g. `"unknown_stream"`. */
  readonly code: string | null;
  /** The decoded response body. */
  readonly body: unknown;
  /** Seconds the server asked to wait before retrying. */
  readonly retryAfter: number | null;

  constructor(message: string, init: Span03ErrorInit = {}) {
    const prefix = [init.status, init.code].filter(Boolean).join(" ");
    super(prefix ? `[${prefix}] ${message}` : message, { cause: init.cause });
    this.name = new.target.name;
    this.status = init.status ?? null;
    this.code = init.code ?? null;
    this.body = init.body;
    this.retryAfter = init.retryAfter ?? null;
  }
}

/** 400: malformed request, unknown model or watch type, unsupported fps, undecodable image. */
export class BadRequestError extends Span03Error {}

/** 401: missing or invalid API key. */
export class AuthenticationError extends Span03Error {}

/** 403: key lacks `proxy:access` or active-stream retention permissions. */
export class ForbiddenError extends Span03Error {}

/** 404: unknown or closed stream. Streams close after 120 s without frames. */
export class StreamNotFoundError extends Span03Error {}

/** 409: the request conflicts with the stream's or the server's state. */
export class ConflictError extends Span03Error {}

/** 409 `no_frames_yet`: `ask` was called before any frame was answered. */
export class NoFramesYetError extends ConflictError {}

/** 409 `time_not_increasing`: frame times must strictly increase. */
export class TimeNotIncreasingError extends ConflictError {}

/** 409 `model_busy`: the model cannot take a new stream right now. Retried on open. */
export class ModelBusyError extends ConflictError {}

/** 429: every stream slot on the server is in use. Retried on open. */
export class TooManyStreamsError extends Span03Error {}

/** 503 `engine_starting`: the GPU scaled to zero and is starting. Retried. */
export class EngineStartingError extends Span03Error {}

/** Any other 5xx response. */
export class ServerError extends Span03Error {}

/** No HTTP response was received (DNS, connection, timeout). */
export class TransportError extends Span03Error {}

type ErrorClass = new (message: string, init?: Span03ErrorInit) => Span03Error;

const BY_CODE: Record<string, ErrorClass> = {
  unauthorized: AuthenticationError,
  forbidden: ForbiddenError,
  unknown_stream: StreamNotFoundError,
  not_found: StreamNotFoundError,
  stream_closed: StreamNotFoundError,
  no_frames_yet: NoFramesYetError,
  time_not_increasing: TimeNotIncreasingError,
  non_monotonic_time: TimeNotIncreasingError,
  model_busy: ModelBusyError,
  conflict: ConflictError,
  engine_starting: EngineStartingError,
  unavailable: EngineStartingError,
  too_many_streams: TooManyStreamsError,
  stream_limit: TooManyStreamsError,
  gpu_bad_answer: ServerError,
};

const BY_STATUS: Record<number, ErrorClass> = {
  400: BadRequestError,
  401: AuthenticationError,
  403: ForbiddenError,
  404: StreamNotFoundError,
  409: ConflictError,
  429: TooManyStreamsError,
};

function asFloat(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && value.trim() !== "") {
    const n = Number(value);
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

function errorFields(body: unknown): Record<string, unknown> {
  if (typeof body !== "object" || body === null) return {};
  const err = (body as Record<string, unknown>).error;
  return typeof err === "object" && err !== null ? (err as Record<string, unknown>) : {};
}

/**
 * Build the matching error from an HTTP status and decoded body.
 *
 * The API's error body is `{"error": {"code", "message", "retry_after"?}}`.
 */
export function errorFromResponse(
  status: number,
  body: unknown,
  headers?: Headers | Record<string, string> | null,
): Span03Error {
  const fields = errorFields(body);
  const code = typeof fields.code === "string" ? fields.code : null;
  let message = typeof fields.message === "string" ? fields.message : "";
  let retryAfter = asFloat(fields.retry_after);
  if (retryAfter === null && headers) {
    const header =
      headers instanceof Headers
        ? headers.get("retry-after")
        : (headers["retry-after"] ?? headers["Retry-After"]);
    retryAfter = asFloat(header);
  }
  if (!message) {
    const text = typeof body === "string" ? body : body ? JSON.stringify(body) : "";
    message = text ? text.slice(0, 300) : `HTTP ${status}`;
  }
  const cls =
    (code !== null && Object.hasOwn(BY_CODE, code) ? BY_CODE[code] : undefined) ??
    (Object.hasOwn(BY_STATUS, status) ? BY_STATUS[status] : undefined) ??
    (status >= 500 ? ServerError : Span03Error);
  return new cls(message, { status, code, body, retryAfter });
}

/** Map a `respan-v1` / Span-03 WebSocket close code to a typed error. */
export function errorFromWsClose(code: number, reason = ""): Span03Error {
  let retryAfter: number | null = null;
  if (reason) {
    for (const token of reason.replaceAll(",", " ").split(/\s+/)) {
      if (token.startsWith("retry_after=")) {
        retryAfter = asFloat(token.slice("retry_after=".length));
      } else if (retryAfter === null) {
        const parsed = asFloat(token);
        if (parsed !== null) retryAfter = parsed;
      }
    }
  }
  const message = reason || `WebSocket closed with code ${code}`;
  if (code === 4001) return new AuthenticationError(message, { status: 401, code: "unauthorized" });
  if (code === 1008 || code === 1009) {
    return new BadRequestError(message, { status: 400, code: `ws_${code}` });
  }
  if (code === 4004)
    return new StreamNotFoundError(message, { status: 404, code: "unknown_stream" });
  if (code === 4008) return new StreamNotFoundError(message, { status: 408, code: "idle_timeout" });
  if (code === 4010) return new StreamNotFoundError(message, { status: 410, code: "state_lost" });
  if (code === 4011) return new StreamNotFoundError(message, { status: 410, code: "max_duration" });
  if (code === 4029) {
    return new TooManyStreamsError(message, {
      status: 429,
      code: "stream_limit",
      retryAfter,
    });
  }
  if (code === 4503) {
    return new EngineStartingError(message, {
      status: 503,
      code: "engine_starting",
      retryAfter,
    });
  }
  return new TransportError(message, { code: `ws_${code}` });
}
