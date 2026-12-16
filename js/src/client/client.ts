/**
 * HTTP & WebSocket client for the Span-03 API (`/v1/streams` contract).
 *
 * - Live streaming: `POST /v1/streams` -> WebSocket `["respan-v1", "respan-auth." + ws_token]`
 *   -> `POST /v1/streams/{id}/ws-token` on reconnect -> `DELETE /v1/streams/{id}`
 * - Recorded video jobs: `POST /v1/streams` (`source: "video"`) ->
 *   `PUT /v1/streams/{id}/video` -> poll `GET /v1/streams/{id}?frames_cursor=...` ->
 *   `GET /v1/streams/{id}/frames/{index}` / `DELETE /v1/streams/{id}`
 */

import { isAbortError, monotonic, sleep } from "../internal/async.js";
import { DEFAULT_BASE_URL } from "../internal/gateway.js";
import { VERSION } from "../version.js";
import { coerceWatch, coerceWatches, type WatchLike, type WatchesInput } from "../watches.js";
import { AuthenticationError, Span03Error, errorFromResponse } from "./errors.js";
import { sniffImageType, type FrameData, type ImageType } from "./image.js";
import { LiveNamespace } from "./live.js";
import { DEFAULT_RETRY, RetryState, type RetryPolicy, type Wait, type WaitHook } from "./retry.js";
import {
  parseAskResult,
  parseCloseResult,
  parseFrameResult,
  parseHealth,
  parseModelList,
  parseStreamInfo,
  parseStreamToken,
  type AskResult,
  type CloseResult,
  type FrameResult,
  type Health,
  type ModelList,
  type StreamInfo,
  type StreamToken,
  type VideoAnalysis,
  type VideoStreamDone,
  type VideoStreamHeader,
} from "./types.js";
import {
  defaultWsConnect,
  encodeRespanParams,
  wsSubprotocols,
  wsUrlFor,
  type WebSocketConnection,
  type WebSocketConnector,
} from "./ws.js";

export { DEFAULT_BASE_URL };
export const DEFAULT_MODEL = "span-03";
/** Request timeout in seconds. Opening a stream on a cold GPU is retried, not waited on. */
export const DEFAULT_TIMEOUT = 120;
/** Maximum recorded video upload size accepted by `PUT /v1/streams/{id}/video` (100 MiB). */
export const MAX_VIDEO_UPLOAD_BYTES = 100 * 1024 * 1024;

export { imageBytes, sniffImageType, type FrameData, type ImageType } from "./image.js";

/** Input accepted by HTTP recorded-video jobs: encoded video bytes or a `Blob`/`File`. */
export type VideoInput = string | Blob | Uint8Array | ArrayBuffer;

export type VideoStreamItem =
  | { type: "header"; header: VideoStreamHeader }
  | { type: "frame"; frame: FrameResult }
  | { type: "done"; done: VideoStreamDone };

export type FetchLike = (input: string, init: RequestInit) => Promise<Response>;

export interface Span03Options {
  /**
   * API key. Defaults to `RESPAN_API_KEY` (fallback: `OPENWATCH_API_KEY` / `SPAN03_API_KEY`).
   * May be omitted when `baseUrl` points at a proxy that adds the key server-side.
   */
  apiKey?: string;
  /** API root. Defaults to `OPENWATCH_BASE_URL` / `SPAN03_BASE_URL`, then the public gateway. */
  baseUrl?: string;
  /** Per-request timeout in seconds. */
  timeout?: number;
  retry?: Partial<RetryPolicy>;
  /** Called before every retry pause (cold start, no free slot, ...). */
  onWait?: WaitHook;
  /** Extra headers sent with every request. */
  headers?: Record<string, string>;
  /** Optional attribution/trace metadata sent in `POST /v1/streams` body and `X-Data-Respan-Params`. */
  respanParams?: Record<string, unknown>;
  /** `fetch` implementation (defaults to the global one). */
  fetch?: FetchLike;
  /** WebSocket connector used by live streaming (defaults to `globalThis.WebSocket`). */
  wsConnector?: WebSocketConnector;
  /** Sleep used between retries (seconds). Tests replace it. */
  sleep?: (seconds: number, signal?: AbortSignal) => Promise<void>;
}

export interface RequestOptions {
  /** Called before every retry pause of this request. */
  onWait?: WaitHook;
  /** Aborts the request, including one in flight. */
  signal?: AbortSignal;
  /** Aborts only retry waits (cold start, busy server), never a request in flight. */
  waitSignal?: AbortSignal;
}

export interface CreateStreamOptions extends RequestOptions {
  /** Frame width in pixels. Rounded down to a multiple of 32 by the server. Default 1280. */
  width?: number;
  /** Frame height in pixels. Rounded down to a multiple of 32 by the server. Default 720. */
  height?: number;
  model?: string;
  /** Frames per second. Default 5. */
  fps?: number;
  /** `"live"` (default) or `"video"`. */
  source?: "live" | "video";
  /** Optional `Idempotency-Key` header (up to 256 bytes) to safely retry reservation. */
  idempotencyKey?: string;
  /** Additional body fields, passed through as-is. */
  extra?: Record<string, unknown>;
}

export interface GetStreamOptions extends RequestOptions {
  framesCursor?: number;
  framesLimit?: number;
}

export interface SendFrameOptions extends RequestOptions {
  contentType?: ImageType;
}

export interface AnalyzeVideoOptions extends RequestOptions {
  model?: string;
  fps?: number;
  width?: number;
  height?: number;
  allowVideoLookahead?: boolean;
  idempotencyKey?: string;
  framesLimit?: number;
  pollInterval?: number;
  contentType?: string;
  filename?: string;
  extra?: Record<string, unknown>;
}

interface Call {
  method: "GET" | "POST" | "PUT" | "DELETE";
  path: string;
  json?: unknown;
  body?: BodyInit;
  headers?: Record<string, string>;
  idempotent?: boolean;
  retryBusy?: boolean;
}

function env(name: string): string | undefined {
  const proc = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process;
  return proc?.env?.[name];
}

/** Frame time without float noise: `0.30000000000000004` -> `0.3`. */
export function formatT(t: number): string {
  if (!Number.isFinite(t)) throw new RangeError(`frame time must be finite, got ${t}`);
  return String(Math.round(t * 1e6) / 1e6);
}

async function contentTypeOf(image: FrameData): Promise<ImageType> {
  if (typeof Blob !== "undefined" && image instanceof Blob) {
    if (image.type === "image/jpeg" || image.type === "image/png" || image.type === "image/webp") {
      return image.type;
    }
    return sniffImageType(new Uint8Array(await image.slice(0, 12).arrayBuffer()));
  }
  if (image instanceof ArrayBuffer) return sniffImageType(new Uint8Array(image));
  return sniffImageType(image as Uint8Array);
}

function bodyOf(image: FrameData): BodyInit {
  return image as BodyInit;
}

async function decode(response: Response): Promise<unknown> {
  const text = await response.text();
  let body: unknown = text;
  if (text) {
    try {
      body = JSON.parse(text) as unknown;
    } catch {
      body = text;
    }
  } else {
    body = {};
  }
  if (response.ok) {
    if (typeof body === "string" && response.url.includes(".cloudflareaccess.com/")) {
      throw new AuthenticationError(
        "the API is behind Cloudflare Access; send a service token (CF-Access-Client-Id / " +
          "CF-Access-Client-Secret) with the `headers` option",
        { status: response.status, body },
      );
    }
    if (typeof body === "string") {
      throw new Span03Error(`expected a JSON response, got: ${body.slice(0, 200)}`, {
        status: response.status,
        body,
      });
    }
    return body;
  }
  throw errorFromResponse(response.status, body, response.headers);
}

async function readVideoUpload(
  video: VideoInput,
  contentType?: string,
): Promise<{ bytes: Uint8Array; mime: string }> {
  if (typeof video === "string") {
    throw new TypeError(
      "Span-03 recorded video jobs accept raw file bytes/Blob via PUT /v1/streams/{id}/video; " +
        "pass a Uint8Array, ArrayBuffer, or Blob/File",
    );
  }
  let bytes: Uint8Array;
  let mime = contentType;
  if (video instanceof Blob) {
    bytes = new Uint8Array(await video.arrayBuffer());
    mime ||= video.type || "video/mp4";
  } else if (video instanceof ArrayBuffer) {
    bytes = new Uint8Array(video);
  } else {
    bytes = video;
  }
  if (!bytes.byteLength) {
    throw new RangeError("video file payload must not be empty");
  }
  if (bytes.byteLength > MAX_VIDEO_UPLOAD_BYTES) {
    throw new RangeError(`video file exceeds ${MAX_VIDEO_UPLOAD_BYTES} bytes (100 MiB limit)`);
  }
  return { bytes, mime: mime || "video/mp4" };
}

function jobFrameResults(info: StreamInfo): { frames: FrameResult[]; lastIndex: number | null } {
  const frames: FrameResult[] = [];
  let lastIndex: number | null = null;
  if (!Array.isArray(info.frames)) return { frames, lastIndex };
  for (const row of info.frames) {
    if (typeof row.index === "number") lastIndex = row.index;
    if (row.status === "ok" && typeof row.response === "object" && row.response !== null) {
      frames.push(parseFrameResult(row.response));
    }
  }
  return { frames, lastIndex };
}

function jobError(info: StreamInfo): Span03Error {
  const errObj = info.error ?? {};
  const msg =
    typeof errObj.message === "string" && errObj.message
      ? errObj.message
      : (info.close_reason ?? `video job ${info.status ?? "failed"}`);
  const code = typeof errObj.code === "string" ? errObj.code : (info.status ?? "failed");
  return new Span03Error(msg, {
    code,
    body: { error: errObj, status: info.status, close_reason: info.close_reason },
  });
}

/** OpenWatch / Span-03 client. Every method is async; every duration is in seconds. */
export class Span03 {
  readonly baseUrl: string;
  readonly retry: RetryPolicy;
  readonly timeout: number;
  readonly hasApiKey: boolean;
  onWait: WaitHook | undefined;
  readonly #headers: Record<string, string>;
  readonly #respanParams: Record<string, unknown> | undefined;
  readonly #fetch: FetchLike;
  readonly #wsConnector: WebSocketConnector;
  readonly #sleep: (seconds: number, signal?: AbortSignal) => Promise<void>;

  constructor(options: Span03Options = {}) {
    const explicitBase =
      options.baseUrl ?? (env("OPENWATCH_BASE_URL") || env("SPAN03_BASE_URL") || undefined);
    this.baseUrl = (explicitBase || DEFAULT_BASE_URL).replace(/\/+$/, "");
    this.retry = { ...DEFAULT_RETRY, ...options.retry };
    this.timeout = options.timeout ?? DEFAULT_TIMEOUT;
    this.onWait = options.onWait;
    if (!options.fetch && typeof globalThis.fetch !== "function") {
      throw new Error("no fetch implementation is available; pass options.fetch");
    }
    this.#fetch = options.fetch ?? ((input, init) => globalThis.fetch(input, init));
    this.#wsConnector = options.wsConnector ?? defaultWsConnect;
    this.#sleep = options.sleep ?? sleep;
    this.#respanParams = options.respanParams ? { ...options.respanParams } : undefined;

    const headers: Record<string, string> = { ...options.headers };
    if (options.respanParams) {
      headers["X-Data-Respan-Params"] = encodeRespanParams(options.respanParams);
    }
    const key = (
      options.apiKey ??
      (env("RESPAN_API_KEY") || env("OPENWATCH_API_KEY") || env("SPAN03_API_KEY") || undefined)
    )?.trim();
    this.hasApiKey = Boolean(key);
    if (key) {
      if (key.startsWith("op://")) {
        throw new AuthenticationError("API key is a 1Password reference; run under `op run`");
      }
      headers.Authorization = `Bearer ${key}`;
    } else if (!explicitBase) {
      throw new AuthenticationError(
        "no API key: pass apiKey, set RESPAN_API_KEY (fallback: OPENWATCH_API_KEY / SPAN03_API_KEY), or set baseUrl to a proxy that adds the key",
      );
    }
    if (typeof document === "undefined") {
      headers["User-Agent"] = `openwatch-js/${VERSION}`;
    }
    this.#headers = headers;
  }

  /** @internal Sleep using the client's configured clock (replaced in tests). */
  sleepFor(seconds: number, signal?: AbortSignal): Promise<void> {
    return this.#sleep(seconds, signal);
  }

  toString(): string {
    return `Span03(baseUrl=${this.baseUrl})`;
  }

  private report(wait: Wait, hook: WaitHook | undefined): void {
    this.onWait?.(wait);
    hook?.(wait);
  }

  private async send(call: Call, opts: RequestOptions = {}): Promise<unknown> {
    const state = new RetryState(this.retry, {
      idempotent: call.idempotent ?? false,
      retryBusy: call.retryBusy ?? false,
    });
    const url = `${this.baseUrl}${call.path}`;
    for (;;) {
      let wait: Wait;
      const timeout = AbortSignal.timeout(this.timeout * 1000);
      const signal = opts.signal ? AbortSignal.any([opts.signal, timeout]) : timeout;
      try {
        const headers: Record<string, string> = { ...this.#headers, ...call.headers };
        let body = call.body;
        if (call.json !== undefined) {
          headers["Content-Type"] = "application/json";
          body = JSON.stringify(call.json);
        }
        const response = await this.#fetch(url, {
          method: call.method,
          headers,
          body: body ?? null,
          signal,
        });
        return await decode(response);
      } catch (error) {
        if (error instanceof Span03Error) {
          wait = state.onError(error);
        } else if (opts.signal?.aborted && isAbortError(error)) {
          throw error;
        } else {
          wait = state.onTransportError(error, `${call.method} ${call.path}`);
        }
      }
      this.report(wait, opts.onWait);
      const sleepSignal =
        opts.signal && opts.waitSignal
          ? AbortSignal.any([opts.signal, opts.waitSignal])
          : (opts.signal ?? opts.waitSignal);
      await this.#sleep(wait.seconds, sleepSignal);
    }
  }

  private async sendBytes(call: Call, opts: RequestOptions = {}): Promise<Uint8Array> {
    const state = new RetryState(this.retry, {
      idempotent: call.idempotent ?? false,
      retryBusy: call.retryBusy ?? false,
    });
    const url = `${this.baseUrl}${call.path}`;
    for (;;) {
      let wait: Wait;
      const timeout = AbortSignal.timeout(this.timeout * 1000);
      const signal = opts.signal ? AbortSignal.any([opts.signal, timeout]) : timeout;
      try {
        const headers: Record<string, string> = { ...this.#headers, ...call.headers };
        const response = await this.#fetch(url, {
          method: call.method,
          headers,
          signal,
        });
        if (response.ok) {
          return new Uint8Array(await response.arrayBuffer());
        }
        await decode(response);
        throw new Span03Error(`HTTP ${response.status}`, { status: response.status });
      } catch (error) {
        if (error instanceof Span03Error) {
          wait = state.onError(error);
        } else if (opts.signal?.aborted && isAbortError(error)) {
          throw error;
        } else {
          wait = state.onTransportError(error, `${call.method} ${call.path}`);
        }
      }
      this.report(wait, opts.onWait);
      const sleepSignal =
        opts.signal && opts.waitSignal
          ? AbortSignal.any([opts.signal, opts.waitSignal])
          : (opts.signal ?? opts.waitSignal);
      await this.#sleep(wait.seconds, sleepSignal);
    }
  }

  // Service --------------------------------------------------------------------------

  /** Push-based live streaming namespace (`await client.live.connect({ watches })`). */
  get live(): LiveNamespace {
    return new LiveNamespace(this, DEFAULT_MODEL);
  }

  /** Engine state. `/health` answers 200 even while the GPU is starting. */
  async health(opts: RequestOptions = {}): Promise<Health> {
    return parseHealth(await this.send({ method: "GET", path: "/health", idempotent: true }, opts));
  }

  /** Served weights, their aliases, allowed fps and limits. */
  async models(opts: RequestOptions = {}): Promise<ModelList> {
    const data = await this.send({ method: "GET", path: "/v1/models", idempotent: true }, opts);
    return parseModelList(data);
  }

  /** Poll `/health` until the engine is ready (this also wakes a cold GPU). */
  async waitUntilReady(
    opts: { maxWait?: number; poll?: number; signal?: AbortSignal } = {},
  ): Promise<Health> {
    const poll = opts.poll ?? 10;
    const deadline = monotonic() + (opts.maxWait ?? this.retry.coldStartTimeout);
    for (;;) {
      const health = await this.health(opts.signal ? { signal: opts.signal } : {});
      if (health.ready || monotonic() >= deadline) return health;
      this.report({ reason: "engine_starting", seconds: poll, error: null }, undefined);
      await this.#sleep(poll, opts.signal);
    }
  }

  // Live & Video Streams (/v1/streams) -----------------------------------------------

  /** Create a live stream or video job via `POST /v1/streams` (HTTP 201). */
  async createStream(
    watches: WatchesInput = [],
    opts: CreateStreamOptions = {},
  ): Promise<StreamInfo> {
    const watchList = coerceWatches(watches, { allowEmpty: true });
    const body: Record<string, unknown> = {
      model: opts.model ?? DEFAULT_MODEL,
      fps: opts.fps ?? 5,
      width: Math.trunc(opts.width ?? 1280),
      height: Math.trunc(opts.height ?? 720),
      ...(opts.source !== undefined ? { source: opts.source } : {}),
      ...(watchList.length ? { watches: watchList.map((w) => w.toApi()) } : {}),
      ...(this.#respanParams && !opts.extra?.respan_params
        ? { respan_params: this.#respanParams }
        : {}),
      ...opts.extra,
    };
    const headers: Record<string, string> = {};
    if (opts.idempotencyKey) headers["Idempotency-Key"] = opts.idempotencyKey;
    const call: Call = {
      method: "POST",
      path: "/v1/streams",
      json: body,
      ...(Object.keys(headers).length ? { headers } : {}),
      idempotent: Boolean(opts.idempotencyKey),
      retryBusy: true,
    };
    return parseStreamInfo(await this.send(call, opts));
  }

  /** Send one JPEG/PNG/WebP frame over HTTP (prefer `client.live.connect()` for live streams). */
  async sendFrame(
    streamId: string,
    t: number,
    image: FrameData,
    opts: SendFrameOptions = {},
  ): Promise<FrameResult> {
    const contentType = opts.contentType ?? (await contentTypeOf(image));
    const call: Call = {
      method: "POST",
      path: `/v1/streams/${encodeURIComponent(streamId)}/frames?t=${formatT(t)}`,
      body: bodyOf(image),
      headers: { "Content-Type": contentType },
    };
    return parseFrameResult(await this.send(call, opts));
  }

  /** Ask a one-off question against the stream's running memory. */
  async ask(streamId: string, question: WatchLike, opts: RequestOptions = {}): Promise<AskResult> {
    const call: Call = {
      method: "POST",
      path: `/v1/streams/${encodeURIComponent(streamId)}/ask`,
      json: coerceWatch(question).asQuestion(),
      idempotent: true,
    };
    return parseAskResult(await this.send(call, opts));
  }

  /** Read stream or video job status and a page of frame results (`GET /v1/streams/{id}`). */
  async getStream(streamId: string, opts: GetStreamOptions = {}): Promise<StreamInfo> {
    const params = new URLSearchParams();
    if (opts.framesCursor !== undefined)
      params.set("frames_cursor", String(Math.trunc(opts.framesCursor)));
    if (opts.framesLimit !== undefined)
      params.set("frames_limit", String(Math.trunc(opts.framesLimit)));
    const q = params.toString();
    const path = `/v1/streams/${encodeURIComponent(streamId)}${q ? `?${q}` : ""}`;
    return parseStreamInfo(await this.send({ method: "GET", path, idempotent: true }, opts));
  }

  /** Fetch the sampled JPEG bytes for frame `index` (`GET /v1/streams/{id}/frames/{index}`). */
  async getStreamFrame(
    streamId: string,
    index: number,
    opts: RequestOptions = {},
  ): Promise<Uint8Array> {
    const path = `/v1/streams/${encodeURIComponent(streamId)}/frames/${Math.trunc(index)}`;
    return this.sendBytes({ method: "GET", path, idempotent: true }, opts);
  }

  /** Release a live stream or cancel a video job (`DELETE /v1/streams/{id}` -> HTTP 204). */
  async closeStream(streamId: string, opts: RequestOptions = {}): Promise<CloseResult> {
    const path = `/v1/streams/${encodeURIComponent(streamId)}`;
    const data = (await this.send({ method: "DELETE", path, idempotent: true }, opts)) as Record<
      string,
      unknown
    >;
    if (!Object.keys(data).length) {
      return { stream_id: streamId, frames: 0, usage: {}, closed: true };
    }
    return parseCloseResult(data);
  }

  /** Release an active or held stream (`DELETE /v1/streams/{id}`). */
  async releaseStream(streamId: string, opts: RequestOptions = {}): Promise<void> {
    const path = `/v1/streams/${encodeURIComponent(streamId)}`;
    await this.send({ method: "DELETE", path, idempotent: true }, opts);
  }

  /** Renew a single-use WebSocket token (`POST /v1/streams/{id}/ws-token`). */
  async createStreamToken(streamId: string, opts: RequestOptions = {}): Promise<StreamToken> {
    const path = `/v1/streams/${encodeURIComponent(streamId)}/ws-token`;
    return parseStreamToken(await this.send({ method: "POST", path, idempotent: true }, opts));
  }

  /**
   * Open a `respan-v1` WebSocket using subprotocols `["respan-v1", "respan-auth." + token]`.
   *
   * Per the Span-03 API contract, `ws_token` is never placed in URLs or logs.
   */
  async connectStreamWs(
    streamId: string,
    opts: { model?: string | null; token?: string | null; wsUrl?: string | null } = {},
  ): Promise<WebSocketConnection> {
    const url = opts.wsUrl || wsUrlFor(this.baseUrl, streamId, { model: opts.model ?? null });
    const subprotocols = wsSubprotocols(opts.token ?? null);
    const headers: Record<string, string> = {};
    for (const [k, v] of Object.entries(this.#headers)) {
      if (opts.token && k.toLowerCase() === "authorization") continue;
      headers[k] = v;
    }
    return this.#wsConnector(url, headers, subprotocols);
  }

  // Recorded video jobs (POST /v1/streams -> PUT /video -> poll GET) -----------------

  /** Step 1: create an async recorded-video job (`POST /v1/streams` with `source: "video"`). */
  async createVideoJob(
    watches: WatchesInput = [],
    opts: Omit<
      AnalyzeVideoOptions,
      "framesLimit" | "pollInterval" | "contentType" | "filename"
    > = {},
  ): Promise<StreamInfo> {
    return this.createStream(watches, {
      ...opts,
      source: "video",
      extra: {
        ...(opts.allowVideoLookahead ? { allow_video_lookahead: true } : {}),
        ...opts.extra,
      },
    });
  }

  /** Step 2: upload raw video bytes to `PUT /v1/streams/{id}/video` (HTTP 202). */
  async uploadVideo(
    streamId: string,
    video: VideoInput,
    opts: RequestOptions & { contentType?: string } = {},
  ): Promise<Record<string, unknown>> {
    const { bytes, mime } = await readVideoUpload(video, opts.contentType);
    const call: Call = {
      method: "PUT",
      path: `/v1/streams/${encodeURIComponent(streamId)}/video`,
      body: bytes as BodyInit,
      headers: { "Content-Type": mime },
      idempotent: true,
    };
    return (await this.send(call, opts)) as Record<string, unknown>;
  }

  /** Run a recorded video job (create -> upload -> paginated poll), yielding frames as they land. */
  async *streamVideo(
    video: VideoInput,
    watches: WatchesInput = [],
    opts: AnalyzeVideoOptions = {},
  ): AsyncGenerator<VideoStreamItem> {
    const job = await this.createVideoJob(watches, opts);
    await this.uploadVideo(job.stream_id, video, opts);

    yield {
      type: "header",
      header: {
        video_id: job.stream_id,
        model: job.model,
        fps: job.fps ?? opts.fps ?? 5,
        width: job.width,
        height: job.height,
        duration: null,
      },
    };

    const framesLimit = opts.framesLimit ?? 500;
    const pollInterval = opts.pollInterval ?? 0.5;
    let cursor = 0;
    let totalFrames = 0;
    for (;;) {
      const page = await this.getStream(job.stream_id, {
        ...opts,
        framesCursor: cursor,
        framesLimit,
      });
      const { frames, lastIndex } = jobFrameResults(page);
      for (const frame of frames) {
        totalFrames += 1;
        yield { type: "frame", frame };
      }
      if (page.next_frames_cursor !== null) {
        cursor = page.next_frames_cursor;
        continue;
      }
      if (lastIndex !== null) {
        cursor = lastIndex + 1;
      }
      const status = page.status ?? "done";
      if (status === "done") {
        yield { type: "done", done: { video_id: job.stream_id, frames: totalFrames, usage: {} } };
        return;
      }
      if (status === "failed" || status === "cancelled") {
        throw jobError(page);
      }
      await this.#sleep(pollInterval, opts.signal);
    }
  }

  /** Analyse a recorded video via the `/v1/streams` job API and return all frame results. */
  async analyzeVideo(
    video: VideoInput,
    watches: WatchesInput = [],
    opts: AnalyzeVideoOptions = {},
  ): Promise<VideoAnalysis> {
    let header: VideoStreamHeader | null = null;
    const frames: FrameResult[] = [];
    let usage: Record<string, unknown> = {};
    let videoId = "";
    for await (const item of this.streamVideo(video, watches, opts)) {
      if (item.type === "header") {
        header = item.header;
        videoId = item.header.video_id;
      } else if (item.type === "frame") {
        frames.push(item.frame);
      } else {
        videoId ||= item.done.video_id;
        usage = item.done.usage;
      }
    }
    return {
      video_id: videoId,
      model: header?.model ?? null,
      fps: header?.fps ?? opts.fps ?? 5,
      width: header?.width ?? null,
      height: header?.height ?? null,
      duration: header?.duration ?? null,
      frames,
      usage,
    };
  }

  /** Ask a follow-up question about an analysed video at timestamp `t`. */
  async askVideo(
    videoId: string,
    t: number,
    question: WatchLike,
    opts: RequestOptions = {},
  ): Promise<AskResult> {
    const call: Call = {
      method: "POST",
      path: `/v1/streams/${encodeURIComponent(videoId)}/ask`,
      json: { t: Math.round(t * 1e6) / 1e6, ...coerceWatch(question).asQuestion() },
      idempotent: true,
    };
    return parseAskResult(await this.send(call, opts));
  }
}

export const OpenWatch = Span03;
export type OpenWatch = Span03;
export type OpenWatchOptions = Span03Options;
