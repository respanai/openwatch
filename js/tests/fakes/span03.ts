/**
 * In-process fake of the Span-03 API (HTTP + `respan-v1` WebSocket + recorded video jobs).
 *
 * Matches the verified Span-03 API contract (`STAGING 7f149a84ef`):
 * - Unified `/v1/streams` routes (`POST /v1/streams`, `GET /v1/streams/{id}`,
 *   `DELETE /v1/streams/{id}`, `POST /v1/streams/{id}/ws-token`,
 *   `PUT /v1/streams/{id}/video`, `GET /v1/streams/{id}/frames/{index}`)
 * - `respan-v1` WebSocket with `["respan-v1", "respan-auth." + ws_token]` subprotocol auth
 *   (single-use `ws_token`), 20-byte big-endian frame header, `frame_result`, `ping`/`pong`,
 *   1-based `resumed.resume_from_seq`, `error.is_fatal`, `unavailable` exact retries
 * - Async recorded video job lifecycle (`POST` 201 -> `PUT /video` 202 -> cursor-paginated
 *   `GET` poll -> `GET /frames/{index}`)
 */

import {
  WS_AUTH_SUBPROTOCOL_PREFIX,
  WS_SUBPROTOCOL,
  WebSocketClosed,
  decodeFrameMessage,
  type DecodedFrameHeader,
  type WebSocketConnection,
} from "../../src/client/ws.js";
import { Deferred } from "../../src/internal/async.js";

export const API_KEY = "s3k_test_key";
export const BASE_URL = "https://fake.span03";

/** A minimal JPEG: valid SOI/SOF0/EOI markers (enough for size sniffing), no image data. */
export function jpeg(width = 1280, height = 720): Uint8Array<ArrayBuffer> {
  const sof = [
    0x08,
    height >> 8,
    height & 0xff,
    width >> 8,
    width & 0xff,
    0x03,
    ...Array(9).fill(0),
  ];
  const length = sof.length + 2;
  return new Uint8Array([0xff, 0xd8, 0xff, 0xc0, length >> 8, length & 0xff, ...sof, 0xff, 0xd9]);
}

export const JPEG = jpeg();
export const PNG = new Uint8Array([
  0x89,
  0x50,
  0x4e,
  0x47,
  0x0d,
  0x0a,
  0x1a,
  0x0a,
  ...Array(16).fill(0),
]);

type Json = Record<string, unknown>;
export type Script = (watch: Json, index: number, t: number) => Json;

interface Stream {
  stream_id: string;
  source: "live" | "video";
  status: string;
  model: string;
  width: number;
  height: number;
  fps: number;
  watches: Json[];
  frames: number;
  last_t: number | null;
  ws_attached_once: boolean;
  memory_window_secs?: number;
  idle_timeout_secs?: number;
  max_duration_secs?: number;
  ws_url?: string;
  ws_token?: string;
  ws_token_expires_at?: string;
  video_frames?: Json[];
  probe?: Json | null;
  polls?: number;
  bytesLen?: number | null;
}

export interface FakeOptions {
  script?: Script;
  weight?: string;
  weights?: string[];
  coldStarts?: number;
  busy?: number;
  modelBusy?: number;
  frameDelay?: number;
  askDelay?: number;
  dropStreamAfter?: number | null;
  wsDropAfter?: number | null;
  wsCloseAfter?: number | null;
  wsCloseCode?: number | null;
  wsCloseReason?: string;
  wsUnavailableCount?: number;
  wsDirectOnly?: boolean;
  videoFrames?: number;
  videoPageSize?: number | null;
  videoPollSteps?: number;
  videoErrorAfter?: number | null;
  /** Fail this many requests with a network error before they reach the "server". */
  networkErrors?: number;
}

function error(status: number, code: string, message: string, extra: Json = {}): Response {
  return Response.json({ error: { code, message, ...extra } }, { status });
}

const sleep = (s: number) => new Promise((resolve) => setTimeout(resolve, s * 1000));

type WorkItem =
  { kind: "frame"; header: DecodedFrameHeader; image: Uint8Array } | { kind: "ask"; msg: Json };

class FakeWebSocketConnection implements WebSocketConnection {
  private readonly out: (string | WebSocketClosed)[] = [];
  private outWaiter: Deferred | null = null;
  private readonly work: WorkItem[] = [];
  private workWaiter: Deferred | null = null;
  private closed = false;
  private closeCode = 1000;
  private closeReason = "";
  private framesOnConn = 0;

  constructor(
    private readonly fake: FakeSpan03,
    private readonly streamId: string,
    resumed = false,
  ) {
    const stream = fake.streams.get(streamId)!;
    if (resumed) {
      this.emit({
        type: "resumed",
        resume_from_seq: stream.frames + 1, // 1-based next model step
        last_t: stream.last_t,
        state_lost: false,
      });
    }
    void this.runWorker();
  }

  private emit(payload: Json): void {
    if (this.closed) return;
    this.out.push(JSON.stringify(payload));
    const w = this.outWaiter;
    this.outWaiter = null;
    w?.resolve();
  }

  private serverClose(code: number, reason = ""): void {
    if (this.closed) return;
    this.closed = true;
    this.closeCode = code;
    this.closeReason = reason;
    this.out.push(new WebSocketClosed(code, reason));
    const ow = this.outWaiter;
    this.outWaiter = null;
    ow?.resolve();
    const ww = this.workWaiter;
    this.workWaiter = null;
    ww?.resolve();
  }

  private wakeWorker(): void {
    const w = this.workWaiter;
    this.workWaiter = null;
    w?.resolve();
  }

  async sendText(data: string): Promise<void> {
    if (this.closed) throw new WebSocketClosed(this.closeCode, this.closeReason);
    const msg = JSON.parse(data) as Json;
    this.fake.wsMessagesIn.push(msg);
    if (msg.type === "ping") {
      this.emit({ type: "pong", ts_ms: Number(msg.ts_ms) });
      return;
    }
    if (msg.type === "ask") {
      this.work.push({ kind: "ask", msg });
      this.wakeWorker();
      return;
    }
    if (msg.type === "close") {
      this.serverClose(1000, "client_request");
    }
  }

  async sendBytes(data: Uint8Array): Promise<void> {
    if (this.closed) throw new WebSocketClosed(this.closeCode, this.closeReason);
    const { header, image } = decodeFrameMessage(data);
    this.fake.wsMessagesIn.push({ ...header, type: "frame", mime: header.type });
    this.work.push({ kind: "frame", header, image });
    this.wakeWorker();
  }

  async recv(): Promise<string | Uint8Array> {
    while (!this.out.length) {
      this.outWaiter ??= new Deferred();
      await this.outWaiter.promise;
    }
    const item = this.out.shift()!;
    if (item instanceof WebSocketClosed) throw item;
    return item;
  }

  async close(code = 1000, reason = ""): Promise<void> {
    this.serverClose(code, reason);
  }

  private async runWorker(): Promise<void> {
    while (!this.closed) {
      if (!this.work.length) {
        this.workWaiter ??= new Deferred();
        await this.workWaiter.promise;
        continue;
      }
      const item = this.work.shift()!;
      const stream = this.fake.streams.get(this.streamId);
      if (!stream) {
        this.serverClose(4004, "unknown_stream");
        return;
      }
      if (item.kind === "frame") {
        const clientSeq = item.header.client_seq;
        const t = item.header.t;
        if (this.fake.frameDelay) {
          await sleep(this.fake.frameDelay);
          if (this.closed) return;
        }
        if (this.fake.wsUnavailableCount > 0) {
          this.fake.wsUnavailableCount -= 1;
          this.emit({
            type: "error",
            request_id: null,
            client_seq: clientSeq,
            code: "unavailable",
            message: "Worker unavailable. Retry this frame.",
            is_fatal: false,
          });
          continue;
        }
        if (stream.last_t !== null && t <= stream.last_t) {
          this.emit({
            type: "error",
            request_id: null,
            client_seq: clientSeq,
            code: "non_monotonic_time",
            message: `frame time ${t} is not after ${stream.last_t}`,
            is_fatal: false,
          });
          continue;
        }
        const isJpeg = item.image[0] === 0xff && item.image[1] === 0xd8;
        const isPng = item.image[0] === 0x89 && item.image[1] === 0x50;
        const isWebp =
          item.image.byteLength >= 12 &&
          item.image[0] === 0x52 &&
          item.image[1] === 0x49 &&
          item.image[8] === 0x57 &&
          item.image[9] === 0x45;
        if (!isJpeg && !isPng && !isWebp) {
          this.emit({
            type: "error",
            request_id: null,
            client_seq: clientSeq,
            code: "bad_request",
            message: "could not decode the image (JPEG, PNG or WebP)",
            is_fatal: false,
          });
          continue;
        }
        this.fake.frameBodies.push(item.image);
        const index = stream.frames;
        stream.frames += 1;
        stream.last_t = t;
        this.framesOnConn += 1;
        const answers = stream.watches.length
          ? stream.watches.map((w) => ({ name: w.name, ...this.fake.answer(w, index, t) }))
          : [
              {
                name: "example-app@gpu-mock-01",
                type: "yes_no",
                conf: 1.0,
                t,
                value: true,
                probs: { yes: 1.0, no: 0.0 },
              },
            ];
        this.emit({
          type: "frame_result",
          client_seq: clientSeq,
          frame: index,
          t,
          answers,
          latency_ms: 12.0,
          usage: { u: `f1.${this.streamId}.${index}` },
          timing: { server_ms: 12.0, batch: 1 },
        });
        if (this.fake.dropStreamAfter !== null && stream.frames >= this.fake.dropStreamAfter) {
          this.fake.dropStreamAfter = null;
          this.fake.streams.delete(this.streamId);
          this.serverClose(4004, "stream_lost");
          return;
        }
        if (this.fake.wsDropAfter !== null && this.framesOnConn >= this.fake.wsDropAfter) {
          this.fake.wsDropAfter = null;
          this.serverClose(1006, "network_drop");
          return;
        }
        if (this.fake.wsCloseAfter !== null && this.framesOnConn >= this.fake.wsCloseAfter) {
          const code = this.fake.wsCloseCode ?? 4503;
          const reason = this.fake.wsCloseReason;
          this.fake.wsCloseAfter = null;
          this.fake.wsCloseCode = null;
          this.serverClose(code, reason);
          return;
        }
      } else {
        const reqId = typeof item.msg.id === "string" ? item.msg.id : "";
        const question = item.msg.question as Json;
        if (this.fake.askDelay) {
          await sleep(this.fake.askDelay);
          if (this.closed) return;
        }
        if (stream.frames === 0) {
          this.emit({
            type: "error",
            request_id: null,
            client_seq: null,
            id: reqId,
            code: "no_frames_yet",
            message: "ask needs at least one answered frame",
            is_fatal: false,
          });
          continue;
        }
        const answer = this.fake.answer(question, stream.frames - 1, stream.last_t!);
        this.emit({
          type: "ask_result",
          id: reqId,
          frame: stream.frames - 1,
          t: stream.last_t,
          answer,
          usage: { u: "a1" },
          timing: { server_ms: 30.0 },
        });
      }
    }
  }
}

export class FakeSpan03 {
  script: Script;
  weight: string;
  weights: Set<string>;
  coldStarts: number;
  busy: number;
  modelBusy: number;
  frameDelay: number;
  askDelay: number;
  dropStreamAfter: number | null;
  wsDropAfter: number | null;
  wsCloseAfter: number | null;
  wsCloseCode: number | null;
  wsCloseReason: string;
  wsUnavailableCount: number;
  wsDirectOnly: boolean;
  videoFrames: number;
  videoPageSize: number | null;
  videoPollSteps: number;
  videoErrorAfter: number | null;
  networkErrors: number;
  allowedFps = new Set([5, 6, 8, 10]);
  streams = new Map<string, Stream>();
  tokens = new Map<string, string>();
  videos = new Map<string, Stream>();
  calls: string[] = [];
  openBodies: Json[] = [];
  idempotencyKeys: (string | null)[] = [];
  wsConnections = 0;
  wsMessagesIn: Json[] = [];
  wsHeadersIn: Record<string, string>[] = [];
  wsSubprotocolsIn: string[][] = [];
  wsUrlsIn: string[] = [];
  /** Bodies of frame uploads, in arrival order. */
  frameBodies: Uint8Array[] = [];
  private nextId = 1;

  constructor(opts: FakeOptions = {}) {
    this.script = opts.script ?? (() => ({}));
    this.weight = opts.weight ?? "v14";
    this.weights = new Set(opts.weights ?? ["v13", "v14"]);
    this.coldStarts = opts.coldStarts ?? 0;
    this.busy = opts.busy ?? 0;
    this.modelBusy = opts.modelBusy ?? 0;
    this.frameDelay = opts.frameDelay ?? 0;
    this.askDelay = opts.askDelay ?? 0;
    this.dropStreamAfter = opts.dropStreamAfter ?? null;
    this.wsDropAfter = opts.wsDropAfter ?? null;
    this.wsCloseAfter = opts.wsCloseAfter ?? null;
    this.wsCloseCode = opts.wsCloseCode ?? null;
    this.wsCloseReason = opts.wsCloseReason ?? "";
    this.wsUnavailableCount = opts.wsUnavailableCount ?? 0;
    this.wsDirectOnly = opts.wsDirectOnly ?? false;
    this.videoFrames = opts.videoFrames ?? 5;
    this.videoPageSize = opts.videoPageSize ?? null;
    this.videoPollSteps = opts.videoPollSteps ?? 1;
    this.videoErrorAfter = opts.videoErrorAfter ?? null;
    this.networkErrors = opts.networkErrors ?? 0;
  }

  /** A `fetch` bound to this fake. */
  readonly fetch = async (input: string, init: RequestInit = {}): Promise<Response> => {
    const request = new Request(input, init);
    if (this.networkErrors > 0) {
      this.networkErrors -= 1;
      throw new TypeError("fetch failed");
    }
    const path = new URL(request.url).pathname;
    if (this.frameDelay && path.endsWith("/frames")) await sleep(this.frameDelay);
    if (this.askDelay && path.endsWith("/ask")) await sleep(this.askDelay);
    return this.handle(request);
  };

  /** A `respan-v1` WebSocket connector bound to this fake. */
  readonly wsConnect = async (
    url: string,
    headers: Record<string, string>,
    subprotocols: readonly string[],
  ): Promise<WebSocketConnection> => {
    const parsed = new URL(url);
    this.calls.push(`WS ${parsed.pathname}`);
    this.wsHeadersIn.push({ ...headers });
    this.wsSubprotocolsIn.push([...subprotocols]);
    this.wsUrlsIn.push(url);
    if (!subprotocols.includes(WS_SUBPROTOCOL)) {
      throw new WebSocketClosed(1002, `missing subprotocol ${WS_SUBPROTOCOL}`);
    }
    const parts = parsed.pathname.replace(/^\/+|\/+$/g, "").split("/");
    if (parts.length !== 4 || parts[0] !== "v1" || parts[1] !== "streams" || parts[3] !== "ws") {
      throw new WebSocketClosed(4004, "unknown_stream");
    }
    const streamId = parts[2]!;
    const model = parsed.searchParams.get("model");
    // Per Span-03 API contract (Page 3), ws_token is passed via subprotocol
    // `respan-auth.<ws_token>` and is single-use. Never accept ws_token in query string.
    let subprotoToken: string | null = null;
    for (const proto of subprotocols) {
      if (proto.startsWith(WS_AUTH_SUBPROTOCOL_PREFIX)) {
        subprotoToken = proto.slice(WS_AUTH_SUBPROTOCOL_PREFIX.length);
        break;
      }
    }
    const auth = headers.Authorization ?? headers.authorization;
    const tokenAuthed = subprotoToken !== null && this.tokens.get(subprotoToken) === streamId;
    const authed = tokenAuthed || auth === `Bearer ${API_KEY}`;
    if (!authed) throw new WebSocketClosed(4001, "unauthorized");
    if (tokenAuthed && subprotoToken !== null) {
      // Enforce single-use ws_token semantics (contract Page 3).
      this.tokens.delete(subprotoToken);
    }

    if (headers["X-Data-Respan-Params"]) {
      JSON.parse(atob(headers["X-Data-Respan-Params"]));
    }

    let stream = this.streams.get(streamId);
    if (!stream) {
      if (model && !streamId.startsWith("st_fake_")) {
        stream = {
          stream_id: streamId,
          source: "live",
          status: "active",
          model,
          width: 1280,
          height: 720,
          fps: 5,
          watches: [],
          frames: 0,
          last_t: null,
          ws_attached_once: false,
          memory_window_secs: 60,
          idle_timeout_secs: 30,
          max_duration_secs: 1800,
        };
        this.streams.set(streamId, stream);
      } else {
        throw new WebSocketClosed(4004, `unknown stream ${streamId}`);
      }
    }
    const resumed = stream.ws_attached_once;
    stream.ws_attached_once = true;
    this.wsConnections += 1;
    return new FakeWebSocketConnection(this, streamId, resumed);
  };

  private async handle(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname;
    this.calls.push(`${request.method} ${path}`);
    if (path === "/health") return this.health();
    if (request.headers.get("authorization") !== `Bearer ${API_KEY}`) {
      return error(401, "unauthorized", "missing or wrong API key");
    }
    if (this.coldStarts > 0) {
      this.coldStarts -= 1;
      return error(503, "engine_starting", "cold start", { retry_after: 15 });
    }
    if (path === "/v1/models") return this.models();
    const parts = path.replace(/^\/+|\/+$/g, "").split("/");
    if (parts[0] === "v1" && parts[1] === "watch_videos") {
      if (parts.length === 4 && parts[3] === "ask" && request.method === "POST") {
        return this.askVideo(parts[2]!, (await request.json()) as Json);
      }
      return error(404, "not_found", path);
    }
    if (parts[0] !== "v1" || parts[1] !== "streams") return error(404, "not_found", path);
    if (parts.length === 2 && request.method === "POST") {
      if (this.wsDirectOnly) return error(404, "not_found", path);
      const body = (await request.json()) as Json;
      this.openBodies.push(body);
      this.idempotencyKeys.push(request.headers.get("idempotency-key"));
      return this.open(body);
    }
    if (parts.length === 3 && request.method === "DELETE") {
      // Span-03 contract: DELETE /v1/streams/{id} is idempotent HTTP 204.
      this.streams.delete(parts[2]!);
      return new Response(null, { status: 204 });
    }
    const streamId = parts[2]!;
    const stream = this.streams.get(streamId);
    if (!stream) return error(404, "unknown_stream", `unknown stream ${streamId}`);
    if (parts.length === 3 && request.method === "GET") {
      if (stream.source === "video") return this.pollVideoJob(stream, url);
      return Response.json(stream);
    }
    if (parts.length === 4 && parts[3] === "ws-token" && request.method === "POST") {
      const token = `wt_fake_${this.nextId++}`;
      this.tokens.set(token, streamId);
      return Response.json({
        ws_token: token,
        ws_url: `wss://fake.span03/v1/streams/${streamId}/ws`,
        ws_token_expires_at: "2026-12-15T12:00:00Z",
      });
    }
    if (parts.length === 4 && parts[3] === "video" && request.method === "PUT") {
      return this.uploadVideo(streamId, stream, request);
    }
    if (parts.length === 5 && parts[3] === "frames" && request.method === "GET") {
      const idx = Number(parts[4]);
      const videoFrames = stream.video_frames ?? [];
      if (idx < 0 || (videoFrames.length > 0 && idx >= videoFrames.length)) {
        return error(404, "not_found", `frame ${idx} not found`);
      }
      return new Response(JPEG, { status: 200, headers: { "content-type": "image/jpeg" } });
    }
    if (parts.length === 4 && parts[3] === "frames" && request.method === "POST") {
      return this.frame(streamId, stream, url, request);
    }
    if (parts.length === 4 && parts[3] === "ask" && request.method === "POST") {
      if (stream.source === "video") {
        return this.askVideo(streamId, (await request.json()) as Json);
      }
      return this.ask(stream, (await request.json()) as Json);
    }
    return error(404, "not_found", path);
  }

  private health(): Response {
    const ready = this.coldStarts === 0;
    return Response.json({
      ok: ready,
      state: ready ? "ready" : "starting",
      model: this.weight,
      streams: this.streams.size,
      slots_used: 4 * this.streams.size,
      slots: 8,
      pointer_date: "2026-12-09T00:34:39+0000",
    });
  }

  private models(): Response {
    const allowed = [5, 6, 8, 10];
    const models: Json[] = [{ name: "span-03", weight: this.weight, fps_allowed: allowed }];
    for (const w of [...this.weights].sort()) {
      models.push({ name: `span-03-${w}`, weight: w, fps_allowed: allowed });
    }
    models.push({ name: "v12-6000", weight: null, fps_allowed: null });
    return Response.json({ latest: this.weight, generation: "span-03", models });
  }

  private open(body: Json): Response {
    if (this.busy > 0) {
      this.busy -= 1;
      return error(429, "too_many_streams", "8 of 8 stream slots are in use", { retry_after: 30 });
    }
    if (this.modelBusy > 0) {
      this.modelBusy -= 1;
      return error(409, "model_busy", "the model is busy", { retry_after: 5 });
    }
    const source = body.source === "video" ? "video" : "live";
    const model = typeof body.model === "string" ? body.model : "span-03";
    const weight = model === "span-03" ? this.weight : model.replace(/^span-03-/, "");
    if (!this.weights.has(weight)) {
      return error(400, "bad_request", `unknown model '${model}'; see GET /v1/models`);
    }
    const fps = Number(body.fps ?? 5);
    if (!this.allowedFps.has(fps)) {
      return error(400, "bad_request", `model ${weight} was trained at 5, 6, 8, 10 fps`);
    }
    const watches = (body.watches as Json[] | undefined) ?? [];
    const names = watches.map((w) => w.name);
    if (new Set(names).size !== names.length) {
      return error(400, "bad_request", "watch names must be unique");
    }

    if (source === "video") {
      const streamId = `vid_fake_${this.nextId++}`;
      const resolvedModel = `span-03-${weight}`;
      const record: Stream = {
        stream_id: streamId,
        source: "video",
        status: "uploading",
        model: resolvedModel,
        width: Number(body.width ?? 1280),
        height: Number(body.height ?? 720),
        fps,
        watches,
        frames: 0,
        last_t: null,
        ws_attached_once: false,
        video_frames: [],
        probe: null,
        polls: 0,
        bytesLen: null,
      };
      this.streams.set(streamId, record);
      this.videos.set(streamId, record);
      return Response.json(
        {
          stream_id: streamId,
          source: "video",
          status: "uploading",
          model: resolvedModel,
          fps,
        },
        { status: 201 },
      );
    }

    const width = Number(body.width ?? 1280);
    const height = Math.floor(Number(body.height ?? 720) / 32) * 32;
    const streamId = `st_fake_${this.nextId++}`;
    const wsToken = `wt_fake_${this.nextId++}`;
    this.tokens.set(wsToken, streamId);
    const wsUrl = `wss://fake.span03/v1/streams/${streamId}/ws`;
    const wsTokenExpiresAt = "2026-12-15T12:00:00Z";
    const stream: Stream = {
      stream_id: streamId,
      source: "live",
      status: "active",
      model: `span-03-${weight}`,
      width,
      height,
      fps,
      watches,
      frames: 0,
      last_t: null,
      ws_attached_once: false,
      memory_window_secs: 60,
      idle_timeout_secs: 30,
      max_duration_secs: 1800,
      ws_url: wsUrl,
      ws_token: wsToken,
      ws_token_expires_at: wsTokenExpiresAt,
    };
    this.streams.set(streamId, stream);
    return Response.json(
      {
        stream_id: streamId,
        source: "live",
        status: "active",
        model: stream.model,
        width,
        height,
        fps,
        model_width: 1184,
        model_height: 672,
        memory_window_secs: 60,
        idle_timeout_secs: 30,
        max_duration_secs: 1800,
        ws_url: wsUrl,
        ws_token: wsToken,
        ws_token_expires_at: wsTokenExpiresAt,
      },
      { status: 201 },
    );
  }

  private async uploadVideo(streamId: string, stream: Stream, request: Request): Promise<Response> {
    if (stream.source !== "video") {
      return error(400, "bad_request", "not a video stream");
    }
    const ctype = request.headers.get("content-type") ?? "";
    let sizeBytes: number;
    if (ctype.includes("multipart/form-data")) {
      const form = await request.formData();
      const rawFile = form.get("file");
      sizeBytes = rawFile instanceof Blob ? rawFile.size : 0;
    } else {
      sizeBytes = (await request.arrayBuffer()).byteLength;
    }
    if (!sizeBytes) return error(400, "bad_request", "empty video upload");

    const fps = stream.fps;
    const count = this.videoFrames;
    const frames: Json[] = [];
    for (let idx = 0; idx < count; idx += 1) {
      const t = Math.round((idx / fps) * 1e6) / 1e6;
      const answers = stream.watches.map((w) => ({ name: w.name, ...this.answer(w, idx, t) }));
      frames.push({
        index: idx,
        t,
        status: "ok",
        response: {
          frame: idx,
          t,
          answers,
          usage: { u: `v1.${streamId}.${idx}` },
          timing: { server_ms: 15.0 },
        },
        error: null,
      });
    }
    stream.status = "queued";
    stream.bytesLen = sizeBytes;
    stream.video_frames = frames;
    stream.probe = {
      duration_secs: Math.round((count / fps) * 1e6) / 1e6,
      width: 1280,
      height: 720,
      native_fps: 30.0,
      codec: "h264",
      frame_count: count,
    };
    return Response.json(
      { stream_id: streamId, status: "queued", size_bytes: sizeBytes },
      { status: 202 },
    );
  }

  private pollVideoJob(stream: Stream, url: URL): Response {
    stream.polls = (stream.polls ?? 0) + 1;
    const polls = stream.polls;
    const allFrames = stream.video_frames ?? [];
    const cursor = Number(url.searchParams.get("frames_cursor") ?? "0");
    let limit = Number(url.searchParams.get("frames_limit") ?? "100");
    if (this.videoPageSize !== null) {
      limit = Math.min(limit, this.videoPageSize);
    }

    if (this.videoErrorAfter !== null && cursor >= this.videoErrorAfter) {
      stream.status = "failed";
      return Response.json({
        stream_id: stream.stream_id,
        source: "video",
        status: "failed",
        model: stream.model,
        fps: stream.fps,
        probe: stream.probe ?? null,
        progress: {
          total_frames: allFrames.length,
          completed_frames: cursor,
          failed_frames: 1,
        },
        frames: [],
        next_frames_cursor: null,
        error: { code: "decode_failed", message: "corrupt video stream" },
      });
    }

    if (this.videoErrorAfter !== null) {
      const available = allFrames.slice(0, this.videoErrorAfter);
      const page = available.slice(cursor, cursor + limit);
      const status = page.length === 0 ? "failed" : "running";
      const nextCursor = status === "failed" ? null : cursor + page.length;
      return Response.json({
        stream_id: stream.stream_id,
        source: "video",
        status,
        model: stream.model,
        fps: stream.fps,
        probe: stream.probe ?? null,
        progress: {
          total_frames: allFrames.length,
          completed_frames: cursor + page.length,
          failed_frames: status === "failed" ? 1 : 0,
        },
        frames: page,
        next_frames_cursor: nextCursor,
        error:
          status === "failed" ? { code: "decode_failed", message: "corrupt video stream" } : null,
      });
    }

    let readyCount = allFrames.length;
    let status: string;
    if (polls < this.videoPollSteps) {
      readyCount = Math.floor((allFrames.length * polls) / this.videoPollSteps);
      status = "running";
    } else {
      status = "done";
    }
    stream.status = status;
    const available = allFrames.slice(0, readyCount);
    const page = available.slice(cursor, cursor + limit);
    const hasMore = cursor + page.length < readyCount;
    const nextCursor = hasMore ? cursor + page.length : null;
    return Response.json({
      stream_id: stream.stream_id,
      source: "video",
      status,
      model: stream.model,
      fps: stream.fps,
      probe: stream.probe ?? null,
      progress: {
        total_frames: allFrames.length,
        completed_frames: readyCount,
        failed_frames: 0,
      },
      frames: page,
      next_frames_cursor: nextCursor,
      error: null,
    });
  }

  private askVideo(videoId: string, body: Json): Response {
    const video = this.videos.get(videoId);
    if (!video) return error(404, "unknown_stream", `unknown video ${videoId}`);
    const t = Number(body.t ?? 0);
    const frames = video.video_frames ?? [];
    const idx = frames.length
      ? Math.max(0, Math.min(frames.length - 1, Math.round(t * video.fps)))
      : 0;
    const answer = this.answer(body, idx, t);
    return Response.json({
      frame: idx,
      t,
      answer,
      usage: { u: "av1" },
      timing: { server_ms: 25.0 },
    });
  }

  answer(watch: Json, index: number, t: number): Json {
    const kind = String(watch.type);
    let base: Json = { type: kind, t, where: null, conf: 0.6 };
    if (kind === "moment") {
      base = {
        ...base,
        fired: false,
        value: false,
        instances: [],
        t: Math.round((t - 0.05) * 1e6) / 1e6,
      };
    } else if (kind === "yes_no") {
      base = { ...base, value: false, probs: { yes: 0.4, no: 0.6 } };
    } else if (kind === "choice") {
      base = { ...base, value: (watch.options as string[])[0] };
    } else if (kind === "number") {
      base = { ...base, value: 1.2 };
    } else if (kind === "point") {
      base = { ...base, where: { point: [0.5, 0.5] }, value: [0.5, 0.5] };
    } else if (kind === "box") {
      base = {
        ...base,
        where: { point: [0.5, 0.5], box: [0.4, 0.4, 0.6, 0.6] },
        value: [0.4, 0.4, 0.6, 0.6],
      };
    }
    base = { ...base, ...this.script(watch, index, t) };
    if (kind === "moment") base.value = base.fired;
    return base;
  }

  private async frame(
    streamId: string,
    stream: Stream,
    url: URL,
    request: Request,
  ): Promise<Response> {
    const raw = url.searchParams.get("t");
    if (raw === null) {
      return error(400, "bad_request", "query parameter t (seconds, increasing) is required");
    }
    const t = Number(raw);
    if (stream.last_t !== null && t <= stream.last_t) {
      return error(409, "time_not_increasing", `frame time ${t} is not after ${stream.last_t}`);
    }
    const body = new Uint8Array(await request.arrayBuffer());
    const isJpeg = body[0] === 0xff && body[1] === 0xd8;
    const isPng = body[0] === 0x89 && body[1] === 0x50;
    if (!isJpeg && !isPng)
      return error(400, "bad_request", "could not decode the image (JPEG or PNG)");
    this.frameBodies.push(body);
    const index = stream.frames;
    stream.frames += 1;
    stream.last_t = t;
    const answers = stream.watches.map((w) => ({ name: w.name, ...this.answer(w, index, t) }));
    if (this.dropStreamAfter !== null && stream.frames >= this.dropStreamAfter) {
      this.dropStreamAfter = null;
      this.streams.delete(streamId);
    }
    return Response.json({
      frame: index,
      t,
      answers,
      usage: { u: `f1.${streamId}.${index}` },
      timing: { server_ms: 12.0 },
    });
  }

  private ask(stream: Stream, body: Json): Response {
    if (stream.frames === 0)
      return error(409, "no_frames_yet", "ask needs at least one answered frame");
    if (body.type === "choice" && ((body.options as string[] | undefined) ?? []).length < 2) {
      return error(400, "bad_request", "options must be 2 to 16 non-empty strings");
    }
    const answer = this.answer(body, stream.frames - 1, stream.last_t!);
    return Response.json({
      frame: stream.frames - 1,
      t: stream.last_t,
      answer,
      usage: { u: "a1" },
      timing: { server_ms: 30.0 },
    });
  }
}
