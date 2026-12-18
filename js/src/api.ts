import { OpenWatchError } from "./error.js";
import { env, resolveBaseUrl } from "./internal/gateway.js";
import {
  DEFAULT_MODEL,
  TIMEOUTS_S,
  HTTP_RETRY_STATUSES,
  type StreamConfig,
  type CreateStreamResponse,
  raiseForHttpStatus,
} from "./protocol.js";
import { prepareFilters } from "./filters.js";
import { attachWsUrl, openWebSocketAndAwaitAck } from "./transport.js";
import { Stream } from "./stream.js";

/** Safe retryable HTTP statuses for `POST /v1/streams` stream creation (N3). */
const POST_CREATE_RETRY_STATUSES: readonly number[] = [429, 503];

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
