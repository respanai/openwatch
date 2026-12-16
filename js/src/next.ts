/**
 * A server-side proxy for Span-03, for Next.js route handlers (or any server
 * that speaks the Fetch API: Hono, Remix, Cloudflare Workers, ...).
 *
 * The browser talks to your app; the proxy adds `Authorization` from
 * `RESPAN_API_KEY` (fallback: `OPENWATCH_API_KEY` / `SPAN03_API_KEY`) on the server, so the key never reaches the client.
 *
 * ```ts
 * // app/api/span03/[...path]/route.ts
 * import { createSpan03Proxy } from "openwatch/next";
 *
 * export const { GET, POST, DELETE } = createSpan03Proxy({
 *   authorize: async (request) => Boolean(await getSession(request)),
 * });
 * ```
 *
 * In the browser: `new Span03({ baseUrl: "/api/span03" })`.
 */

import { DEFAULT_BASE_URL } from "./internal/gateway.js";

export const DEFAULT_UPSTREAM = DEFAULT_BASE_URL;

/** Result of `authorize`: allow, deny (401), or a response to return as-is. */
export type AuthorizeResult = boolean | Response | void | undefined;

export interface Span03ProxyOptions {
  /** API key. Defaults to `process.env.RESPAN_API_KEY` (fallback: `OPENWATCH_API_KEY` / `SPAN03_API_KEY`), read on every request. */
  apiKey?: string | (() => string | undefined);
  /** Upstream API root. Defaults to `process.env.OPENWATCH_BASE_URL` (fallback: `SPAN03_BASE_URL`), then the public gateway. */
  baseUrl?: string;
  /**
   * Extra headers for upstream requests, added server-side (e.g. a Cloudflare
   * Access service token: `CF-Access-Client-Id` / `CF-Access-Client-Secret`).
   */
  headers?: Record<string, string> | (() => Record<string, string>);
  /**
   * Gate each request with the host app's own auth. Return `true` to allow,
   * `false` (or nothing) to answer 401, or a `Response` to return it instead.
   * Required, so a key is never exposed by accident: pass `() => true` to make
   * the proxy public on purpose.
   */
  authorize: (request: Request) => AuthorizeResult | Promise<AuthorizeResult>;
  /**
   * Name of the catch-all route segment (`[...path]`). Used when the handler is
   * called with Next.js route context.
   */
  param?: string;
  /**
   * Path prefix to strip when there is no route context, e.g. `/api/span03`.
   * Without it the API path is found by its `/v1/` or `/health` suffix.
   */
  prefix?: string;
  /** Largest request body forwarded for frames/JSON, in bytes. Default 16 MiB. */
  maxBodyBytes?: number;
  /** Largest request body forwarded for `POST /v1/watch_videos`, in bytes. Default 512 MiB. */
  maxVideoBodyBytes?: number;
  /** Upstream connect/header timeout in seconds. Default 120. */
  timeout?: number;
  /** `fetch` used for upstream calls (defaults to the global one). */
  fetch?: (input: string, init: RequestInit) => Promise<Response>;
}

/** Next.js route context: `params` is a promise since Next 15. */
export interface RouteContext {
  params?: Promise<Record<string, string | string[] | undefined>> | Record<string, unknown>;
}

export type RouteHandler = (request: Request, context?: RouteContext) => Promise<Response>;

export interface Span03Proxy {
  GET: RouteHandler;
  POST: RouteHandler;
  PUT: RouteHandler;
  DELETE: RouteHandler;
  /** Handles any method; the same function as `GET`, `POST`, `PUT` and `DELETE`. */
  handle: RouteHandler;
}

const STREAM_ID = "[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}";

/** Endpoints the proxy forwards, with the methods each allows (Span-03 `/v1/streams` contract). */
const ROUTES: readonly [RegExp, readonly string[]][] = [
  [/^health$/, ["GET"]],
  [/^v1\/models$/, ["GET"]],
  [/^v1\/streams$/, ["POST"]],
  [new RegExp(`^v1/streams/${STREAM_ID}$`), ["GET", "DELETE"]],
  [new RegExp(`^v1/streams/${STREAM_ID}/ws-token$`), ["POST"]],
  [new RegExp(`^v1/streams/${STREAM_ID}/video$`), ["PUT"]],
  [new RegExp(`^v1/streams/${STREAM_ID}/frames/[0-9]+$`), ["GET"]],
  [new RegExp(`^v1/streams/${STREAM_ID}/frames$`), ["POST"]],
  [new RegExp(`^v1/streams/${STREAM_ID}/ask$`), ["POST"]],
];

/** Request headers forwarded upstream. Cookies and the host's auth never leave the app. */
const FORWARD_REQUEST = ["content-type", "accept", "x-data-respan-params", "idempotency-key"];
/** Response headers passed back to the browser. */
const FORWARD_RESPONSE = ["content-type", "retry-after", "x-respan-request-id", "x-respan-log-id"];

function env(name: string): string | undefined {
  const proc = (globalThis as { process?: { env?: Record<string, string | undefined> } }).process;
  return proc?.env?.[name];
}

function apiError(status: number, code: string, message: string): Response {
  return Response.json(
    { error: { code, message } },
    { status, headers: { "cache-control": "no-store" } },
  );
}

async function routePath(
  request: Request,
  context: RouteContext | undefined,
  options: Span03ProxyOptions,
): Promise<string | null> {
  const param = options.param ?? "path";
  const params = context?.params ? await context.params : undefined;
  const segments = params?.[param];
  if (Array.isArray(segments)) return segments.map(String).join("/");
  if (typeof segments === "string") return segments;

  const pathname = new URL(request.url).pathname;
  if (options.prefix) {
    const prefix = options.prefix.replace(/\/+$/, "");
    if (!pathname.startsWith(`${prefix}/`)) return null;
    return pathname.slice(prefix.length + 1);
  }
  const v1 = pathname.indexOf("/v1/");
  if (v1 >= 0) return pathname.slice(v1 + 1);
  if (pathname.endsWith("/health")) return "health";
  return null;
}

async function readBody(request: Request, limit: number): Promise<ArrayBuffer | Response> {
  const declared = Number(request.headers.get("content-length") ?? "0");
  if (declared > limit) return apiError(413, "payload_too_large", `body exceeds ${limit} bytes`);
  if (!request.body) return new ArrayBuffer(0);
  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > limit) {
        await reader.cancel().catch(() => undefined);
        return apiError(413, "payload_too_large", `body exceeds ${limit} bytes`);
      }
      chunks.push(value);
    }
  } finally {
    reader.releaseLock();
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out.buffer;
}

/** Create route handlers that forward Span-03 requests with the server's API key. */
export function createSpan03Proxy(options: Span03ProxyOptions): Span03Proxy {
  if (typeof options?.authorize !== "function") {
    throw new TypeError(
      "createSpan03Proxy needs an authorize(request) function; use () => true to allow everyone",
    );
  }
  const maxBody = options.maxBodyBytes ?? 16 * 1024 * 1024;
  const maxVideoBody = options.maxVideoBodyBytes ?? 512 * 1024 * 1024;
  const timeout = (options.timeout ?? 120) * 1000;

  const handle: RouteHandler = async (request, context) => {
    let verdict: AuthorizeResult;
    try {
      verdict = await options.authorize(request);
    } catch {
      verdict = false;
    }
    if (verdict instanceof Response) return verdict;
    if (verdict !== true) return apiError(401, "unauthorized", "not signed in");

    const path = await routePath(request, context, options);
    const route = path === null ? undefined : ROUTES.find(([pattern]) => pattern.test(path));
    if (path === null || !route) return apiError(404, "not_found", "unknown Span-03 endpoint");
    if (!route[1].includes(request.method)) {
      return new Response(null, { status: 405, headers: { allow: route[1].join(", ") } });
    }

    const configured = typeof options.apiKey === "function" ? options.apiKey() : options.apiKey;
    const key = (
      configured ||
      env("RESPAN_API_KEY") ||
      env("OPENWATCH_API_KEY") ||
      env("SPAN03_API_KEY") ||
      ""
    ).trim();
    if (!key || key.startsWith("op://")) {
      return apiError(500, "proxy_misconfigured", "RESPAN_API_KEY is not set on the server");
    }

    const headers = new Headers();
    for (const name of FORWARD_REQUEST) {
      const value = request.headers.get(name);
      if (value) headers.set(name, value);
    }
    const extra = typeof options.headers === "function" ? options.headers() : options.headers;
    if (extra) {
      for (const [k, v] of new Headers(extra).entries()) {
        headers.set(k, v);
      }
    }
    headers.set("authorization", `Bearer ${key}`);
    let body: BodyInit | undefined;
    let duplex: "half" | undefined;
    const isVideoUpload = request.method === "PUT" && /^v1\/streams\/[^/]+\/video$/.test(path);
    if (request.method === "POST" || request.method === "PUT") {
      const limit = isVideoUpload ? maxVideoBody : maxBody;
      const declared = Number(request.headers.get("content-length") ?? "0");
      if (declared > limit)
        return apiError(413, "payload_too_large", `body exceeds ${limit} bytes`);
      if (isVideoUpload && request.body) {
        let seen = 0;
        const limiter = new TransformStream<Uint8Array, Uint8Array>({
          transform(chunk, controller) {
            seen += chunk.byteLength;
            if (seen > limit) {
              controller.error(new Error(`body exceeds ${limit} bytes`));
              return;
            }
            controller.enqueue(chunk);
          },
        });
        body = request.body.pipeThrough(limiter);
        duplex = "half";
      } else {
        const read = await readBody(request, limit);
        if (read instanceof Response) return read;
        body = read;
      }
    }

    const base = (
      options.baseUrl ??
      (env("OPENWATCH_BASE_URL") || env("SPAN03_BASE_URL") || DEFAULT_UPSTREAM)
    ).replace(/\/+$/, "");
    const url = `${base}/${path}${new URL(request.url).search}`;
    const doFetch = options.fetch ?? ((input, init) => globalThis.fetch(input, init));
    const headerTimeout = new AbortController();
    const timer = setTimeout(
      () => headerTimeout.abort(new DOMException("The operation timed out.", "TimeoutError")),
      timeout,
    );
    let upstream: Response;
    try {
      const init: RequestInit & { duplex?: "half" } = {
        method: request.method,
        headers,
        body: body ?? null,
        signal: AbortSignal.any([request.signal, headerTimeout.signal]),
        cache: "no-store",
        ...(duplex ? { duplex } : {}),
      };
      upstream = await doFetch(url, init);
      clearTimeout(timer);
    } catch (error) {
      clearTimeout(timer);
      if (error instanceof Error && error.message.startsWith("body exceeds ")) {
        return apiError(413, "payload_too_large", error.message);
      }
      const timedOut = error instanceof Error && error.name === "TimeoutError";
      return apiError(
        timedOut ? 504 : 502,
        timedOut ? "upstream_timeout" : "upstream_unreachable",
        "could not reach Span-03",
      );
    }

    const out = new Headers({ "cache-control": "no-store" });
    for (const name of FORWARD_RESPONSE) {
      const value = upstream.headers.get(name);
      if (value) out.set(name, value);
    }
    const ctype = (upstream.headers.get("content-type") ?? "").toLowerCase();
    if (ctype.includes("ndjson") && upstream.body) {
      return new Response(upstream.body, { status: upstream.status, headers: out });
    }
    if (upstream.status === 204) {
      return new Response(null, { status: 204, headers: out });
    }
    return new Response(await upstream.arrayBuffer(), { status: upstream.status, headers: out });
  };

  return { GET: handle, POST: handle, PUT: handle, DELETE: handle, handle };
}

export const createOpenWatchProxy = createSpan03Proxy;
export type OpenWatchProxy = Span03Proxy;
export type OpenWatchProxyOptions = Span03ProxyOptions;
