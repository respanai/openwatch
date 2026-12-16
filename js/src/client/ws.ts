/** WebSocket framing, URL building, and connection protocol for Span-03 (`respan-v1`). */

import { Deferred } from "../internal/async.js";
import type { ImageType } from "./client.js";

export const WS_SUBPROTOCOL = "respan-v1";
export const WS_AUTH_SUBPROTOCOL_PREFIX = "respan-auth.";
export const FRAME_VERSION = 1;
export const FRAME_HEADER_SIZE = 20;
export const MAX_FRAME_BYTES = 16 * 1024 * 1024; // 16 MiB excluding header

export type Codec = 1 | 2 | 3; // 1=JPEG, 2=PNG, 3=WebP

/** Thrown by {@link WebSocketConnection.recv} once the socket closes. */
export class WebSocketClosed extends Error {
  readonly code: number;
  readonly reason: string;

  constructor(code = 1000, reason = "") {
    super(reason || `WebSocket closed (${code})`);
    this.name = "WebSocketClosed";
    this.code = code;
    this.reason = reason;
  }
}

/** Minimal async WebSocket interface implemented by real sockets and in-process fakes. */
export interface WebSocketConnection {
  sendBytes(data: Uint8Array): Promise<void>;
  sendText(data: string): Promise<void>;
  recv(): Promise<string | Uint8Array>;
  close(code?: number, reason?: string): Promise<void>;
}

export type WebSocketConnector = (
  url: string,
  headers: Record<string, string>,
  subprotocols: readonly string[],
) => Promise<WebSocketConnection>;

const encoder = new TextEncoder();

export function codecForContentType(contentType: string): Codec {
  const lower = contentType.toLowerCase();
  if (lower === "image/jpeg") return 1;
  if (lower === "image/png") return 2;
  if (lower === "image/webp") return 3;
  throw new RangeError(`unsupported frame content type '${contentType}'; use JPEG, PNG or WebP`);
}

export function contentTypeForCodec(codec: number): ImageType {
  if (codec === 1) return "image/jpeg";
  if (codec === 2) return "image/png";
  if (codec === 3) return "image/webp";
  throw new RangeError(`unknown frame codec ${codec}; expected 1 (JPEG), 2 (PNG) or 3 (WebP)`);
}

/** Encode `X-Data-Respan-Params` as standard Base64 of UTF-8 JSON (works in browsers & Node). */
export function encodeRespanParams(params: Record<string, unknown>): string {
  const bytes = encoder.encode(JSON.stringify(params));
  let binary = "";
  for (const b of bytes) binary += String.fromCharCode(b);
  return btoa(binary);
}

/** Build the WebSocket subprotocol list (`["respan-v1", "respan-auth." + token]`). */
export function wsSubprotocols(token?: string | null): string[] {
  return token ? [WS_SUBPROTOCOL, `${WS_AUTH_SUBPROTOCOL_PREFIX}${token}`] : [WS_SUBPROTOCOL];
}

/**
 * Convert an HTTP(S) base URL to the `respan-v1` WebSocket URL for a stream.
 *
 * Per the Span-03 API contract, `ws_token` is never placed in URLs; authenticate
 * via {@link wsSubprotocols}.
 */
export function wsUrlFor(
  baseUrl: string,
  streamId: string,
  opts: { model?: string | null } = {},
): string {
  const root = baseUrl.replace(/\/+$/, "");
  let wsRoot: string;
  if (root.startsWith("https://")) {
    wsRoot = `wss://${root.slice("https://".length)}`;
  } else if (root.startsWith("http://")) {
    wsRoot = `ws://${root.slice("http://".length)}`;
  } else if (root.startsWith("wss://") || root.startsWith("ws://")) {
    wsRoot = root;
  } else {
    throw new Error(`cannot derive WebSocket URL from '${baseUrl}'`);
  }
  const base = `${wsRoot}/v1/streams/${encodeURIComponent(streamId)}/ws`;
  const params = new URLSearchParams();
  if (opts.model) params.set("model", opts.model);
  const query = params.toString();
  return query ? `${base}?${query}` : base;
}

/** Pack a `respan-v1` binary frame: 20-byte big-endian `>BBHdQ` header + image bytes. */
export function encodeFrameMessage(
  clientSeq: number,
  t: number,
  image: Uint8Array,
  contentType: ImageType = "image/jpeg",
  flags = 0,
): Uint8Array {
  if (!Number.isSafeInteger(clientSeq) || clientSeq < 0) {
    throw new RangeError(`clientSeq must be a non-negative safe integer, got ${clientSeq}`);
  }
  if (!Number.isFinite(t) || t < 0) {
    throw new RangeError(`frame time t must be finite and >= 0, got ${t}`);
  }
  if (!image.byteLength) throw new RangeError("frame image payload must not be empty");
  if (image.byteLength > MAX_FRAME_BYTES) {
    throw new RangeError(`frame image payload exceeds ${MAX_FRAME_BYTES} bytes`);
  }
  const codec = codecForContentType(contentType);
  const out = new Uint8Array(FRAME_HEADER_SIZE + image.byteLength);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  view.setUint8(0, FRAME_VERSION);
  view.setUint8(1, codec);
  view.setUint16(2, flags & 0xffff, false);
  view.setFloat64(4, t, false);
  view.setBigUint64(12, BigInt(clientSeq), false);
  out.set(image, FRAME_HEADER_SIZE);
  return out;
}

export interface DecodedFrameHeader {
  version: number;
  codec: Codec;
  type: ImageType;
  flags: number;
  t: number;
  client_seq: number;
}

/** Unpack a `respan-v1` 20-byte binary frame into `{ header, image }`. */
export function decodeFrameMessage(payload: Uint8Array): {
  header: DecodedFrameHeader;
  image: Uint8Array;
} {
  if (payload.byteLength < FRAME_HEADER_SIZE) {
    throw new RangeError(`binary frame shorter than ${FRAME_HEADER_SIZE}-byte header`);
  }
  const view = new DataView(payload.buffer, payload.byteOffset, payload.byteLength);
  const version = view.getUint8(0);
  if (version !== FRAME_VERSION) {
    throw new RangeError(`unsupported frame header version ${version}; expected ${FRAME_VERSION}`);
  }
  const codec = view.getUint8(1);
  const type = contentTypeForCodec(codec);
  const flags = view.getUint16(2, false);
  const t = view.getFloat64(4, false);
  const clientSeq = Number(view.getBigUint64(12, false));
  const image = payload.subarray(FRAME_HEADER_SIZE);
  if (!image.byteLength) throw new RangeError("binary frame has empty image payload");
  return {
    header: { version, codec: codec as Codec, type, flags, t, client_seq: clientSeq },
    image,
  };
}

class StandardWebSocketAdapter implements WebSocketConnection {
  private readonly queue: (string | Uint8Array | WebSocketClosed)[] = [];
  private waiter: Deferred | null = null;
  private closed = false;

  constructor(private readonly ws: WebSocket) {
    ws.binaryType = "arraybuffer";
    ws.addEventListener("message", (event) => {
      const data: unknown = event.data;
      if (typeof data === "string") {
        this.push(data);
      } else if (data instanceof ArrayBuffer) {
        this.push(new Uint8Array(data));
      } else if (typeof Blob !== "undefined" && data instanceof Blob) {
        void data.arrayBuffer().then((buf) => this.push(new Uint8Array(buf)));
      }
    });
    ws.addEventListener("close", (event) => {
      this.closed = true;
      this.push(new WebSocketClosed(event.code || 1006, event.reason || ""));
    });
    ws.addEventListener("error", () => {
      if (!this.closed) {
        this.closed = true;
        this.push(new WebSocketClosed(1006, "websocket error"));
      }
    });
  }

  private push(item: string | Uint8Array | WebSocketClosed): void {
    this.queue.push(item);
    const waiter = this.waiter;
    this.waiter = null;
    waiter?.resolve();
  }

  async sendBytes(data: Uint8Array): Promise<void> {
    if (this.closed) throw new WebSocketClosed(1006, "socket is closed");
    try {
      this.ws.send(data);
    } catch (error) {
      this.closed = true;
      throw new WebSocketClosed(1006, String(error));
    }
  }

  async sendText(data: string): Promise<void> {
    if (this.closed) throw new WebSocketClosed(1006, "socket is closed");
    try {
      this.ws.send(data);
    } catch (error) {
      this.closed = true;
      throw new WebSocketClosed(1006, String(error));
    }
  }

  async recv(): Promise<string | Uint8Array> {
    while (!this.queue.length) {
      this.waiter ??= new Deferred();
      await this.waiter.promise;
    }
    const item = this.queue.shift()!;
    if (item instanceof WebSocketClosed) throw item;
    return item;
  }

  async close(code = 1000, reason = ""): Promise<void> {
    if (!this.closed) {
      this.closed = true;
      try {
        this.ws.close(code, reason);
      } catch {
        // Ignore already-closed sockets.
      }
      this.push(new WebSocketClosed(code, reason));
    }
  }
}

/** Connect using the runtime's standard `WebSocket` (browsers, edge, Node 22+). */
export async function defaultWsConnect(
  url: string,
  headers: Record<string, string>,
  subprotocols: readonly string[],
): Promise<WebSocketConnection> {
  const WS = globalThis.WebSocket as unknown as
    | (new (url: string, opts?: string | string[] | Record<string, unknown>) => WebSocket)
    | undefined;
  if (typeof WS !== "function") {
    throw new Error(
      "no global WebSocket implementation is available; Node >=22.4 is required or pass options.wsConnector",
    );
  }
  const hasHeaders = Object.keys(headers).length > 0 && typeof document === "undefined";
  let ws: WebSocket;
  if (hasHeaders) {
    try {
      ws = new WS(url, { protocols: [...subprotocols], headers });
    } catch (error) {
      const hasAuth = Object.keys(headers).some((k) => k.toLowerCase() === "authorization");
      if (hasAuth) {
        throw new Error(
          "runtime WebSocket does not accept custom Authorization headers; pass useWsToken: true or a custom wsConnector",
          { cause: error },
        );
      }
      ws = new WS(url, [...subprotocols]);
    }
  } else {
    ws = new WS(url, [...subprotocols]);
  }

  return new Promise<WebSocketConnection>((resolve, reject) => {
    let settled = false;
    const onOpen = () => {
      if (settled) return;
      settled = true;
      cleanup();
      if (subprotocols.length && ws.protocol && !subprotocols.includes(ws.protocol)) {
        ws.close(1002, "missing_subprotocol");
        reject(new WebSocketClosed(1002, `server selected unexpected protocol '${ws.protocol}'`));
        return;
      }
      resolve(new StandardWebSocketAdapter(ws));
    };
    const onError = () => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(new WebSocketClosed(1006, "WebSocket connection failed"));
    };
    const onClose = (event: CloseEvent) => {
      if (settled) return;
      settled = true;
      cleanup();
      reject(new WebSocketClosed(event.code || 1006, event.reason || ""));
    };
    const cleanup = () => {
      ws.removeEventListener("open", onOpen);
      ws.removeEventListener("error", onError);
      ws.removeEventListener("close", onClose);
    };
    ws.addEventListener("open", onOpen);
    ws.addEventListener("error", onError);
    ws.addEventListener("close", onClose);
  });
}
