import { OpenWatchError } from "./error.js";
import { classifyCloseCode, parseServerMessage, validateAckSeq } from "./protocol.js";

export const MAX_WS_BUFFERED_BYTES = 16 * 1024 * 1024;
export function attachWsUrl(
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

export function extractFatalHandshakeError(event: Event): OpenWatchError | null {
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

export function backoffMs(attempt: number): number {
  return Math.min(200 * 2 ** (attempt - 1), 3000);
}

export function openWebSocketAndAwaitAck<T>(
  url: string,
  timeoutMs: number,
  attach: (socket: WebSocket, ack: number) => T,
  ws = new WebSocket(url),
): Promise<T> {
  return new Promise((resolve, reject) => {
    let settled = false;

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
        // Bind the stream synchronously. A second frame may arrive before the next microtask.
        cleanup();
        try {
          const attached = attach(ws, initialAck);
          settled = true;
          resolve(attached);
        } catch (err) {
          fail(
            err instanceof OpenWatchError
              ? err
              : new OpenWatchError(String(err), "transport_error", undefined, true),
          );
        }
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
      // ignore unrecognized string message types while waiting for initial ack.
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

/** Retain the first drop's deadline until the stream advances or stays attached for a hold window. */
export class ReconnectController {
  private deadline: number | null = null;
  private attached = Date.now();
  private clientAck = 0;
  private serverAck = 0;
  private pending: WebSocket | null = null;
  private readonly abort = new AbortController();

  constructor(
    private readonly holdMs: number,
    private readonly timeoutMs: number,
  ) {}

  progress(client: number, server: number): void {
    if (client > this.clientAck || server > this.serverAck) this.deadline = null;
  }

  cancel(): void {
    this.abort.abort();
    try {
      this.pending?.close(1000);
    } catch {
      /* Queue shutdown must still complete. */
    }
    this.pending = null;
  }

  private delay(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.abort.signal.removeEventListener("abort", done);
        resolve();
      };
      const timer = setTimeout(done, ms);
      this.abort.signal.addEventListener("abort", done, { once: true });
    });
  }

  async resume(
    client: number,
    server: number,
    url: () => string,
    attach: (ws: WebSocket, ack: number) => void,
  ): Promise<boolean> {
    const now = Date.now();
    if (this.deadline === null || now - this.attached >= this.holdMs) {
      this.deadline = now + this.holdMs;
      this.clientAck = client;
      this.serverAck = server;
    }
    const deadline = this.deadline;
    for (let attempt = 1; !this.abort.signal.aborted && Date.now() < deadline; attempt++) {
      await this.delay(Math.min(backoffMs(attempt), deadline - Date.now()));
      if (this.abort.signal.aborted) return false;
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      const target = url();
      try {
        const socket = new WebSocket(target);
        this.pending = socket;
        await openWebSocketAndAwaitAck(
          target,
          Math.min(this.timeoutMs, remaining),
          (ws, ack) => {
            if (this.abort.signal.aborted) {
              ws.close(1000);
              return;
            }
            attach(ws, ack);
            this.attached = Date.now();
            this.progress(client, ack);
          },
          socket,
        );
        return !this.abort.signal.aborted;
      } catch (err) {
        if (err instanceof OpenWatchError) {
          if (err.code === "closed") return false;
          if (!err.retryable) throw err;
        }
      } finally {
        this.pending = null;
      }
    }
    if (this.abort.signal.aborted) return false;
    throw new OpenWatchError("failed to reconnect within hold_seconds", "transport_error");
  }
}
