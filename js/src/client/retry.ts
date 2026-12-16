/**
 * Retry decisions for the client.
 *
 * The policy is pure: given what went wrong, it returns how long to wait or
 * rethrows. The client only sleeps and resends.
 */

import { monotonic } from "../internal/async.js";
import {
  EngineStartingError,
  ModelBusyError,
  ServerError,
  type Span03Error,
  TooManyStreamsError,
  TransportError,
} from "./errors.js";

export type WaitReason = "engine_starting" | "no_free_slot" | "model_busy" | "transport" | "server";

/** A pause before a retry, reported to `onWait` hooks. */
export interface Wait {
  reason: WaitReason;
  seconds: number;
  error: Error | null;
}

export type WaitHook = (wait: Wait) => void;

/**
 * When to retry. Every duration is in seconds.
 *
 * - `503 engine_starting` (GPU cold start, 1 to 4 minutes): wait `retry_after`
 *   and retry until `coldStartTimeout`.
 * - `429 too_many_streams` and `409 model_busy` on stream open: wait and retry
 *   until `busyTimeout`.
 * - Transport errors and `502`/`504`: retried for idempotent requests only. A
 *   frame upload is never resent once it may have reached the server.
 */
export interface RetryPolicy {
  coldStartTimeout: number;
  busyTimeout: number;
  maxRetries: number;
  backoffBase: number;
  backoffMax: number;
}

export const DEFAULT_RETRY: Readonly<RetryPolicy> = Object.freeze({
  coldStartTimeout: 300,
  busyTimeout: 300,
  maxRetries: 4,
  backoffBase: 0.5,
  backoffMax: 30,
});

export function backoff(policy: RetryPolicy, attempt: number): number {
  const delay = Math.min(policy.backoffMax, policy.backoffBase * 2 ** (attempt - 1));
  return delay * (0.8 + 0.4 * Math.random());
}

/** Per-request retry bookkeeping. */
export class RetryState {
  private attempts = 0;
  private coldDeadline: number | null = null;
  private busyDeadline: number | null = null;

  constructor(
    private readonly policy: RetryPolicy,
    private readonly opts: { idempotent: boolean; retryBusy: boolean },
    private readonly clock: () => number = monotonic,
  ) {}

  /**
   * A request failed without a response. `fetch` cannot tell whether the request
   * reached the server, so only idempotent requests are retried.
   */
  onTransportError(error: unknown, what: string): Wait {
    this.attempts += 1;
    const detail = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
    const wrapped = new TransportError(`${what}: ${detail}`, { cause: error });
    if (this.attempts > this.policy.maxRetries || !this.opts.idempotent) throw wrapped;
    return { reason: "transport", seconds: backoff(this.policy, this.attempts), error: wrapped };
  }

  /** Return the wait before retrying, or throw `err`. */
  onError(err: Span03Error): Wait {
    const now = this.clock();
    if (err instanceof EngineStartingError) {
      this.coldDeadline ??= now + this.policy.coldStartTimeout;
      if (now >= this.coldDeadline) throw err;
      const seconds = Math.min(err.retryAfter || 15, Math.max(this.coldDeadline - now, 1));
      return { reason: "engine_starting", seconds, error: err };
    }
    const busy = err instanceof TooManyStreamsError || err instanceof ModelBusyError;
    if (busy && this.opts.retryBusy) {
      this.busyDeadline ??= now + this.policy.busyTimeout;
      if (now >= this.busyDeadline) throw err;
      const seconds = Math.min(err.retryAfter || 10, Math.max(this.busyDeadline - now, 1));
      const reason = err instanceof ModelBusyError ? "model_busy" : "no_free_slot";
      return { reason, seconds, error: err };
    }
    if (
      err instanceof ServerError &&
      (err.status === 502 || err.status === 504) &&
      this.opts.idempotent
    ) {
      this.attempts += 1;
      if (this.attempts > this.policy.maxRetries) throw err;
      return { reason: "server", seconds: backoff(this.policy, this.attempts), error: err };
    }
    throw err;
  }
}
