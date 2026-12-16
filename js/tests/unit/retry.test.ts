import { describe, expect, it } from "vitest";
import {
  BadRequestError,
  DEFAULT_RETRY,
  EngineStartingError,
  ModelBusyError,
  RetryState,
  ServerError,
  TooManyStreamsError,
  TransportError,
} from "../../src/index.js";

function clock() {
  const c = { now: 0, read: () => c.now };
  return c;
}

describe("RetryState", () => {
  it("waits out a cold start until the deadline", () => {
    const c = clock();
    const state = new RetryState(
      { ...DEFAULT_RETRY, coldStartTimeout: 40 },
      { idempotent: false, retryBusy: false },
      c.read,
    );
    const err = new EngineStartingError("starting", { retryAfter: 15 });
    const waits: number[] = [];
    for (;;) {
      try {
        const wait = state.onError(err);
        waits.push(wait.seconds);
        c.now += wait.seconds;
      } catch (e) {
        expect(e).toBe(err);
        break;
      }
    }
    expect(waits).toEqual([15, 15, 10]);
    expect(c.now).toBe(40);
  });

  it("retries a busy open only when allowed", () => {
    const err = new TooManyStreamsError("full", { retryAfter: 30 });
    expect(() =>
      new RetryState(DEFAULT_RETRY, { idempotent: false, retryBusy: false }).onError(err),
    ).toThrow(err);
    const wait = new RetryState(DEFAULT_RETRY, { idempotent: false, retryBusy: true }).onError(err);
    expect([wait.reason, wait.seconds]).toEqual(["no_free_slot", 30]);
  });

  it("treats 409 model_busy like a busy slot on open", () => {
    const err = new ModelBusyError("busy", { status: 409, code: "model_busy" });
    const wait = new RetryState(DEFAULT_RETRY, { idempotent: false, retryBusy: true }).onError(err);
    expect([wait.reason, wait.seconds]).toEqual(["model_busy", 10]);
    expect(() =>
      new RetryState(DEFAULT_RETRY, { idempotent: true, retryBusy: false }).onError(err),
    ).toThrow(err);
  });

  it("never resends a non-idempotent request after a transport error", () => {
    const state = new RetryState(DEFAULT_RETRY, { idempotent: false, retryBusy: false });
    expect(() => state.onTransportError(new TypeError("fetch failed"), "POST /frames")).toThrow(
      TransportError,
    );
  });

  it("retries idempotent requests after transport errors, up to maxRetries", () => {
    const state = new RetryState(
      { ...DEFAULT_RETRY, maxRetries: 2 },
      { idempotent: true, retryBusy: false },
    );
    expect(state.onTransportError(new TypeError("x"), "x").reason).toBe("transport");
    state.onTransportError(new TypeError("x"), "x");
    expect(() => state.onTransportError(new TypeError("x"), "x")).toThrow(TransportError);
  });

  it("retries gateway errors only when idempotent", () => {
    const err = new ServerError("bad gateway", { status: 502 });
    expect(
      new RetryState(DEFAULT_RETRY, { idempotent: true, retryBusy: false }).onError(err).reason,
    ).toBe("server");
    expect(() =>
      new RetryState(DEFAULT_RETRY, { idempotent: false, retryBusy: false }).onError(err),
    ).toThrow(err);
  });

  it("rethrows other errors", () => {
    const err = new BadRequestError("x");
    expect(() =>
      new RetryState(DEFAULT_RETRY, { idempotent: true, retryBusy: true }).onError(err),
    ).toThrow(err);
  });
});
