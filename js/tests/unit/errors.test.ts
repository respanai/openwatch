import { describe, expect, it } from "vitest";
import {
  AuthenticationError,
  BadRequestError,
  EngineStartingError,
  ModelBusyError,
  NoFramesYetError,
  ServerError,
  Span03Error,
  StreamNotFoundError,
  TimeNotIncreasingError,
  TooManyStreamsError,
  errorFromResponse,
} from "../../src/index.js";

const body = (code: string, message = "m", extra: Record<string, unknown> = {}) => ({
  error: { code, message, ...extra },
});

describe("errorFromResponse", () => {
  it.each([
    [400, "bad_request", BadRequestError],
    [401, "unauthorized", AuthenticationError],
    [404, "unknown_stream", StreamNotFoundError],
    [409, "no_frames_yet", NoFramesYetError],
    [409, "time_not_increasing", TimeNotIncreasingError],
    [409, "model_busy", ModelBusyError],
    [429, "too_many_streams", TooManyStreamsError],
    [503, "engine_starting", EngineStartingError],
    [500, "internal", ServerError],
    [418, "teapot", Span03Error],
  ] as const)("maps %i %s", (status, code, expected) => {
    const err = errorFromResponse(status, body(code));
    expect(err.constructor).toBe(expected);
    expect(err).toBeInstanceOf(Span03Error);
    expect(err.status).toBe(status);
    expect(err.code).toBe(code);
    expect(err.name).toBe(expected.name);
  });

  it("reads retry_after from the body, then the header", () => {
    expect(
      errorFromResponse(503, body("engine_starting", "m", { retry_after: 15 })).retryAfter,
    ).toBe(15);
    expect(errorFromResponse(429, {}, { "retry-after": "3" }).retryAfter).toBe(3);
    expect(errorFromResponse(429, {}, new Headers({ "Retry-After": "4" })).retryAfter).toBe(4);
  });

  it("falls back to the body or the status for the message", () => {
    expect(errorFromResponse(502, null).message).toContain("HTTP 502");
    expect(errorFromResponse(502, "gateway down").message).toContain("gateway down");
  });

  it("puts the status and code in the message", () => {
    expect(errorFromResponse(404, body("unknown_stream", "gone")).message).toBe(
      "[404 unknown_stream] gone",
    );
  });
});
