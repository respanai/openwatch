import { describe, expect, it } from "vitest";
import {
  AuthenticationError,
  BadRequestError,
  EngineStartingError,
  FRAME_HEADER_SIZE,
  ForbiddenError,
  StreamNotFoundError,
  TooManyStreamsError,
  TransportError,
  WS_SUBPROTOCOL,
  decodeFrameMessage,
  encodeFrameMessage,
  encodeRespanParams,
  errorFromResponse,
  errorFromWsClose,
  sniffImageType,
  wsSubprotocols,
  wsUrlFor,
} from "../../src/index.js";

const toHex = (bytes: Uint8Array) =>
  [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");

describe("respan-v1 WebSocket framing & helpers", () => {
  it("matches the exact gateway 20-byte header hex vectors", () => {
    const png = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0]);

    const frame0 = encodeFrameMessage(0, 0.0, png, "image/png");
    expect(frame0.subarray(0, FRAME_HEADER_SIZE).byteLength).toBe(20);
    expect(toHex(frame0.subarray(0, FRAME_HEADER_SIZE))).toBe(
      "0102000000000000000000000000000000000000",
    );
    expect([...frame0.subarray(FRAME_HEADER_SIZE)]).toEqual([...png]);

    const frame1 = encodeFrameMessage(1, 1 / 5, png, "image/png");
    expect(toHex(frame1.subarray(0, FRAME_HEADER_SIZE))).toBe(
      "010200003fc999999999999a0000000000000001",
    );
    const { header, image } = decodeFrameMessage(frame1);
    expect(header).toEqual({
      version: 1,
      codec: 2,
      type: "image/png",
      flags: 0,
      t: 0.2,
      client_seq: 1,
    });
    expect([...image]).toEqual([...png]);
  });

  it("supports WebP images and keyframe flags", () => {
    const webp = new Uint8Array([
      0x52, 0x49, 0x46, 0x46, 0x1a, 0, 0, 0, 0x57, 0x45, 0x42, 0x50, 0x56, 0x50, 0x38, 0x4c,
    ]);
    expect(sniffImageType(webp)).toBe("image/webp");
    const payload = encodeFrameMessage(7, 1.4, webp, "image/webp", 1);
    const { header, image } = decodeFrameMessage(payload);
    expect(header.codec).toBe(3);
    expect(header.type).toBe("image/webp");
    expect(header.flags).toBe(1);
    expect(header.client_seq).toBe(7);
    expect([...image]).toEqual([...webp]);
  });

  it("rejects malformed binary frames", () => {
    expect(() => decodeFrameMessage(new Uint8Array([1, 2, 0]))).toThrow(/shorter than 20-byte/);
    expect(() => decodeFrameMessage(new Uint8Array([2, ...Array<number>(20).fill(0)]))).toThrow(
      /unsupported frame header version/,
    );
    expect(() => decodeFrameMessage(new Uint8Array([1, 1, ...Array<number>(18).fill(0)]))).toThrow(
      /empty image payload/,
    );
  });

  it("derives respan-v1 ws(s) URLs and respan-auth subprotocol list", () => {
    expect(WS_SUBPROTOCOL).toBe("respan-v1");
    expect(wsSubprotocols()).toEqual(["respan-v1"]);
    expect(wsSubprotocols("wt_abc")).toEqual(["respan-v1", "respan-auth.wt_abc"]);
    expect(wsUrlFor("https://gateway.respan.ai/", "docs_cam_01", { model: "mock-shelf" })).toBe(
      "wss://gateway.respan.ai/v1/streams/docs_cam_01/ws?model=mock-shelf",
    );
    expect(wsUrlFor("http://localhost:8000", "st_1", { model: "span-03" })).toBe(
      "ws://localhost:8000/v1/streams/st_1/ws?model=span-03",
    );
    expect(wsUrlFor("http://localhost:8000", "st_1")).toBe(
      "ws://localhost:8000/v1/streams/st_1/ws",
    );
    expect(() => wsUrlFor("/api/span03", "st_1")).toThrow(/cannot derive/);
  });

  it("encodes X-Data-Respan-Params as Base64 UTF-8 JSON", () => {
    const encoded = encodeRespanParams({ session_identifier: "demo", metadata: { cam: 1 } });
    expect(JSON.parse(atob(encoded))).toEqual({ session_identifier: "demo", metadata: { cam: 1 } });
  });

  it("maps respan-v1 WebSocket close codes and HTTP error codes", () => {
    expect(errorFromWsClose(4001, "unauthorized")).toBeInstanceOf(AuthenticationError);
    expect(errorFromWsClose(1008, "policy")).toBeInstanceOf(BadRequestError);
    expect(errorFromWsClose(1009, "too_large")).toBeInstanceOf(BadRequestError);
    expect(errorFromWsClose(4004, "unknown")).toBeInstanceOf(StreamNotFoundError);
    expect(errorFromWsClose(4008, "idle")).toBeInstanceOf(StreamNotFoundError);
    expect(errorFromWsClose(4010, "state_lost")).toBeInstanceOf(StreamNotFoundError);
    expect(errorFromWsClose(4011, "max_duration")).toBeInstanceOf(StreamNotFoundError);

    const busy = errorFromWsClose(4029, "retry_after=12");
    expect(busy).toBeInstanceOf(TooManyStreamsError);
    expect(busy.retryAfter).toBe(12);

    const starting = errorFromWsClose(4503, "retry_after=15");
    expect(starting).toBeInstanceOf(EngineStartingError);
    expect(starting.retryAfter).toBe(15);

    expect(errorFromWsClose(1001, "draining")).toBeInstanceOf(TransportError);
    expect(errorFromWsClose(4009, "slow_consumer")).toBeInstanceOf(TransportError);

    expect(
      errorFromResponse(403, { error: { code: "forbidden", message: "no access" } }),
    ).toBeInstanceOf(ForbiddenError);
    expect(
      errorFromResponse(429, { error: { code: "stream_limit", message: "limit" } }),
    ).toBeInstanceOf(TooManyStreamsError);
    expect(
      errorFromResponse(503, { error: { code: "unavailable", message: "busy" } }),
    ).toBeInstanceOf(EngineStartingError);
  });
});
