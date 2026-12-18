import { afterEach, describe, expect, it, vi } from "vitest";
import { OpenWatch, WebCodecsVp9Encoder } from "../../src/index.js";

describe("stream transport", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it("encodes the stream id in getStream and deleteStream", async () => {
    const urls: string[] = [];
    vi.stubGlobal("fetch", async (url: string) => {
      urls.push(url);
      return new Response("{}", { status: 200 });
    });
    const client = new OpenWatch({ apiKey: "test-key", baseUrl: "https://gateway.example" });

    await client.getStream("a/../b?x=1#y");
    await client.deleteStream("a/../b?x=1#y");

    const expected = "https://gateway.example/v1/streams/a%2F..%2Fb%3Fx%3D1%23y";
    expect(urls).toEqual([expected, expected]);
  });

  it("delivers a result and terminal error arriving synchronously with the attach ack", async () => {
    class Socket extends EventTarget {
      static OPEN = 1;
      readyState = 1;
      close() {
        this.readyState = 3;
      }
      constructor() {
        super();
        queueMicrotask(() => {
          for (const msg of [
            { type: "ack", seq: 0 },
            { type: "result", seq: 0, t: 0, answers: [] },
            { type: "error", code: "bad_frame", message: "failure" },
          ]) {
            this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(msg) }));
          }
        });
      }
    }
    vi.stubGlobal("WebSocket", Socket);
    vi.stubGlobal("fetch", async () =>
      Response.json({ id: "s", ws_url: "ws://example.test/s", token: "t" }),
    );
    const client = new OpenWatch({ apiKey: "test-key" });
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    try {
      expect(await stream.receive(200)).toMatchObject({ seq: 0 });
      await expect(stream.events().next()).rejects.toThrow("failure");
      await expect(stream.receiveEvent()).rejects.toThrow("failure");
    } finally {
      await stream.close({ drainTimeoutMs: 0 });
    }
  });

  it("keeps a queued image when reconnect construction and replay fail", async () => {
    let attempts = 0;
    const sent: number[] = [];
    class Socket extends EventTarget {
      static OPEN = 1;
      readyState = 1;
      bufferedAmount = 0;
      attempt = ++attempts;
      constructor() {
        super();
        if (this.attempt === 2) throw new Error("constructor failed");
        queueMicrotask(() => {
          this.message({ type: "ack", seq: 0 });
          if (this.attempt === 1)
            this.dispatchEvent(Object.assign(new Event("close"), { code: 1011 }));
        });
      }
      message(data: unknown) {
        this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(data) }));
      }
      send(frame: Uint8Array | string) {
        if (typeof frame === "string") return;
        if (this.attempt === 3) throw new Error("send failed");
        sent.push(...frame);
        this.message({ type: "result", seq: 0, t: 0, answers: [] });
      }
      close() {
        this.readyState = 3;
      }
    }
    vi.stubGlobal("WebSocket", Socket);
    vi.stubGlobal("fetch", async () =>
      Response.json({ id: "s", ws_url: "ws://example.test/s", token: "t", hold_seconds: 5 }),
    );
    const stream = await new OpenWatch({ apiKey: "test" }).connect({
      questions: [{ id: "a", text: "OK?", type: "yes_no" }],
    });
    try {
      expect(stream.state).toBe("reconnecting");
      stream.sendImage(new Uint8Array([1, 2]));
      expect(await stream.receive(4000)).toMatchObject({ seq: 0 });
      expect(sent).toEqual([1, 2]);
    } finally {
      await stream.close({ drainTimeoutMs: 1 });
    }
  });
});

it("uses a whole-frame keyframe interval for fractional fps", () => {
  const keys: boolean[] = [];
  vi.stubGlobal(
    "VideoEncoder",
    class {
      configure() {}
      encode(_frame: unknown, opts: { keyFrame: boolean }) {
        keys.push(opts.keyFrame);
      }
    },
  );
  try {
    const encoder = new WebCodecsVp9Encoder({
      width: 640,
      height: 360,
      fps: 29.97,
      onChunk: () => {},
    });
    for (let i = 0; i <= 60; i++) encoder.encode({});
    expect(keys.filter(Boolean)).toHaveLength(2);
    expect(keys[60]).toBe(true);
  } finally {
    vi.unstubAllGlobals();
  }
});
