import { inspect } from "node:util";
import { attachWsUrl, ReconnectController } from "@respan/respan/dist/span03/transport.js";
import { syntheticVp9Delta, syntheticVp9Keyframe } from "../fakes/vp9.js";
import { afterEach, describe, expect, it, vi } from "vitest";
import { OpenWatch, WebCodecsVp9Encoder } from "../../src/index.js";

describe("stream transport", () => {
  it("preserves opaque routing values while replacing image resume parameters", () => {
    const url =
      "wss://example.test/ws??tag=%2f&ack&to%6Ben=old&tag=x+y&image_base=7&image_elapsed%5fms=50";
    expect(attachWsUrl(url, "a+b &", 4, 5, 100)).toBe(
      "wss://example.test/ws??tag=%2f&tag=x+y&token=a%2Bb+%26&ack=4&image_base=5&image_elapsed_ms=100",
    );
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it.each([
    {},
    { id: "s" },
    { id: "s", ws_url: null, token: "t" },
    { id: "s", ws_url: "bad", token: "t" },
  ])("reports incomplete create responses as transport errors (%j)", async (body) => {
    const deleted: string[] = [];
    vi.stubGlobal("fetch", async (url: string, init: RequestInit) => {
      if (init.method === "DELETE") {
        deleted.push(url);
        return new Response("", { status: 503 });
      }
      return Response.json(body, { status: 201 });
    });
    const client = new OpenWatch({ apiKey: "test", baseUrl: "https://example.test" });
    const cfg = { questions: [{ id: "door", text: "Open?", type: "yes_no" as const }] };
    await expect(client.connect(cfg)).rejects.toMatchObject({ code: "transport_error" });
    await expect(client.createStream(cfg)).rejects.toMatchObject({ code: "transport_error" });
    expect(deleted).toEqual("id" in body ? Array(2).fill("https://example.test/v1/streams/s") : []);
  });

  it("does not repeat URLs from failed HTTP or WebSocket constructors", async () => {
    const config = { questions: [{ id: "door", text: "Open?", type: "yes_no" as const }] };
    const client = new OpenWatch({ apiKey: "test", baseUrl: "https://example.test/marker-base" });
    vi.stubGlobal("fetch", async (url: string) => {
      throw new TypeError("Invalid URL " + url);
    });
    await expect(client.connect(config)).rejects.toMatchObject({
      code: "transport_error",
      message: expect.not.stringContaining("marker-"),
    });

    vi.stubGlobal("fetch", async () =>
      Response.json({
        id: "s",
        ws_url: "wss://example.test/s?signature=marker-query",
        token: "marker-token",
      }),
    );
    vi.stubGlobal(
      "WebSocket",
      class {
        constructor(url: string) {
          throw new TypeError("Invalid URL " + url);
        }
      },
    );
    await expect(client.connect(config)).rejects.toMatchObject({
      code: "transport_error",
      message: expect.not.stringContaining("marker-"),
    });
  });

  it("omits signed fields from response inspection but preserves the wire object", async () => {
    const body = {
      id: "s",
      ws_url: "wss://example.test/s?signature=marker-query",
      token: "marker-token",
    };
    vi.stubGlobal("fetch", async () => Response.json(body));
    const response = await new OpenWatch({ apiKey: "test" }).createStream({
      questions: [{ id: "door", text: "Open?", type: "yes_no" }],
    });
    expect(inspect(response)).not.toContain("marker-");
    expect(JSON.parse(JSON.stringify(response))).toEqual(body);
    expect({ ...response }).toEqual(body);
  });

  it("keeps a pending authenticated socket out of reconnect diagnostics", async () => {
    vi.useFakeTimers({ toFake: ["performance", "setTimeout", "clearTimeout"] });
    const retry = new ReconnectController(2000, 500);
    class Socket extends EventTarget {
      static active: Socket;
      constructor(readonly url: string) {
        super();
        Socket.active = this;
      }
    }
    vi.stubGlobal("WebSocket", Socket);
    try {
      const result = retry.resume(
        0,
        0,
        () => "wss://example.test/?token=marker-token",
        () => {},
      );
      await vi.advanceTimersByTimeAsync(200);
      const diagnostic = JSON.stringify(retry);
      Socket.active.dispatchEvent(new MessageEvent("message", { data: '{"type":"ack","seq":0}' }));
      expect(await result).toBe(true);
      expect(diagnostic).not.toContain("marker-token");
    } finally {
      retry.cancel();
      vi.useRealTimers();
    }
  });

  it("keeps malformed credential bodies out of parser errors", async () => {
    vi.stubGlobal("fetch", async () => new Response('{"token":marker-t}', { status: 201 }));
    const client = new OpenWatch({ apiKey: "test" });
    await expect(
      client.createStream({
        questions: [{ id: "door", text: "Open?", type: "yes_no" }],
      }),
    ).rejects.toMatchObject({
      code: "transport_error",
      message: expect.not.stringContaining("marker-"),
    });
  });

  it("reports browser opaque redirects without claiming an HTTP 0 response", async () => {
    const fetch = vi.fn(async () => ({
      type: "opaqueredirect",
      status: 0,
      ok: false,
      text: async () => "",
    }));
    vi.stubGlobal("fetch", fetch);
    const client = new OpenWatch({ apiKey: "test", baseUrl: "https://example.test" });
    await expect(client.deleteStream("stream")).rejects.toMatchObject({
      code: "invalid_request",
      message: expect.stringContaining("redirect"),
      status: undefined,
    });
    expect(fetch).toHaveBeenCalledOnce();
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
    for (const id of ["", " ", ".", ".."]) {
      await expect(client.deleteStream(id)).rejects.toMatchObject({ code: "invalid_config" });
      await expect(client.getStream(id)).rejects.toMatchObject({ code: "invalid_config" });
    }

    const expected = "https://gateway.example/v1/streams/a%2F..%2Fb%3Fx%3D1%23y";
    expect(urls).toEqual([expected, expected]);
  });

  function setupSocket() {
    class Socket extends EventTarget {
      static OPEN = 1;
      static instance: Socket;
      readyState = 1;
      constructor() {
        super();
        Socket.instance = this;
        queueMicrotask(() =>
          this.dispatchEvent(new MessageEvent("message", { data: '{"type":"ack","seq":0}' })),
        );
      }
      send() {}
      close() {}
    }
    vi.stubGlobal("WebSocket", Socket);
    vi.stubGlobal("fetch", async () =>
      Response.json({ id: "s", ws_url: "ws://example.test/s", token: "t" }),
    );
    const client = new OpenWatch({ apiKey: "test-key" });
    return { client, Socket };
  }

  it("never opens a socket when a truncated backoff timer wakes slightly early", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const clock = vi.spyOn(performance, "now").mockReturnValue(0);
    try {
      setupSocket();
      const retry = new ReconnectController(100, 5000);
      const url = vi.fn(() => "ws://example.test/s");
      const outcome = Promise.allSettled([retry.resume(0, 0, url, () => {})]);
      clock.mockReturnValue(99.5);
      await vi.advanceTimersByTimeAsync(100);
      clock.mockReturnValue(100);
      await vi.advanceTimersByTimeAsync(1);
      expect(url).not.toHaveBeenCalled();
      expect(await outcome).toMatchObject([
        { status: "rejected", reason: { code: "transport_error" } },
      ]);
    } finally {
      clock.mockRestore();
      vi.useRealTimers();
    }
  });

  it("does not extend a reconnect window when the system clock goes backwards", async () => {
    vi.useFakeTimers({ toFake: ["Date", "performance", "setTimeout", "clearTimeout"] });
    try {
      setupSocket();
      const retry = new ReconnectController(100, 5000);
      const url = vi.fn(() => "ws://example.test/s");
      const pending = retry.resume(0, 0, url, () => {});
      const outcome = Promise.allSettled([pending]);
      vi.setSystemTime(Date.now() - 3600000);
      await vi.advanceTimersByTimeAsync(100);
      expect(url).not.toHaveBeenCalled();
      expect(await outcome).toMatchObject([
        { status: "rejected", reason: { code: "transport_error" } },
      ]);
    } finally {
      vi.useRealTimers();
    }
  });

  it("resets backoff after progress and a healthy idle connection", async () => {
    vi.useFakeTimers({ toFake: ["Date", "performance", "setTimeout", "clearTimeout"] });
    try {
      setupSocket();
      const retry = new ReconnectController(2000, 5000);
      async function resumeAfter(ms: number, clientAck: number) {
        const url = vi.fn(() => "ws://example.test/s");
        const pending = retry.resume(clientAck, 0, url, () => {});
        await vi.advanceTimersByTimeAsync(ms - 1);
        expect(url).not.toHaveBeenCalled();
        await vi.advanceTimersByTimeAsync(1);
        expect(url).toHaveBeenCalledOnce();
        expect(await pending).toBe(true);
      }
      await resumeAfter(200, 0);
      await resumeAfter(400, 0);
      retry.progress(1, 0);
      await resumeAfter(200, 1);
      await vi.advanceTimersByTimeAsync(2000);
      await resumeAfter(200, 1);
    } finally {
      vi.useRealTimers();
    }
  });

  it.each([
    [1011, null, 1000, "transport_error"],
    [1011, 900, 1000, "transport_error"],
    [1000, null, 5000, "transport_error"],
    [4402, null, 5000, "fatal_credits"],
  ] as const)(
    "bounds verification after socket close (code=%s, release=%s)",
    async (code, ms, budget, expected) => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
      const { client, Socket } = setupSocket();
      vi.stubGlobal("fetch", async () =>
        Response.json({ id: "s", ws_url: "ws://example.test/s", token: "t", hold_seconds: 1 }),
      );
      const stream = await client.connect({
        questions: [{ id: "door", type: "yes_no", text: "open?" }],
        filters: { door: { debounce: 0 } },
      });
      let release!: () => void;
      const wait = new Promise<void>((resolve) => {
        release = resolve;
      });
      const verify = vi.fn(async () => {
        await wait;
        return { passed: true, source: "local" };
      });
      stream.signal("door").verify(verify, { require: true });
      const socket = Socket.instance;
      try {
        const answers = [{ question: "door", value: { yes_no: true }, confidence: 1 }];
        socket.dispatchEvent(
          new MessageEvent("message", {
            data: JSON.stringify({ type: "result", seq: 0, answers }),
          }),
        );
        await vi.advanceTimersByTimeAsync(0);
        expect(verify).toHaveBeenCalledOnce();
        socket.readyState = 3;
        socket.dispatchEvent(Object.assign(new Event("close"), { code }));
        if (ms !== null) {
          await vi.advanceTimersByTimeAsync(ms);
          release();
        }
        await vi.advanceTimersByTimeAsync(budget + 1 - (ms ?? 0));
        expect(stream.state).toBe("failed");
        expect(stream.error?.code).toBe(expected);
        expect(Socket.instance).toBe(socket);
        release();
        await vi.advanceTimersByTimeAsync(0);
        expect(stream.clientAck).toBe(ms === null ? 0 : 1);
      } finally {
        release();
        vi.useRealTimers();
        await stream.close({ drainTimeoutMs: 1 });
      }
    },
  );

  it.each(["closing", "long", "progress"] as const)(
    "honors the active deadline after %s",
    async (mode) => {
      vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
      const { client, Socket } = setupSocket();
      vi.stubGlobal("fetch", async () =>
        Response.json({ id: "s", ws_url: "ws://example.test/s", token: "t", hold_seconds: 1 }),
      );
      const stream = await client.connect({
        questions: [{ id: "door", type: "yes_no", text: "open?" }],
        filters: { door: { debounce: 0 } },
      });
      const drop = (code: number) => {
        Socket.instance.readyState = 3;
        Socket.instance.dispatchEvent(Object.assign(new Event("close"), { code }));
      };
      let release!: () => void;
      const wait = new Promise<void>((resolve) => {
        release = resolve;
      });
      stream.signal("door").verify(
        async () => {
          await wait;
          return { passed: true, source: "local" };
        },
        { require: true },
      );
      try {
        if (mode === "progress") {
          drop(1011);
          await vi.advanceTimersByTimeAsync(800);
          expect(stream.state).toBe("open");
        }
        const old = Socket.instance;
        const answers = [{ question: "door", value: { yes_no: true }, confidence: 1 }];
        old.dispatchEvent(
          new MessageEvent("message", {
            data: JSON.stringify({ type: "result", seq: 0, answers }),
          }),
        );
        await vi.advanceTimersByTimeAsync(0);
        if (mode !== "progress") {
          const closed = stream.close({ drainTimeoutMs: mode === "long" ? 2_147_483_648 : 10000 });
          drop(1000);
          await vi.advanceTimersByTimeAsync(8000);
          release();
          await closed;
          expect(stream.state).toBe("closed");
        } else {
          drop(1011);
          await vi.advanceTimersByTimeAsync(100);
          release();
          await vi.advanceTimersByTimeAsync(300);
          expect(stream.state).toBe("open");
          expect(Socket.instance).not.toBe(old);
        }
        expect(stream.clientAck).toBe(1);
      } finally {
        release();
        vi.useRealTimers();
        await stream.close({ drainTimeoutMs: 1 });
      }
    },
  );

  it("delivers a stale end before the replacement verifier fails", async () => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({
      questions: [{ id: "door", type: "yes_no", text: "open?" }],
      filters: { door: { debounce: 0, timeout: 2 } },
    });
    stream.signal("door").verify(
      async (event) => {
        if (event.t > 1) throw new Error("provider failed");
        return { passed: true, source: "local" };
      },
      { require: true },
    );
    const answers = [{ question: "door", value: { yes_no: true }, confidence: 1 }];
    const send = (seq: number) =>
      Socket.instance.dispatchEvent(
        new MessageEvent("message", { data: JSON.stringify({ type: "result", seq, answers }) }),
      );
    try {
      stream.sendVp9(syntheticVp9Keyframe(640, 480), 0);
      send(0);
      expect(await stream.receiveEvent(500)).toMatchObject({ name: "door", value: true });
      stream.sendVp9(syntheticVp9Delta(), 5000);
      send(1);
      expect(await stream.receiveEvent(500)).toMatchObject({ name: "door", reason: "stale" });
      await expect(stream.receiveEvent(500)).rejects.toThrow("provider failed");
      expect(stream.clientAck).toBe(1);
    } finally {
      await stream.close();
    }
  });

  it("keeps an earlier answer when a later verifier fails", async () => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({
      questions: ["a", "b"].map((id) => ({ id, type: "yes_no" as const, text: "open?" })),
      filters: { a: { debounce: 0 }, b: { debounce: 0 } },
    });
    stream.signal("b").verify(
      async () => {
        throw new Error("provider failed");
      },
      { require: true },
    );
    const answers = ["a", "b"].map((question) => ({
      question,
      value: { yes_no: true },
      confidence: 1,
    }));
    Socket.instance.dispatchEvent(
      new MessageEvent("message", { data: JSON.stringify({ type: "result", seq: 0, answers }) }),
    );
    try {
      expect(await stream.receiveEvent(200)).toMatchObject({ name: "a", value: true });
      expect(await stream.receiveEvent(200)).toMatchObject({ name: "a", reason: "stream_ended" });
      await expect(stream.receiveEvent(200)).rejects.toThrow("provider failed");
    } finally {
      await stream.close();
    }
  });

  it.each([true, false])("checks VP9 delivery when close races the peer (ack=%s)", async (ack) => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    stream.sendVp9(syntheticVp9Keyframe(640, 480));
    if (ack)
      Socket.instance.dispatchEvent(
        new MessageEvent("message", { data: '{"type":"ack","seq":1}' }),
      );
    Socket.instance.readyState = 2;
    const closing = stream.close();
    Socket.instance.readyState = 3;
    Socket.instance.dispatchEvent(Object.assign(new Event("close"), { code: 1000 }));
    await closing;
    expect(stream.state).toBe(ack ? "closed" : "failed");
    if (!ack) expect(stream.error?.code).toBe("transport_error");
  });

  it.each(["vp9", "image"])(
    "preserves the first sequence after a failed %s write",
    async (kind) => {
      const { client, Socket } = setupSocket();
      const stream = await client.connect({
        questions: [{ id: "a", text: "OK?", type: "yes_no" }],
      });
      const send = () =>
        kind === "vp9"
          ? stream.sendVp9(syntheticVp9Keyframe(640, 480), 0)
          : stream.sendImage(new Uint8Array([1]));
      const socket = Socket.instance;
      try {
        vi.spyOn(socket, "send").mockImplementationOnce(() => {
          throw new Error("write failed");
        });
        expect(send).toThrow("write failed");
        expect(send()).toBe(0);
      } finally {
        await stream.close({ drainTimeoutMs: 0 });
      }
    },
  );

  it.each(["vp9", "image"])("releases queued %s on close during reconnect", async (kind) => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    Socket.instance.readyState = 3;
    Socket.instance.dispatchEvent(Object.assign(new Event("close"), { code: 1011 }));
    await Promise.resolve();
    expect(stream.state).toBe("reconnecting");
    if (kind === "vp9") stream.sendVp9(syntheticVp9Keyframe(640, 480));
    else stream.sendImage(new Uint8Array([1]));
    await stream.close();
    expect(stream.state).toBe("failed");
    expect(stream.error?.message).toContain("undelivered");
    expect(stream["pendingImages"]).toHaveLength(0);
    expect(stream["log"].replay).toHaveLength(0);
  });

  it("releases the live socket on ended without waiting for a close event", async () => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    const closed = vi.spyOn(Socket.instance, "close");
    try {
      stream.sendVp9(syntheticVp9Keyframe(640, 480));
      Socket.instance.dispatchEvent(
        new MessageEvent("message", { data: '{"type":"result","seq":0,"answers":[]}' }),
      );
      Socket.instance.dispatchEvent(new MessageEvent("message", { data: '{"type":"ended"}' }));
      await expect(stream.receive(200)).resolves.toMatchObject({ seq: 0 });
      await expect(stream.receive(200)).resolves.toBeNull();
      expect(closed).toHaveBeenCalledTimes(1);
      expect(stream.clientAck).toBe(1);
      expect(stream["log"].replay).toHaveLength(0);
    } finally {
      await stream.close();
    }
  });

  it("keeps a result and fatal close racing a failed end write", async () => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    const socket = Socket.instance;
    socket.send = () => {
      queueMicrotask(() => {
        socket.dispatchEvent(
          new MessageEvent("message", { data: '{"type":"result","seq":0,"answers":[]}' }),
        );
        socket.readyState = 3;
        socket.dispatchEvent(Object.assign(new Event("close"), { code: 4402 }));
      });
      throw new Error("write failed");
    };
    await stream.close();
    expect(await stream.receive(0)).toMatchObject({ seq: 0 });
    expect(stream.error?.code).toBe("fatal_credits");
  });

  it("drains a queued error before a clean socket close", async () => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    Socket.instance.dispatchEvent(
      new MessageEvent("message", {
        data: JSON.stringify({ type: "error", code: "out_of_credits", message: "empty" }),
      }),
    );
    Socket.instance.readyState = 3;
    Socket.instance.dispatchEvent(Object.assign(new Event("close"), { code: 1000 }));
    await stream.close();
    expect(stream.error?.code).toBe("out_of_credits");
  });

  it.each([true, false])("keeps fatal close when client closes first=%s", async (first) => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    Socket.instance.dispatchEvent(
      new MessageEvent("message", {
        data: JSON.stringify({ type: "result", seq: 0, answers: [] }),
      }),
    );
    Socket.instance.readyState = 2;
    const closing = first ? stream.close() : null;
    Socket.instance.readyState = 3;
    Socket.instance.dispatchEvent(Object.assign(new Event("close"), { code: 4402 }));
    await (closing ?? stream.close());
    expect(await stream.receive(0)).toMatchObject({ seq: 0 });
    await expect(stream.receive(0)).rejects.toMatchObject({ code: "fatal_credits" });
    expect(stream.error?.code).toBe("fatal_credits");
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

  it("fails reattach when unconfirmed VP9 was evicted before the drop", async () => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    try {
      stream.sendVp9(syntheticVp9Keyframe(640, 480));
      const delta = syntheticVp9Delta();
      for (let i = 1; i <= 3600; i++) stream.sendVp9(delta);
      Socket.instance.readyState = 3;
      Socket.instance.dispatchEvent(Object.assign(new Event("close"), { code: 1011 }));
      await expect(stream.receive(2000)).rejects.toThrow(/replay history/);
      expect(stream.state).toBe("failed");
      expect(stream.error?.code).toBe("transport_error");
    } finally {
      await stream.close({ drainTimeoutMs: 0 });
    }
  });

  it("rejects overflow before assigning a sequence number to an unsent VP9 frame", async () => {
    const { client, Socket } = setupSocket();
    const sent: number[] = [];
    Socket.prototype.send = (data?: Uint8Array | string) => {
      if (data instanceof Uint8Array) sent.push(Number(new DataView(data.buffer).getBigUint64(0)));
    };
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    try {
      stream.sendVp9(syntheticVp9Keyframe(640, 480), 0);
      Socket.instance.readyState = 3;
      Socket.instance.dispatchEvent(Object.assign(new Event("close"), { code: 1011 }));
      await Promise.resolve();
      expect(stream.state).toBe("reconnecting");
      const delta = syntheticVp9Delta();
      for (let seq = 1; seq < 3600; seq++) expect(stream.sendVp9(delta, seq)).toBe(seq);
      for (const frame of [delta, syntheticVp9Keyframe(640, 480)]) {
        expect(() => stream.sendVp9(frame, 3600)).toThrow(
          expect.objectContaining({ code: "backpressure", retryable: true }),
        );
      }
      await vi.waitFor(() => expect(stream.state).toBe("open"));
      expect(sent.slice(1)).toEqual(Array.from({ length: 3600 }, (_, i) => i));
      expect(stream.sendVp9(syntheticVp9Keyframe(640, 480), 3600)).toBe(3600);
    } finally {
      await stream.close({ drainTimeoutMs: 0 });
    }
  });

  it("closes the rejected socket before retrying an asynchronous attachment", async () => {
    const { Socket } = setupSocket();
    const closed = vi.spyOn(Socket.prototype, "close");
    const retry = new ReconnectController(2000, 1000);
    let attempts = 0;
    let closedBeforeRetry = 0;
    const ok = await retry.resume(
      0,
      0,
      () => "ws://example.test/s",
      async () => {
        if (++attempts === 1) throw new Error("replay failed");
        closedBeforeRetry = closed.mock.calls.length;
      },
    );
    expect(closedBeforeRetry).toBe(1);
    expect(ok).toBe(true);
    expect(attempts).toBe(2);
  });

  it("rejects a queued image on bare close before the reattach ack", async () => {
    const { client, Socket } = setupSocket();
    const stream = await client.connect({ questions: [{ id: "a", text: "OK?", type: "yes_no" }] });
    Socket.instance.readyState = 3;
    Socket.instance.dispatchEvent(Object.assign(new Event("close"), { code: 1011 }));
    await Promise.resolve();
    expect(stream.state).toBe("reconnecting");
    vi.stubGlobal(
      "WebSocket",
      class extends EventTarget {
        constructor() {
          super();
          queueMicrotask(() =>
            this.dispatchEvent(Object.assign(new Event("close"), { code: 1000 })),
          );
        }
      },
    );
    try {
      stream.sendImage(new Uint8Array([1, 2]));
      await expect(stream.receive(3000)).rejects.toMatchObject({ code: "transport_error" });
    } finally {
      await stream.close();
    }
  });

  it.each([false, true])("handles failed replay with a queued image (fatal=%s)", async (fatal) => {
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
        if (this.attempt === 3) {
          if (fatal) {
            this.message({ type: "result", seq: 0, t: 0, answers: [] });
            this.dispatchEvent(Object.assign(new Event("close"), { code: 4402 }));
          }
          throw new Error("send failed");
        }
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
      if (fatal) {
        await expect(stream.receive(1000)).rejects.toMatchObject({ code: "fatal_credits" });
        expect(attempts).toBe(3);
      } else {
        expect(sent).toEqual([1, 2]);
      }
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
