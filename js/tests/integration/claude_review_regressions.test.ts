import { describe, expect, it } from "vitest";
import {
  BadRequestError,
  Condition,
  LeaseState,
  Span03,
  StateSignal,
  StateStarted,
  TransportError,
  WebSocketClosed,
  coerceWatch,
  errorFromResponse,
  makeFrame,
  type WebSocketConnection,
  type WebSocketConnector,
} from "../../src/index.js";
import { createOpenWatchProxy } from "../../src/next.js";
import { Lease } from "../../src/session/lease.js";
import { API_KEY, BASE_URL, FakeSpan03, JPEG } from "../fakes/span03.js";

const WATCHES = [new Condition("the door is open", { name: "door" })];

function makeClient(
  fake: FakeSpan03,
  opts: {
    maxRetries?: number;
    coldStartTimeout?: number;
    wsConnector?: Span03["connectStreamWs"] extends never ? never : typeof fake.wsConnect;
  } = {},
): Span03 {
  return new Span03({
    apiKey: API_KEY,
    baseUrl: BASE_URL,
    retry: {
      maxRetries: opts.maxRetries ?? 2,
      backoffBase: 0.001,
      backoffMax: 0.01,
      coldStartTimeout: opts.coldStartTimeout ?? 120,
    },
    fetch: fake.fetch,
    wsConnector: opts.wsConnector ?? fake.wsConnect,
    sleep: async () => Promise.resolve(),
  });
}

describe("Claude SDK review regression suite (H1-H18, M2, M5, M12, M15-M17)", () => {
  it("H1: unknown close code 1002 fails fast without reconnecting; repeated 1006 stops at maxRetries", async () => {
    const fake = new FakeSpan03();
    let connects = 0;
    const client = makeClient(fake, {
      wsConnector: async (url, headers, subprotocols) => {
        connects += 1;
        const conn = await fake.wsConnect(url, headers, subprotocols);
        await conn.close(1002, "protocol_error");
        return conn;
      },
    });
    const errors: unknown[] = [];
    const lease = new Lease(client, WATCHES, "span-03", 5, () => undefined, {
      transport: "ws",
      onError: (err) => errors.push(err),
    });
    await lease.open(640, 360);
    await new Promise((r) => setTimeout(r, 30));
    expect(connects).toBe(1);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(TransportError);
    await lease.close();

    let drops = 0;
    const client2 = makeClient(fake, {
      maxRetries: 2,
      wsConnector: async (url, headers, subprotocols) => {
        drops += 1;
        const conn = await fake.wsConnect(url, headers, subprotocols);
        if (drops === 1) {
          await conn.close(1006, "net_drop");
          return conn;
        }
        let probeDone = false;
        const origRecv = conn.recv.bind(conn);
        const flaky: WebSocketConnection = {
          sendBytes: (d) => conn.sendBytes(d),
          sendText: (t) => conn.sendText(t),
          close: (c, r) => conn.close(c, r),
          recv: async () => {
            if (!probeDone) {
              probeDone = true;
              return origRecv();
            }
            throw new WebSocketClosed(1006, "drop_again");
          },
        };
        return flaky;
      },
    });
    const errors2: unknown[] = [];
    const lease2 = new Lease(client2, WATCHES, "span-03", 5, () => undefined, {
      transport: "ws",
      onError: (err) => errors2.push(err),
    });
    await lease2.open(640, 360);
    for (let i = 0; i < 40 && errors2.length === 0; i += 1) {
      await new Promise((r) => setTimeout(r, 10));
    }
    expect(errors2.length).toBeGreaterThan(0);
    expect(errors2[0]).toBeInstanceOf(TransportError);
    expect(drops).toBeLessThanOrEqual(4);
    await lease2.close();
  });

  it("H2: initial attach retries 4503 honoring retry_after beyond maxRetries", async () => {
    const fake = new FakeSpan03();
    let attempts = 0;
    const slept: number[] = [];
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      retry: { maxRetries: 2, coldStartTimeout: 120 },
      fetch: fake.fetch,
      wsConnector: async (url, headers, subprotocols) => {
        attempts += 1;
        if (attempts <= 5) throw new WebSocketClosed(4503, "engine_starting retry_after=7");
        return fake.wsConnect(url, headers, subprotocols);
      },
      sleep: async (s) => {
        slept.push(s);
      },
    });
    const lease = new Lease(client, WATCHES, "span-03", 5, () => undefined, { transport: "ws" });
    await lease.open(640, 360);
    expect(attempts).toBe(6);
    expect(slept).toEqual([7, 7, 7, 7, 7]);
    await lease.close();
  });

  it("H3: invalid frame does not leak in-flight slot", async () => {
    const fake = new FakeSpan03();
    const client = makeClient(fake);
    const answered: number[] = [];
    const lease = new Lease(client, WATCHES, "span-03", 5, () => undefined, {
      transport: "ws",
      queuePolicy: "block",
      queueMax: 1,
      onAnswer: (a) => answered.push(a.frame.t),
    });
    await lease.open(640, 360);
    await expect(
      lease.submit(makeFrame({ data: JPEG, t: -1, index: 0, width: 640, height: 360 })),
    ).rejects.toThrow(RangeError);
    await lease.submit(makeFrame({ data: JPEG, t: 0.2, index: 1, width: 640, height: 360 }));
    await lease.drain();
    expect(answered).toEqual([0.2]);
    await lease.close();
  });

  it("H6: server normal close 1000 does not open a new billed stream", async () => {
    const fake = new FakeSpan03();
    const opened: WebSocketConnection[] = [];
    const client = makeClient(fake, {
      wsConnector: async (url, headers, subprotocols) => {
        const conn = await fake.wsConnect(url, headers, subprotocols);
        opened.push(conn);
        return conn;
      },
    });
    const errors: unknown[] = [];
    const lease = new Lease(client, WATCHES, "span-03", 5, () => undefined, {
      transport: "ws",
      queuePolicy: "drop_oldest",
      onError: (err) => errors.push(err),
    });
    await lease.open(640, 360);
    expect(fake.streams.size).toBe(1);
    await opened[opened.length - 1]!.close(1000, "normal_closure");
    await new Promise((r) => setTimeout(r, 30));
    expect(fake.streams.size).toBe(1);
    expect(opened).toHaveLength(1);
    expect(errors).toHaveLength(0);
    await lease.close();
  });

  it("H7: reconnect renews single-use ws_token via POST /ws-token", async () => {
    const fake = new FakeSpan03();
    let tokenMints = 0;
    const opened: WebSocketConnection[] = [];
    const baseFetch = fake.fetch;
    const wrappedFetch: typeof fake.fetch = async (input, init) => {
      const url = String(input);
      if (url.endsWith("/ws-token")) {
        tokenMints += 1;
      }
      return baseFetch(input, init);
    };
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: wrappedFetch,
      wsConnector: async (url, headers, subprotocols) => {
        const conn = await fake.wsConnect(url, headers, subprotocols);
        opened.push(conn);
        return conn;
      },
      sleep: async () => Promise.resolve(),
    });
    const lease = new Lease(client, WATCHES, "span-03", 5, () => undefined, {
      transport: "ws",
      useWsToken: true,
    });
    await lease.open(640, 360);
    // Initial attach uses the single-use ws_token returned by POST /v1/streams.
    expect(tokenMints).toBe(0);
    await opened[opened.length - 1]!.close(1006, "drop");
    for (let i = 0; i < 30 && tokenMints < 1; i += 1) {
      await new Promise((r) => setTimeout(r, 10));
    }
    expect(tokenMints).toBeGreaterThanOrEqual(1);
    await lease.close();
  });

  it("H11: LiveConnection.close() racing a lazy open releases the server stream", async () => {
    const fake = new FakeSpan03();
    let releaseWs!: () => void;
    const wsGate = new Promise<void>((r) => {
      releaseWs = r;
    });
    let wsEntered!: () => void;
    const entered = new Promise<void>((r) => {
      wsEntered = r;
    });
    const client = makeClient(fake, {
      wsConnector: async (url, headers, subprotocols) => {
        wsEntered();
        await wsGate;
        return fake.wsConnect(url, headers, subprotocols);
      },
    });
    const conn = await client.live.connect({ watches: WATCHES });
    const sendPromise = conn.send(JPEG);
    const sendOutcome = sendPromise.then(
      () => null,
      (err: unknown) => err,
    );
    await entered;
    const closePromise = conn.close();
    await new Promise((r) => setTimeout(r, 10));
    releaseWs();
    expect(await sendOutcome).toBeInstanceOf(Error);
    await closePromise;
    expect(fake.streams.size).toBe(0);
  });

  it("H14: late answers after close do not emit StateStarted", async () => {
    const fake = new FakeSpan03({ script: () => ({ yes: true, conf: 0.95 }) });
    const conn = await makeClient(fake).live.connect({
      watches: WATCHES,
      queuePolicy: "block",
    });
    const seen: unknown[] = [];
    conn.on("event", (ev) => seen.push(ev));
    await conn.send(JPEG, { t: 0 });
    await conn.close();

    (
      conn as unknown as {
        handleAnswer: (item: unknown) => void;
      }
    ).handleAnswer({
      frame: makeFrame({ data: JPEG, t: 99, index: 99, width: 640, height: 360 }),
      result: { frame: 99, t: 99, answers: [{ name: "door", yes: true, conf: 0.99 }] },
      sentAt: 0,
      answeredAt: 0,
      dropped: 0,
      streamId: "st_1",
      model: "span-03",
    });
    expect(seen.some((e) => e instanceof StateStarted && e.t === 99)).toBe(false);
  });

  it("H16: readonly options (`as const`) compile cleanly on client.live.connect", async () => {
    const watches = {
      door: { type: "yes_no", text: "the door is open" },
      light: {
        type: "choice",
        text: "traffic light",
        options: ["red", "yellow", "green"],
      },
    } as const;
    const fake = new FakeSpan03();
    const conn = await makeClient(fake).live.connect({ watches });
    expect(conn.signals.get("door")).toBeInstanceOf(StateSignal);
    expect(conn.signals.get("light")).toBeInstanceOf(StateSignal);
    await conn.close();
  });

  it("H18 & M5: throwing listener does not kill transport; RangeError does not poison LiveConnection", async () => {
    const fake = new FakeSpan03();
    const client = makeClient(fake);
    const conn = await client.live.connect({ watches: WATCHES, width: 640, height: 360 });
    let seen = 0;
    conn.on("result", () => {
      seen += 1;
      if (seen === 1) throw new Error("user listener bug");
    });

    await expect(conn.send(JPEG, { t: -5 })).rejects.toThrow(RangeError);
    await conn.send(JPEG, { t: 0.2 });
    const first = await conn.receive();
    expect(first?.t).toBeCloseTo(0.2);

    await conn.send(JPEG, { t: 0.4 });
    const second = await conn.receive();
    expect(second?.t).toBeCloseTo(0.4);
    expect(seen).toBe(2);
    await conn.close();
  });

  it("M15: errorFromResponse ignores Object.prototype keys like 'constructor' and 'toString'", () => {
    const e1 = errorFromResponse(400, { error: { code: "constructor", message: "bad" } });
    const e2 = errorFromResponse(400, { error: { code: "toString", message: "bad" } });
    const e3 = errorFromResponse(400, { error: { code: "__proto__", message: "bad" } });
    expect(e1).toBeInstanceOf(BadRequestError);
    expect(e2).toBeInstanceOf(BadRequestError);
    expect(e3).toBeInstanceOf(BadRequestError);
  });

  it("M17: server respanParams overrides spoofed browser header & chunked POST enforces maxBodyBytes", async () => {
    let forwardedParams: string | null = null;
    const proxy = createOpenWatchProxy({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      authorize: () => true,
      maxBodyBytes: 8,
      headers: { "x-data-respan-params": "server-owned-params" },
      fetch: async (_input, init) => {
        forwardedParams = new Headers(init?.headers).get("x-data-respan-params");
        return Response.json({ ok: true });
      },
    });

    const getResp = await proxy.GET(
      new Request("https://app.test/api/span03/health", {
        headers: { "x-data-respan-params": "spoofed-by-browser" },
      }),
    );
    expect(getResp.status).toBe(200);
    expect(forwardedParams).toBe("server-owned-params");

    let chunksPulled = 0;
    const hugeStream = new ReadableStream<Uint8Array>({
      pull(controller) {
        chunksPulled += 1;
        if (chunksPulled > 100) {
          controller.close();
          return;
        }
        controller.enqueue(new Uint8Array(6).fill(65));
      },
    });
    const postReq = new Request("https://app.test/api/span03/v1/streams", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: hugeStream,
      duplex: "half",
    } as RequestInit);
    const postResp = await proxy.POST(postReq);
    expect(postResp.status).toBe(413);
    expect(chunksPulled).toBeLessThan(10);
  });

  it("H4: client.live.connect({ queuePolicy: 'block' }) defaults queueMax to 1", async () => {
    const fake = new FakeSpan03();
    const client = makeClient(fake);
    const blockConn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    const blockMax = (blockConn as unknown as { lease: { transport: { maxInFlight: number } } })
      .lease.transport.maxInFlight;
    expect(blockMax).toBe(1);
    await blockConn.close();

    const liveConn = await client.live.connect({ watches: WATCHES });
    const liveMax = (liveConn as unknown as { lease: { transport: { maxInFlight: number } } }).lease
      .transport.maxInFlight;
    expect(liveMax).toBe(2);
    await liveConn.close();
  });

  it("M2: block mode fails on server dropped message and drop_oldest flushes trailing drops", async () => {
    const fake = new FakeSpan03();
    const dropAllConnector = async (): Promise<WebSocketConnection> => {
      const queue: string[] = [];
      let wake: (() => void) | null = null;
      let closed = false;
      return {
        sendBytes: async () => {
          queue.push(JSON.stringify({ type: "dropped", seqs: [0] }));
          wake?.();
          wake = null;
        },
        sendText: async () => Promise.resolve(),
        recv: async () => {
          while (!queue.length && !closed) {
            await new Promise<void>((r) => {
              wake = r;
            });
          }
          if (queue.length) return queue.shift()!;
          throw new WebSocketClosed(1000, "closed");
        },
        close: async () => {
          closed = true;
          wake?.();
        },
      };
    };

    const blockConn = await makeClient(fake, { wsConnector: dropAllConnector }).live.connect({
      watches: WATCHES,
      queuePolicy: "block",
    });
    await blockConn.send(JPEG, { t: 0 });
    await expect(blockConn.receive()).rejects.toThrow(TransportError);
    await blockConn.close();

    const lease = new Lease(
      makeClient(fake, { wsConnector: dropAllConnector }),
      WATCHES,
      "span-03",
      5,
      () => undefined,
      { transport: "ws", queuePolicy: "drop_oldest" },
    );
    await lease.open(640, 360);
    await lease.submit(makeFrame({ data: JPEG, t: 0, index: 0, width: 640, height: 360 }));
    await lease.drain();
    expect(lease.takePendingDrops()).toBeGreaterThanOrEqual(1);
    await lease.close();
  });

  it("M12 & M16: TS filters accept snake_case min_conf and timeout, and coerceWatch rejects missing text", async () => {
    const fake = new FakeSpan03();
    const conn = await makeClient(fake).live.connect({
      watches: { door: { type: "yes_no", text: "the door is open" } },
      filters: { door: { min_conf: 0.8, timeout: 12 } },
    });
    const sig = conn.signals.get("door") as StateSignal;
    expect(sig.minConf).toBe(0.8);
    expect(sig.timeout).toBe(12);
    await conn.close();

    expect(() => coerceWatch({ type: "yes_no" } as never)).toThrow(TypeError);
    expect(() => coerceWatch({ type: "yes_no", text: "   " })).toThrow(TypeError);
  });

  it("H1: clean server close 1000 ends LiveConnection cleanly without hanging receive() or zombie send()", async () => {
    const fake = new FakeSpan03();
    let triggerClose!: () => void;
    const waitClose = new Promise<void>((r) => {
      triggerClose = r;
    });

    const closingConnector: WebSocketConnector = async (url, headers, subprotocols) => {
      const inner = await fake.wsConnect(url, headers, subprotocols);
      let firstDone = false;
      return {
        sendBytes: (d) => inner.sendBytes(d),
        sendText: (t) => inner.sendText(t),
        close: (c, r) => inner.close(c, r),
        async recv() {
          if (!firstDone) {
            firstDone = true;
            return inner.recv();
          }
          await waitClose;
          throw new WebSocketClosed(1000, "server_done");
        },
      };
    };

    const conn = await makeClient(fake, { wsConnector: closingConnector }).live.connect({
      watches: WATCHES,
    });
    await conn.send(JPEG, { t: 0 });
    expect(await conn.receive()).not.toBeNull();

    triggerClose();
    expect(await conn.receive()).toBeNull();
    expect(await conn.receiveEvent()).toBeNull();
    expect(conn.state).toBe(LeaseState.CLOSED);
    await expect(conn.send(JPEG, { t: 0.2 })).rejects.toThrow(/closed/i);
    await conn.close();
  });

  it("H2: close 4008 idle_timeout stays dormant without creating billed streams until next send()", async () => {
    const fake = new FakeSpan03();
    let triggerIdle!: () => void;
    const waitIdle = new Promise<void>((r) => {
      triggerIdle = r;
    });
    let wsCount = 0;

    const idleConnector: WebSocketConnector = async (url, headers, subprotocols) => {
      wsCount += 1;
      const myCount = wsCount;
      const inner = await fake.wsConnect(url, headers, subprotocols);
      let firstDone = false;
      return {
        sendBytes: (d) => inner.sendBytes(d),
        sendText: (t) => inner.sendText(t),
        close: (c, r) => inner.close(c, r),
        async recv() {
          if (!firstDone) {
            firstDone = true;
            return inner.recv();
          }
          if (myCount === 1) {
            await waitIdle;
            throw new WebSocketClosed(4008, "idle_timeout");
          }
          return inner.recv();
        },
      };
    };

    const conn = await makeClient(fake, { wsConnector: idleConnector }).live.connect({
      watches: WATCHES,
    });
    await conn.send(JPEG, { t: 0 });
    expect(await conn.receive()).not.toBeNull();
    expect(fake.streams.size).toBe(1);

    triggerIdle();
    await new Promise((r) => setTimeout(r, 40));
    // Still only 1 stream created while idle!
    expect(fake.streams.size).toBe(1);

    // Next real frame lazily opens a fresh stream and gets answered.
    await conn.send(JPEG, { t: 10 });
    expect(await conn.receive()).not.toBeNull();
    expect(fake.streams.size).toBe(2);
    await conn.close();
  });

  it("H3: two-step outage (1006 -> 4004 reopen) wakes callers waiting on send() instead of stranding them", async () => {
    const fake = new FakeSpan03();
    let triggerDrop!: () => void;
    const waitDrop = new Promise<void>((r) => {
      triggerDrop = r;
    });
    let connects = 0;

    const twoStepConnector: WebSocketConnector = async (url, headers, subprotocols) => {
      connects += 1;
      if (connects === 2) {
        // First reconnect probe returns 4004 -> triggers recursive handleClose(4004) reopen!
        throw new WebSocketClosed(4004, "stream_lost");
      }
      const inner = await fake.wsConnect(url, headers, subprotocols);
      const myIdx = connects;
      let firstDone = false;
      return {
        sendBytes: (d) => inner.sendBytes(d),
        sendText: (t) => inner.sendText(t),
        close: (c, r) => inner.close(c, r),
        async recv() {
          if (myIdx === 1 && !firstDone) {
            firstDone = true;
            return inner.recv();
          }
          if (myIdx === 1) {
            await waitDrop;
            throw new WebSocketClosed(1006, "network_drop");
          }
          return inner.recv();
        },
      };
    };

    const conn = await makeClient(fake, { wsConnector: twoStepConnector }).live.connect({
      watches: WATCHES,
    });
    await conn.send(JPEG, { t: 0 });
    expect(await conn.receive()).not.toBeNull();

    // Trigger 1006 drop, then concurrently call send() while the 1006 -> 4004 two-step recovery runs.
    triggerDrop();
    await new Promise((r) => setTimeout(r, 5));
    await conn.send(JPEG, { t: 0.4 });
    expect(await conn.receive()).not.toBeNull();
    await conn.close();
  });
});
