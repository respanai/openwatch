import { describe, expect, it } from "vitest";
import {
  AuthenticationError,
  Condition,
  LeaseState,
  Span03,
  Span03Error,
  StreamNotFoundError,
  TransportError,
  WebSocketClosed,
  decodeFrameMessage,
  makeFrame,
  type FrameResult,
  type WebSocketConnection,
} from "../../src/index.js";
import { Lease } from "../../src/session/lease.js";
import { Deferred } from "../../src/internal/async.js";
import { API_KEY, BASE_URL, FakeSpan03, JPEG, jpeg } from "../fakes/span03.js";

const WATCHES = [new Condition("the door is open", { name: "door" })];

function makeClient(fake: FakeSpan03): Span03 {
  return new Span03({
    apiKey: API_KEY,
    baseUrl: BASE_URL,
    fetch: fake.fetch,
    wsConnector: fake.wsConnect,
    sleep: async () => Promise.resolve(),
  });
}

class ScriptedWS implements WebSocketConnection {
  private readonly out: (string | WebSocketClosed)[] = [];
  private waiter: Deferred | null = null;
  closed = false;

  constructor(
    private readonly onMessage: (
      kind: "frame" | "text",
      payload: Record<string, unknown>,
      ws: ScriptedWS,
    ) => void,
  ) {}

  emit(msg: Record<string, unknown>): void {
    this.out.push(JSON.stringify(msg));
    const w = this.waiter;
    this.waiter = null;
    w?.resolve();
  }

  drop(code = 1006, reason = "drop"): void {
    this.out.push(new WebSocketClosed(code, reason));
    const w = this.waiter;
    this.waiter = null;
    w?.resolve();
  }

  async sendBytes(data: Uint8Array): Promise<void> {
    const { header } = decodeFrameMessage(data);
    this.onMessage("frame", header as unknown as Record<string, unknown>, this);
  }

  async sendText(data: string): Promise<void> {
    this.onMessage("text", JSON.parse(data) as Record<string, unknown>, this);
  }

  async recv(): Promise<string | Uint8Array> {
    while (!this.out.length) {
      this.waiter ??= new Deferred();
      await this.waiter.promise;
    }
    const item = this.out.shift()!;
    if (item instanceof WebSocketClosed) throw item;
    return item;
  }

  async close(): Promise<void> {
    if (!this.closed) {
      this.closed = true;
      this.drop(1000, "closed");
    }
  }
}

describe("P1 review regression suite (transport, reconnect, NDJSON, lease, rollback)", () => {
  it("P1.01: block ws retry delivers all 4 frames without non_monotonic_time drops", async () => {
    const fake = new FakeSpan03({ frameDelay: 0.01, wsUnavailableCount: 1 });
    const client = makeClient(fake);
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    for (let i = 0; i < 4; i += 1) {
      await conn.send(JPEG, { t: Number((i * 0.2).toFixed(6)) });
    }
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(results.map((r) => Number(r.t.toFixed(6)))).toEqual([0, 0.2, 0.4, 0.6]);
  });

  it("P1.01: block mode fails fatally on non-unavailable frame rejection", async () => {
    const fake = new FakeSpan03();
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      sleep: async () => Promise.resolve(),
      wsConnector: async (url, headers, subprotocols) => {
        const conn = await fake.wsConnect(url, headers, subprotocols);
        const orig = conn.sendBytes.bind(conn);
        conn.sendBytes = async (data: Uint8Array) => {
          const { header } = decodeFrameMessage(data);
          if (header.client_seq === 0) {
            const bad = new Uint8Array(27);
            bad.set(data.subarray(0, 20), 0);
            bad.set(new TextEncoder().encode("corrupt"), 20);
            await orig(bad);
          } else {
            await orig(data);
          }
        };
        return conn;
      },
    });
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    await expect(async () => {
      await conn.send(JPEG, { t: 0 });
      await conn.send(JPEG, { t: 0.2 });
      await conn.close();
    }).rejects.toBeInstanceOf(Span03Error);
    await conn.close();
  });

  it("P1.02: block mode fails when server processed frame before answer was delivered", async () => {
    const fake = new FakeSpan03();
    let conns = 0;
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      sleep: async () => Promise.resolve(),
      wsConnector: async () => {
        conns += 1;
        return new ScriptedWS((kind, payload, ws) => {
          if (kind === "frame" && conns === 1) {
            ws.drop(1006, "dropped before answer");
          } else if (kind === "text" && payload.type === "ping") {
            ws.emit({ type: "resumed", resume_from_seq: 1, last_t: 0, state_lost: false });
          }
        });
      },
    });
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    await conn.send(JPEG, { t: 0 });
    await expect(conn.close()).rejects.toBeInstanceOf(TransportError);
    expect(conns).toBe(2);
  });

  it("P1.02: state_lost history replay does not duplicate already-delivered frames", async () => {
    const fake = new FakeSpan03();
    let conns = 0;
    const replayedSeqs: number[] = [];
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      sleep: async () => Promise.resolve(),
      wsConnector: async () => {
        conns += 1;
        return new ScriptedWS((kind, payload, ws) => {
          if (kind === "frame") {
            const seq = Number(payload.client_seq);
            const t = Number(payload.t);
            if (conns === 1 && seq === 0) {
              ws.emit({
                type: "frame_result",
                client_seq: 0,
                frame: 0,
                t: 0,
                answers: [{ name: "door", type: "yes_no", value: true, conf: 0.9 }],
              });
            } else if (conns === 1 && seq === 1) {
              ws.drop(1006, "worker restarted");
            } else if (conns === 2) {
              replayedSeqs.push(seq);
              ws.emit({
                type: "frame_result",
                client_seq: seq,
                frame: seq,
                t,
                answers: [{ name: "door", type: "yes_no", value: true, conf: 0.9 }],
              });
            }
          } else if (kind === "text" && payload.type === "ping") {
            ws.emit({ type: "resumed", resume_from_seq: 0, last_t: null, state_lost: true });
          }
        });
      },
    });
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    await conn.send(JPEG, { t: 0 });
    await conn.send(JPEG, { t: 0.2 });
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(conns).toBe(2);
    expect(replayedSeqs).toEqual([0, 1]);
    expect(results.map((r) => Number(r.t.toFixed(6)))).toEqual([0, 0.2]);
  });

  it("P1.03: client.live.connect refuses silent 404 fallback when dynamic watches are present", async () => {
    const fake = new FakeSpan03({ wsDirectOnly: true });
    const client = makeClient(fake);
    const conn = await client.live.connect({
      watches: { door: { type: "yes_no", text: "door open" } },
      model: "mock-shelf",
    });
    await expect(conn.send(JPEG)).rejects.toBeInstanceOf(StreamNotFoundError);
    await conn.close();
    expect(fake.wsConnections).toBe(0);
  });

  it("P1.04: recorded video jobs reject failed and cancelled terminal statuses", async () => {
    for (const [status, err] of [
      ["failed", { code: "decode_failed", message: "corrupt mp4" }],
      ["cancelled", null],
    ] as const) {
      const client = new Span03({
        apiKey: API_KEY,
        baseUrl: BASE_URL,
        sleep: async () => Promise.resolve(),
        fetch: async (input, init) => {
          const url = new URL(String(input));
          const method = init?.method ?? "GET";
          if (method === "POST" && url.pathname === "/v1/streams") {
            return Response.json(
              {
                stream_id: "vid_fail",
                source: "video",
                status: "uploading",
                model: "span-03-v14",
                fps: 5,
              },
              { status: 201 },
            );
          }
          if (method === "PUT" && url.pathname === "/v1/streams/vid_fail/video") {
            return Response.json(
              { stream_id: "vid_fail", status: "queued", size_bytes: 8 },
              { status: 202 },
            );
          }
          return Response.json({
            stream_id: "vid_fail",
            source: "video",
            status,
            model: "span-03-v14",
            fps: 5,
            frames: [],
            next_frames_cursor: null,
            error: err,
          });
        },
      });
      await expect(
        client.analyzeVideo(new Uint8Array([0, 0, 0, 24, 102, 116, 121, 112]), WATCHES, {
          pollInterval: 0,
        }),
      ).rejects.toBeInstanceOf(Span03Error);
    }
  });

  it("P1.06: Lease.reopen does not deadlock when WS closes with 4004 mid-drain", async () => {
    const fake = new FakeSpan03({ frameDelay: 0.02, dropStreamAfter: 1 });
    const client = makeClient(fake);
    const lease = new Lease(client, WATCHES, "span-03", 5, () => undefined, {
      transport: "ws",
      queuePolicy: "block",
      queueMax: 2,
    });
    await lease.open(640, 360);
    await lease.submit(makeFrame({ data: JPEG, t: 0, index: 0, width: 1280, height: 720 }));
    await lease.submit(makeFrame({ data: JPEG, t: 0.2, index: 1, width: 1280, height: 720 }));

    const reopened = await Promise.race([
      lease.reopen("weight_change", "span-03"),
      new Promise<never>((_, reject) =>
        setTimeout(() => reject(new Error("deadlock timeout")), 1000),
      ),
    ]);
    expect(reopened.stream_id).not.toBe("st_fake_1");
    await lease.close();
  });

  it("P1.07: pending ask fails promptly on WS disconnect instead of hanging", async () => {
    const fake = new FakeSpan03({ frameDelay: 0.01, askDelay: 0.5, wsDropAfter: 1 });
    const client = makeClient(fake);
    const conn = await client.live.connect({ watches: WATCHES, width: 640, height: 360 });
    await conn.send(jpeg(640, 360), { t: 0 });
    await expect(
      Promise.race([
        conn.ask("yes_no:is it open?"),
        new Promise<never>((_, reject) => setTimeout(() => reject(new Error("ask hung")), 1000)),
      ]),
    ).rejects.toBeInstanceOf(TransportError);
    await conn.close();
  });

  it("P1.08: failed WS handshake rolls back server stream and never emits LIVE", async () => {
    const fake = new FakeSpan03();
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      sleep: async () => Promise.resolve(),
      wsConnector: async () => {
        throw new WebSocketClosed(4001, "unauthorized");
      },
    });
    const states: LeaseState[] = [];
    const lease = new Lease(
      client,
      WATCHES,
      "span-03",
      5,
      (state) => {
        states.push(state);
      },
      { transport: "ws" },
    );
    await expect(lease.open(640, 360)).rejects.toBeInstanceOf(AuthenticationError);
    expect(fake.streams.size).toBe(0);
    expect(fake.calls.some((c) => c.startsWith("DELETE /v1/streams/"))).toBe(true);
    expect(states).not.toContain(LeaseState.LIVE);

    await expect(
      client.live.connect({ watches: WATCHES, width: 640, height: 360 }),
    ).rejects.toBeInstanceOf(AuthenticationError);
    expect(fake.streams.size).toBe(0);
  });
});
