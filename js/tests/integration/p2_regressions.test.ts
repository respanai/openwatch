import { describe, expect, it } from "vitest";
import {
  Condition,
  Span03,
  decodeFrameMessage,
  makeFrame,
  type WebSocketConnection,
} from "../../src/index.js";
import { createOpenWatchProxy } from "../../src/next.js";
import { Lease } from "../../src/session/lease.js";
import { API_KEY, BASE_URL, FakeSpan03, JPEG, jpeg } from "../fakes/span03.js";

const WATCHES = [new Condition("the door is open", { name: "door" })];

describe("P2 review regression suite (P2.11 - P2.13)", () => {
  it("P2.11: concurrent submit() calls respect queueMax strictly", async () => {
    const fake = new FakeSpan03({ frameDelay: 0.02 });
    let current = 0;
    let peak = 0;
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      sleep: async () => Promise.resolve(),
      wsConnector: async (url, headers, subprotocols) => {
        const conn = await fake.wsConnect(url, headers, subprotocols);
        const origSend = conn.sendBytes.bind(conn);
        const origRecv = conn.recv.bind(conn);
        conn.sendBytes = async (data: Uint8Array) => {
          current += 1;
          peak = Math.max(peak, current);
          await new Promise((r) => setTimeout(r, 5));
          await origSend(data);
        };
        conn.recv = async () => {
          const msg = await origRecv();
          if (typeof msg === "string" && msg.includes('"frame_result"')) current -= 1;
          return msg;
        };
        return conn;
      },
    });
    const lease = new Lease(client, WATCHES, "span-03", 5, () => undefined, {
      transport: "ws",
      queuePolicy: "block",
      queueMax: 1,
    });
    await lease.open(640, 360);
    await Promise.all(
      [0, 1, 2, 3].map((i) =>
        lease.submit(makeFrame({ data: JPEG, t: i * 0.2, index: i, width: 1280, height: 720 })),
      ),
    );
    await lease.drain();
    await lease.close();
    expect(peak).toBe(1);
  });

  it("P2.11: LiveConnection.send keeps monotonic timestamps across mixed explicit and auto t", async () => {
    const fake = new FakeSpan03();
    const sentTimes: number[] = [];
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      sleep: async () => Promise.resolve(),
      wsConnector: async (url, headers, subprotocols) => {
        const conn = await fake.wsConnect(url, headers, subprotocols);
        const origSend = conn.sendBytes.bind(conn);
        conn.sendBytes = async (data: Uint8Array) => {
          const { header } = decodeFrameMessage(data);
          sentTimes.push(header.t);
          await origSend(data);
        };
        return conn;
      },
    });
    const conn = await client.live.connect({ watches: WATCHES, width: 640, height: 360 });
    await conn.send(jpeg(640, 360), { t: 2 });
    await conn.send(jpeg(640, 360));
    await expect(conn.send(jpeg(640, 360), { t: 1.5 })).rejects.toThrow(/strictly increase/);
    await conn.close();
    expect(sentTimes).toHaveLength(2);
    expect(sentTimes[0]).toBe(2);
    expect(sentTimes[1]!).toBeGreaterThan(2);
  });

  it("P2.12: long paginated video job succeeds across multiple poll pages", async () => {
    const fake = new FakeSpan03({ videoFrames: 8, videoPageSize: 2, videoPollSteps: 4 });
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      timeout: 0.18,
      fetch: fake.fetch,
      sleep: async () => Promise.resolve(),
    });
    const analysis = await client.analyzeVideo(
      new Uint8Array([0, 0, 0, 24, 102, 116, 121, 112]),
      WATCHES,
      { pollInterval: 0 },
    );
    expect(analysis.frames).toHaveLength(8);
  });

  it("P2.12: Next proxy allows larger maxVideoBodyBytes for PUT /video while keeping maxBodyBytes for frames", async () => {
    const fake = new FakeSpan03({ videoFrames: 2 });
    const proxy = createOpenWatchProxy({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      authorize: () => true,
      maxBodyBytes: 64,
      maxVideoBodyBytes: 4096,
      fetch: fake.fetch,
    });
    const createRes = await proxy.POST(
      new Request("https://app.example/api/openwatch/v1/streams", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          source: "video",
          model: "span-03",
          fps: 5,
        }),
      }),
    );
    expect(createRes.status).toBe(201);
    const created = (await createRes.json()) as { stream_id: string };

    const bigVideoReq = new Request(
      `https://app.example/api/openwatch/v1/streams/${created.stream_id}/video`,
      {
        method: "PUT",
        headers: { "content-type": "video/mp4" },
        body: new Uint8Array(256),
      },
    );
    const videoRes = await proxy.PUT(bigVideoReq);
    expect(videoRes.status).toBe(202);

    const tooBigFrameReq = new Request(
      "https://app.example/api/openwatch/v1/streams/st_1/frames?t=0",
      {
        method: "POST",
        headers: { "content-type": "image/jpeg" },
        body: new Uint8Array(128),
      },
    );
    const frameRes = await proxy.handle(tooBigFrameReq);
    expect(frameRes.status).toBe(413);
  });

  it("P2.13: connectStreamWs passes ws_token via respan-auth subprotocol and strips Authorization", async () => {
    const seen: Array<{ url: string; headers: Record<string, string>; subprotocols: string[] }> =
      [];
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      wsConnector: async (url, headers, subprotocols) => {
        seen.push({ url, headers, subprotocols: [...subprotocols] });
        return {} as WebSocketConnection;
      },
    });
    await client.connectStreamWs("st_1", {
      wsUrl: "wss://gw.example/v1/streams/st_1/ws?model=span-03",
      token: "wt_abc",
    });
    await client.connectStreamWs("st_1", {
      wsUrl: "wss://gw.example/v1/streams/st_1/ws",
      token: "wt_def",
    });
    expect(seen[0]!.url).toBe("wss://gw.example/v1/streams/st_1/ws?model=span-03");
    expect(seen[0]!.headers.Authorization).toBeUndefined();
    expect(seen[0]!.subprotocols).toEqual(["respan-v1", "respan-auth.wt_abc"]);
    expect(seen[1]!.url).toBe("wss://gw.example/v1/streams/st_1/ws");
    expect(seen[1]!.headers.Authorization).toBeUndefined();
    expect(seen[1]!.subprotocols).toEqual(["respan-v1", "respan-auth.wt_def"]);
  });

  it("P2.13: browser proxy client.live.connect authenticates via single-use ws_token subprotocol", async () => {
    const fake = new FakeSpan03();
    const proxy = createOpenWatchProxy({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      authorize: () => true,
      fetch: fake.fetch,
    });
    const browserClient = new Span03({
      baseUrl: "https://app.example/api/openwatch",
      fetch: (input, init) => proxy.handle(new Request(input, init)),
      wsConnector: fake.wsConnect,
      sleep: async () => Promise.resolve(),
    });
    const conn = await browserClient.live.connect({ watches: WATCHES, width: 640, height: 360 });
    await conn.send(jpeg(640, 360), { t: 0 });
    expect((await conn.receive())?.frame).toBe(0);
    await conn.close();
    expect(fake.wsSubprotocolsIn[0]?.[0]).toBe("respan-v1");
    expect(fake.wsSubprotocolsIn[0]?.[1]).toMatch(/^respan-auth\.wt_fake_/);
    expect(fake.wsUrlsIn[0]).not.toContain("token=");
  });

  it("P2.14: respan_params sent in POST /v1/streams body and Answer.p_yes flows into Observation.probs", async () => {
    const { FrameAnswered, observationsFrom, parseFrameResult } =
      await import("../../src/index.js");
    const fake = new FakeSpan03();
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      wsConnector: fake.wsConnect,
      respanParams: { customer_identifier: "cust_42" },
    });
    const info = await client.createStream(WATCHES, { idempotencyKey: "idem-42" });
    expect(fake.openBodies.at(-1)?.respan_params).toEqual({ customer_identifier: "cust_42" });
    expect(fake.idempotencyKeys.at(-1)).toBe("idem-42");
    await client.closeStream(info.stream_id);

    const obs = observationsFrom(
      new FrameAnswered({
        t: 0.2,
        frameIndex: 0,
        streamId: "st_1",
        model: "span-03-v14",
        capturedAt: 0,
        sentAt: 0,
        answeredAt: 0,
        result: parseFrameResult({
          frame: 0,
          t: 0.2,
          answers: [{ type: "yes_no", name: "door", t: 0.2, value: true, conf: 0.88, p_yes: 0.88 }],
        }),
      }),
    );
    expect(obs[0]?.probs.yes).toBe(0.88);
  });
});
