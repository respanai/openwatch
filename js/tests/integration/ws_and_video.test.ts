import { describe, expect, it } from "vitest";
import {
  AuthenticationError,
  Condition,
  Event,
  EventFired,
  OpenWatch,
  Span03,
  Span03Error,
  StateEnded,
  StateStarted,
  type FrameResult,
  type SignalEvent,
} from "../../src/index.js";
import { createOpenWatchProxy, createSpan03Proxy } from "../../src/next.js";
import { API_KEY, BASE_URL, FakeSpan03, JPEG, jpeg } from "../fakes/span03.js";

const WATCHES = [
  new Event("a cup is lifted", { name: "lift" }),
  new Condition("is the cup held", { name: "held" }),
];

function makeClient(fake: FakeSpan03): Span03 {
  return new Span03({
    apiKey: API_KEY,
    baseUrl: BASE_URL,
    fetch: fake.fetch,
    wsConnector: fake.wsConnect,
    sleep: async () => Promise.resolve(),
  });
}

describe("WebSocket push streaming (client.live.connect)", () => {
  it("streams binary frames over WebSocket and cleans up the server stream", async () => {
    const fake = new FakeSpan03();
    const client = makeClient(fake);
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    for (let i = 0; i < 4; i += 1) {
      await conn.send(jpeg(), { t: Number((i * 0.2).toFixed(6)) });
    }
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(fake.wsConnections).toBe(1);
    expect(fake.calls.some((c) => c.startsWith("WS /v1/streams/"))).toBe(true);
    expect(fake.calls.some((c) => c.endsWith("/frames"))).toBe(false);
    expect(results.map((r) => Number(r.t.toFixed(6)))).toEqual([0, 0.2, 0.4, 0.6]);
    expect(fake.streams.size).toBe(0);
  });

  it("supports direct respan-v1 gateway connect (mock-shelf) with X-Data-Respan-Params", async () => {
    const fake = new FakeSpan03();
    const gatewayClient = new OpenWatch({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      wsConnector: fake.wsConnect,
      respanParams: { session_identifier: "gateway-smoke" },
      sleep: async () => Promise.resolve(),
    });
    const conn = await gatewayClient.live.connect({
      watches: WATCHES,
      model: "mock-shelf",
      wsDirect: true,
      streamId: "docs_cam_01",
      queuePolicy: "block",
    });
    for (let i = 0; i < 3; i += 1) {
      await conn.send(JPEG, { t: Number((i * 0.2).toFixed(6)) });
    }
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(results).toHaveLength(3);
    expect(fake.calls).toContain("WS /v1/streams/docs_cam_01/ws");
    expect(fake.calls).not.toContain("POST /v1/watch_streams");
    expect(fake.calls).toContain("DELETE /v1/streams/docs_cam_01");
    expect(fake.wsHeadersIn[0]?.["X-Data-Respan-Params"]).toBeTruthy();
    expect(results.map((r) => r.client_seq)).toEqual([0, 1, 2]);
    expect(results[0]!.answers[0]?.value).toBe(true);
  });

  it("retries unavailable frames with identical client_seq and bytes", async () => {
    const fake = new FakeSpan03({ wsUnavailableCount: 1 });
    const client = makeClient(fake);
    const stateLog: Array<[string, string]> = [];
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    conn.on("state", ({ state, reason }) => stateLog.push([state, reason]));

    await conn.send(JPEG, { t: 0 });
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(results).toHaveLength(1);
    expect(fake.wsMessagesIn.filter((m) => m.type === "frame").map((m) => m.client_seq)).toEqual([
      0, 0,
    ]);
    expect(stateLog).toContainEqual(["warming", "unavailable"]);
  });

  it("answers every frame in block mode in exact order", async () => {
    const fake = new FakeSpan03({ frameDelay: 0.01 });
    const client = makeClient(fake);
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    for (let i = 0; i < 8; i += 1) {
      await conn.send(JPEG, { t: Number((i * 0.2).toFixed(6)) });
    }
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(fake.wsConnections).toBe(1);
    expect(results.map((r) => Number(r.t.toFixed(6)))).toEqual([
      0, 0.2, 0.4, 0.6, 0.8, 1, 1.2, 1.4,
    ]);
    expect(fake.wsMessagesIn.filter((m) => m.type === "frame").map((m) => m.client_seq)).toEqual([
      0, 1, 2, 3, 4, 5, 6, 7,
    ]);
  });

  it("reconnects on socket drop and resumes from ready.last_seq without losing frames", async () => {
    const fake = new FakeSpan03({ wsDropAfter: 2 });
    const client = makeClient(fake);
    const stateLog: Array<[string, string]> = [];
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    conn.on("state", ({ state, reason }) => stateLog.push([state, reason]));

    for (let i = 0; i < 6; i += 1) {
      await conn.send(JPEG, { t: Number((i * 0.2).toFixed(6)) });
    }
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(results.map((r) => Number(r.t.toFixed(6)))).toEqual([0, 0.2, 0.4, 0.6, 0.8, 1]);
    expect(fake.wsConnections).toBe(2);
    expect(stateLog).toContainEqual(["reopening", "ws_disconnected"]);
    expect(stateLog).toContainEqual(["live", "reconnected"]);
  });

  it("reopens a lost stream (4004) on the same weight", async () => {
    const fake = new FakeSpan03({ dropStreamAfter: 2 });
    fake.script = (_w, index) => {
      if (index === 1) fake.weight = "v13";
      return {};
    };
    const client = makeClient(fake);
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    for (let i = 0; i < 4; i += 1) {
      await conn.send(JPEG, { t: Number((i * 0.2).toFixed(6)) });
    }
    const pinnedModel = conn.model;
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(results.map((r) => Number(r.t.toFixed(6)))).toEqual([0, 0.2, 0.4, 0.6]);
    expect(pinnedModel).toBe("span-03-v14");
    expect(fake.openBodies.at(-1)?.model).toBe("span-03-v14");
    expect(fake.wsConnections).toBe(2);
  });

  it("transitions to warming on 4503 engine_starting and reconnects", async () => {
    const fake = new FakeSpan03({
      wsCloseAfter: 1,
      wsCloseCode: 4503,
      wsCloseReason: "retry_after=5",
    });
    const client = makeClient(fake);
    const stateLog: Array<[string, string]> = [];
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    conn.on("state", ({ state, reason }) => stateLog.push([state, reason]));

    for (let i = 0; i < 3; i += 1) {
      await conn.send(JPEG, { t: Number((i * 0.2).toFixed(6)) });
    }
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(stateLog).toContainEqual(["warming", "engine_starting"]);
    expect(results).toHaveLength(3);
    expect(fake.wsConnections).toBe(2);
  });

  it("fails immediately on 4001 unauthorized", async () => {
    const fake = new FakeSpan03({
      wsCloseAfter: 1,
      wsCloseCode: 4001,
      wsCloseReason: "unauthorized",
    });
    const client = makeClient(fake);
    const conn = await client.live.connect({ watches: WATCHES, queuePolicy: "block" });
    await expect(async () => {
      for (let i = 0; i < 4; i += 1) {
        await conn.send(JPEG, { t: Number((i * 0.2).toFixed(6)) });
      }
      await conn.close();
    }).rejects.toBeInstanceOf(AuthenticationError);
    await conn.close();
  });

  it("mints a stream token automatically when using a proxy without a client API key", async () => {
    const fake = new FakeSpan03();
    const proxy = createOpenWatchProxy({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      authorize: () => true,
      fetch: fake.fetch,
    });
    const browserClient = new OpenWatch({
      baseUrl: "https://app.example/api/openwatch",
      fetch: (input, init) => proxy.handle(new Request(input, init)),
      wsConnector: fake.wsConnect,
      sleep: async () => Promise.resolve(),
    });
    expect(browserClient.hasApiKey).toBe(false);

    const conn = await browserClient.live.connect({ watches: WATCHES, queuePolicy: "block" });
    await conn.send(JPEG, { t: 0 });
    await conn.send(JPEG, { t: 0.2 });
    await conn.close();

    const results: FrameResult[] = [];
    for await (const r of conn) results.push(r);
    expect(results).toHaveLength(2);
    // Initial WS attach uses the single-use ws_token from POST /v1/streams via subprotocol,
    // never in URL query params or Authorization header.
    expect(fake.wsSubprotocolsIn[0]?.[0]).toBe("respan-v1");
    expect(fake.wsSubprotocolsIn[0]?.[1]).toMatch(/^respan-auth\.wt_fake_/);
    expect(fake.wsUrlsIn[0]).not.toContain("token=");
    expect(fake.wsHeadersIn[0]?.Authorization).toBeUndefined();
    expect(fake.wsConnections).toBe(1);
  });
});

describe("HTTP recorded-video jobs", () => {
  it("runs POST -> PUT /video -> cursor-paginated GET -> GET /frames/{index}", async () => {
    const fake = new FakeSpan03({ videoFrames: 4, videoPageSize: 2, videoPollSteps: 2 });
    const client = makeClient(fake);

    const mp4Bytes = new Uint8Array([0, 0, 0, 24, 102, 116, 121, 112]);
    const analysis = await client.analyzeVideo(mp4Bytes, WATCHES, {
      fps: 5,
      pollInterval: 0,
      idempotencyKey: "vid-job-001",
    });
    expect(analysis.video_id).toBe("vid_fake_1");
    expect(analysis.model).toBe("span-03-v14");
    expect(analysis.frames.map((f) => f.t)).toEqual([0, 0.2, 0.4, 0.6]);
    expect(fake.videos.get("vid_fake_1")?.bytesLen).toBe(8);
    expect(fake.calls).toContain("POST /v1/streams");
    expect(fake.calls).toContain("PUT /v1/streams/vid_fake_1/video");
    expect(
      fake.calls.filter((c) => c === "GET /v1/streams/vid_fake_1").length,
    ).toBeGreaterThanOrEqual(2);
    expect(fake.idempotencyKeys.at(-1)).toBe("vid-job-001");

    const frame0 = await client.getStreamFrame("vid_fake_1", 0);
    expect(frame0[0]).toBe(0xff);
    expect(frame0[1]).toBe(0xd8);
    expect(fake.calls).toContain("GET /v1/streams/vid_fake_1/frames/0");

    await expect(client.analyzeVideo("https://cdn.example/clip.mp4", WATCHES)).rejects.toThrow(
      /PUT \/v1\/streams\/\{id\}\/video/,
    );
  });

  it("forwards recorded video jobs and frame fetches through createOpenWatchProxy", async () => {
    const fake = new FakeSpan03({ videoFrames: 3 });
    const proxy = createSpan03Proxy({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      authorize: () => true,
      fetch: fake.fetch,
    });
    const browserClient = new Span03({
      baseUrl: "https://app.example/api/span03",
      fetch: (input, init) => proxy.handle(new Request(input, init)),
      sleep: async () => Promise.resolve(),
    });

    const analysis = await browserClient.analyzeVideo(
      new Uint8Array([0, 0, 0, 24, 102, 116, 121, 112]),
      WATCHES,
      { fps: 5, pollInterval: 0 },
    );
    expect(analysis.frames).toHaveLength(3);
    const frame0 = await browserClient.getStreamFrame(analysis.video_id, 0);
    expect(frame0[0]).toBe(0xff);
    const ask = await browserClient.askVideo(analysis.video_id, 0.4, "number:how many cups");
    expect(ask.t).toBe(0.4);
    expect(ask.answer.value).toBe(1.2);
  });

  it("throws Span03Error when recorded video job fails", async () => {
    const fake = new FakeSpan03({ videoFrames: 5, videoErrorAfter: 2 });
    const client = makeClient(fake);
    await expect(
      client.analyzeVideo(new Uint8Array([0, 0, 0, 24, 102, 116, 121, 112]), WATCHES, {
        pollInterval: 0,
      }),
    ).rejects.toBeInstanceOf(Span03Error);
  });
});

describe("Structured watches JSON, filters & client.live.connect", () => {
  it("runs client.live.connect full POST -> WSS -> Close lifecycle with events and async iteration", async () => {
    expect(OpenWatch).toBe(Span03);
    expect(createOpenWatchProxy).toBe(createSpan03Proxy);

    const fake = new FakeSpan03({
      script: (w) => (w.text === "is anyone holding a box?" ? { value: true, conf: 0.95 } : {}),
    });
    const client = makeClient(fake);
    const conn = await client.live.connect({
      watches: {
        door_open: { type: "yes_no", text: "the door is open" },
        light: { type: "choice", text: "traffic light", options: ["red", "green"] },
      },
    });

    const viaCallback: FrameResult[] = [];
    let closedFired = false;
    conn.on("result", (r) => viaCallback.push(r));
    conn.on("close", () => {
      closedFired = true;
    });

    await conn.send(jpeg(640, 360));
    await conn.send(jpeg(640, 360));
    const r0 = await conn.receive();
    const r1 = await conn.receive();
    const askRes = await conn.ask("yes_no:is anyone holding a box?");
    expect(r0?.frame).toBe(0);
    expect(r1?.frame).toBe(1);
    expect(askRes.answer.value).toBe(true);
    expect(conn.streamId).toBe("st_fake_1");

    await conn.close();
    expect(conn.closed).toBe(true);
    expect(closedFired).toBe(true);
    expect(await conn.receive()).toBeNull();
    expect(viaCallback.map((r) => r.frame)).toEqual([0, 1]);
    expect(fake.calls).toContain("POST /v1/streams");
    expect(fake.calls).toContain("WS /v1/streams/st_fake_1/ws");
    expect(fake.calls).toContain("DELETE /v1/streams/st_fake_1");
  });

  it("supports eager open with width/height and for-await iteration on client.live.connect", async () => {
    const fake = new FakeSpan03();
    const client = makeClient(fake);
    const conn = await client.live.connect({
      watches: { door: { type: "yes_no", text: "door open" } },
      width: 640,
      height: 360,
    });
    expect(conn.streamId).toBe("st_fake_1");

    await conn.send(jpeg(640, 360), { t: 0 });
    await conn.send(jpeg(640, 360), { t: 0.2 });
    await conn.close();

    const frames: number[] = [];
    for await (const r of conn) frames.push(r.frame);
    expect(frames).toEqual([0, 1]);
  });

  it("rejects 404 when dynamic watches are set and allows explicit wsDirect", async () => {
    const { StreamNotFoundError } = await import("../../src/index.js");
    const fake = new FakeSpan03({ wsDirectOnly: true });
    const client = makeClient(fake);
    const conn = await client.live.connect({
      watches: { door: { type: "yes_no", text: "door open" } },
      model: "mock-shelf",
    });
    await expect(conn.send(jpeg(640, 360))).rejects.toBeInstanceOf(StreamNotFoundError);
    await conn.close();
    expect(fake.wsConnections).toBe(0);

    const direct = await client.live.connect({ model: "mock-shelf", wsDirect: true });
    await direct.send(jpeg(640, 360));
    const res = await direct.receive();
    expect(res?.frame).toBe(0);
    await direct.close();

    expect(fake.calls).toContain("POST /v1/streams");
    expect(fake.calls.some((c) => c.startsWith("WS /v1/streams/ap_"))).toBe(true);
    expect(fake.calls.some((c) => c.startsWith("DELETE /v1/streams/ap_"))).toBe(true);
  });

  it("wakes receive() and receiveEvent() when WS fails fatally in the background", async () => {
    const fake = new FakeSpan03({
      wsCloseAfter: 1,
      wsCloseCode: 4001,
      wsCloseReason: "unauthorized",
    });
    const client = makeClient(fake);
    const conn = await client.live.connect({
      watches: { door: { type: "yes_no", text: "door open" } },
    });
    const errors: Error[] = [];
    conn.on("error", (err) => errors.push(err));

    await conn.send(jpeg(640, 360));
    expect((await conn.receive())?.frame).toBe(0);
    await expect(conn.receive()).rejects.toBeInstanceOf(AuthenticationError);
    await expect(conn.receiveEvent()).rejects.toBeInstanceOf(AuthenticationError);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(AuthenticationError);
    await conn.close();
  });

  it("supports client-side filters, signals, timeline, events(), and on('event') on client.live.connect", async () => {
    const fake = new FakeSpan03({
      script: (w, index) => {
        if (w.name === "door_open") {
          return { value: index === 0 || (index >= 2 && index <= 4), conf: 0.95 };
        }
        if (w.name === "enters") {
          return { fired: index === 0 || index === 1 || index === 3, conf: 0.9 };
        }
        return {};
      },
    });
    const client = makeClient(fake);
    const watches = {
      door_open: { type: "yes_no" as const, text: "the door is open" },
      enters: { type: "moment" as const, text: "someone enters" },
    };
    const filters = {
      door_open: { debounce: 0.4 },
      enters: { throttle: 1.0 },
    };

    await expect(
      client.live.connect({ watches, filters: { typo: { debounce: 0.5 } } }),
    ).rejects.toThrow(/unknown watch names/);

    const conn = await client.live.connect({
      watches,
      filters,
      queuePolicy: "block",
    });

    const viaCallback: SignalEvent[] = [];
    conn.on("event", () => {
      throw new Error("boom in user event listener");
    });
    conn.on("event", (ev) => viaCallback.push(ev));

    for (let i = 0; i < 5; i += 1) {
      await conn.send(jpeg(640, 360), { t: Number((i * 0.4).toFixed(3)) });
    }
    await conn.close();

    const viaIterator: SignalEvent[] = [];
    for await (const ev of conn.events()) viaIterator.push(ev);

    expect(viaIterator).toEqual(viaCallback);
    const fired = viaIterator.filter((ev): ev is EventFired => ev instanceof EventFired);
    const started = viaIterator.filter((ev): ev is StateStarted => ev instanceof StateStarted);
    const ended = viaIterator.filter((ev): ev is StateEnded => ev instanceof StateEnded);

    expect(fired).toHaveLength(2);
    expect(Number((fired[1]!.t - fired[0]!.t).toFixed(3))).toBe(1.2);
    expect(started).toHaveLength(1);
    expect(started[0]!.name).toBe("door_open");
    expect(ended).toHaveLength(1);
    expect(ended[0]!.reason).toBe("session_ended");

    const rawFrames: number[] = [];
    for await (const r of conn) rawFrames.push(r.frame);
    expect(rawFrames).toEqual([0, 1, 2, 3, 4]);

    expect(conn.signals.has("door_open")).toBe(true);
    expect(conn.timeline.toText()).toContain("enters");
    expect(conn.timeline.toText()).toContain("door_open");

    expect(fake.openBodies).toHaveLength(1);
    expect(fake.openBodies[0]!.watches).toEqual([
      { name: "door_open", type: "yes_no", text: "the door is open" },
      { name: "enters", type: "moment", text: "someone enters" },
    ]);
  });

  it("supports maxFps pacing before transform, dynamic maxFps, transform hooks, and built-in ring", async () => {
    const fake = new FakeSpan03({
      script: (w, _i, t) =>
        w.name === "door_open"
          ? { value: t >= 0.4, conf: 0.95, probs: { yes: t >= 0.4 ? 0.95 : 0.05 } }
          : {},
    });
    const client = makeClient(fake);
    const transformCalls: number[] = [];

    const step1 = (tag: unknown) => {
      const n = Number(tag);
      transformCalls.push(n);
      if (n === 100) return null; // skip frame (e.g. motion gate)
      return { tag: n, bytes: jpeg(640, 360) };
    };
    const step2 = async (item: unknown) => {
      const entry = item as { bytes: Uint8Array };
      return entry.bytes;
    };

    const conn = await client.live.connect({
      watches: { door_open: { type: "yes_no", text: "the door is open" } },
      filters: { door_open: { debounce: 0 } },
      fps: 5,
      maxFps: 5,
      transform: [step1, step2],
      ringSeconds: 10,
      queuePolicy: "block",
    });

    expect(conn.ring).not.toBeNull();
    expect(conn.maxFps).toBe(5);

    const sentIndices: number[] = [];
    for (let i = 0; i < 19; i += 1) {
      const t = Number((i / 30).toFixed(6));
      expect(conn.shouldSend(t)).toBe([0, 6, 12, 18].includes(i));
      if (await conn.send(i, { t })) sentIndices.push(i);
    }
    expect(sentIndices).toEqual([0, 6, 12, 18]);
    expect(transformCalls).toEqual([0, 6, 12, 18]);

    // Dynamically adjust to 10fps at runtime.
    conn.maxFps = 10;
    expect(await conn.send(99, { t: 0.65 })).toBe(false);
    expect(await conn.send(100, { t: 0.7 })).toBe(false); // skipped by transform returning null
    expect(await conn.send(101, { t: 0.71 })).toBe(true);
    expect(transformCalls).toEqual([0, 6, 12, 18, 100, 101]);

    expect(conn.ring!.length).toBe(5);
    expect(conn.ring!.at(0.4)?.t).toBe(0.4);

    await conn.close();
    expect(conn.values.door_open).toBe(true);
    const events: SignalEvent[] = [];
    for await (const ev of conn.events()) events.push(ev);
    const started = events.filter(
      (ev): ev is StateStarted => ev instanceof StateStarted && ev.name === "door_open",
    );
    expect(started).toHaveLength(1);
    expect(started[0]!.t).toBe(0.4);
    expect(conn.ring!.at(started[0]!.t)).not.toBeNull();

    expect(() => {
      conn.maxFps = 0;
    }).toThrow(RangeError);
  });
});
