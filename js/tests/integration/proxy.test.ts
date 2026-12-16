import { afterEach, describe, expect, it, vi } from "vitest";
import { Condition, Span03, getAnswer } from "../../src/index.js";
import { createSpan03Proxy, type Span03ProxyOptions } from "../../src/next.js";
import { API_KEY, FakeSpan03, JPEG } from "../fakes/span03.js";

const APP = "https://app.example";

function setup(opts: Partial<Span03ProxyOptions> = {}) {
  const fake = new FakeSpan03();
  const upstream: Request[] = [];
  const proxy = createSpan03Proxy({
    apiKey: API_KEY,
    baseUrl: "https://fake.span03",
    authorize: () => true,
    fetch: async (input, init) => {
      upstream.push(new Request(input, init));
      return fake.fetch(input, init);
    },
    ...opts,
  });
  // A browser-side client whose fetch goes straight into the route handler.
  const browser = new Span03({
    baseUrl: "/api/span03",
    fetch: (input, init) => {
      const request = new Request(new URL(input, APP), init);
      const path = new URL(request.url).pathname.replace(/^\/api\/span03\//, "").split("/");
      return proxy.handle(request, { params: Promise.resolve({ path }) });
    },
  });
  return { fake, proxy, browser, upstream };
}

afterEach(() => {
  vi.unstubAllEnvs();
});

describe("createSpan03Proxy", () => {
  it.each([
    [undefined, undefined, "https://gateway.respan.ai/health"],
    [" ", " https://proxy.example/base/ ", "https://proxy.example/base/health"],
    ["https://custom.example/", "https://proxy.example", "https://custom.example/health"],
  ] as const)("resolves upstream %s with environment %s", async (baseUrl, env, expected) => {
    vi.stubEnv("OPENWATCH_BASE_URL", env);
    vi.stubEnv("SPAN03_BASE_URL", "https://legacy.example");
    const proxy = createSpan03Proxy({
      baseUrl,
      apiKey: API_KEY,
      authorize: () => true,
      fetch: async (url) => new Response(url),
    });
    const response = await proxy.handle(new Request(APP + "/health"), {
      params: { path: ["health"] },
    });
    expect(await response.text()).toBe(expected);
  });

  it("forwards a full stream round trip and adds the key server-side", async () => {
    const { fake, browser, upstream } = setup();
    const info = await browser.createStream([new Condition("door open", { name: "door" })], {
      width: 640,
      height: 360,
    });
    const frame = await browser.sendFrame(info.stream_id, 0.5, JPEG);
    expect(getAnswer(frame, "door")?.value).toBe(false);
    expect((await browser.ask(info.stream_id, "is it dark")).answer.type).toBe("yes_no");
    expect((await browser.health()).ready).toBe(true);
    expect((await browser.models()).latest).toBe("v14");
    await browser.closeStream(info.stream_id);
    expect(fake.streams.size).toBe(0);
    expect(
      upstream.map((r) => `${r.method} ${new URL(r.url).pathname}${new URL(r.url).search}`),
    ).toEqual([
      "POST /v1/streams",
      `POST /v1/streams/${info.stream_id}/frames?t=0.5`,
      `POST /v1/streams/${info.stream_id}/ask`,
      "GET /health",
      "GET /v1/models",
      `DELETE /v1/streams/${info.stream_id}`,
    ]);
    expect(upstream.every((r) => r.headers.get("authorization") === `Bearer ${API_KEY}`)).toBe(
      true,
    );
    expect(fake.frameBodies[0]).toEqual(JPEG);
  });

  it("does not forward cookies or the caller's authorization", async () => {
    const { proxy, upstream } = setup();
    await proxy.GET(
      new Request(`${APP}/api/span03/health`, {
        headers: { cookie: "session=secret", authorization: "Bearer user-token" },
      }),
    );
    expect(upstream[0]!.headers.get("cookie")).toBeNull();
    expect(upstream[0]!.headers.get("authorization")).toBe(`Bearer ${API_KEY}`);
  });

  it("adds configured upstream headers server-side", async () => {
    const { proxy, upstream } = setup({
      headers: () => ({ "CF-Access-Client-Id": "id", "CF-Access-Client-Secret": "secret" }),
    });
    await proxy.GET(new Request(`${APP}/api/span03/health`));
    expect(upstream[0]!.headers.get("cf-access-client-id")).toBe("id");
    expect(upstream[0]!.headers.get("authorization")).toBe(`Bearer ${API_KEY}`);
  });

  it("passes API errors through with their status and retry-after", async () => {
    const { fake, proxy } = setup();
    fake.coldStarts = 1;
    const res = await proxy.GET(new Request(`${APP}/api/span03/v1/models`));
    expect(res.status).toBe(503);
    expect(((await res.json()) as { error: { code: string } }).error.code).toBe("engine_starting");
    expect(res.headers.get("cache-control")).toBe("no-store");
  });

  it("requires authorization", async () => {
    const denied = setup({ authorize: () => false });
    const res = await denied.proxy.GET(new Request(`${APP}/api/span03/health`));
    expect(res.status).toBe(401);
    expect(denied.upstream).toHaveLength(0);

    const custom = setup({ authorize: () => new Response("go away", { status: 403 }) });
    expect((await custom.proxy.GET(new Request(`${APP}/api/span03/health`))).status).toBe(403);

    const throwing = setup({
      authorize: () => {
        throw new Error("auth backend down");
      },
    });
    expect((await throwing.proxy.GET(new Request(`${APP}/api/span03/health`))).status).toBe(401);

    expect(() => createSpan03Proxy({} as Span03ProxyOptions)).toThrow(/authorize/);
  });

  it("only forwards Span-03 endpoints and methods", async () => {
    const { proxy, upstream } = setup();
    const res = await proxy.GET(new Request(`${APP}/api/span03/v1/admin`));
    expect(res.status).toBe(404);
    const traversal = await proxy.GET(
      new Request(`${APP}/api/span03/v1/watch_streams/../../admin`),
    );
    expect(traversal.status).toBe(404);
    const method = await proxy.DELETE(
      new Request(`${APP}/api/span03/health`, { method: "DELETE" }),
    );
    expect(method.status).toBe(405);
    expect(method.headers.get("allow")).toBe("GET");
    expect(upstream).toHaveLength(0);
  });

  it("finds the path without route params, by prefix or by suffix", async () => {
    const byPrefix = setup({ prefix: "/api/span03" });
    expect((await byPrefix.proxy.GET(new Request(`${APP}/api/span03/health`))).status).toBe(200);
    expect((await byPrefix.proxy.GET(new Request(`${APP}/other/health`))).status).toBe(404);
    const bySuffix = setup();
    expect((await bySuffix.proxy.GET(new Request(`${APP}/anything/v1/models`))).status).toBe(200);
  });

  it("reads the key from the environment and reports a missing one", async () => {
    const fake = new FakeSpan03();
    vi.stubEnv("RESPAN_API_KEY", "");
    vi.stubEnv("OPENWATCH_API_KEY", "");
    vi.stubEnv("SPAN03_API_KEY", API_KEY);
    const proxy = createSpan03Proxy({
      authorize: () => true,
      baseUrl: "https://fake.span03",
      fetch: fake.fetch,
    });
    expect((await proxy.GET(new Request(`${APP}/api/span03/v1/models`))).status).toBe(200);
    vi.stubEnv("SPAN03_API_KEY", "");
    const res = await proxy.GET(new Request(`${APP}/api/span03/v1/models`));
    expect(res.status).toBe(500);
    expect(await res.text()).not.toContain("s3k");
  });

  it("limits the body size", async () => {
    const { proxy, upstream } = setup({ maxBodyBytes: 4 });
    const res = await proxy.POST(
      new Request(`${APP}/api/span03/v1/streams/st_1/frames?t=0`, {
        method: "POST",
        body: JPEG as BlobPart,
      }),
    );
    expect(res.status).toBe(413);
    expect(upstream).toHaveLength(0);
  });

  it("forwards PUT /v1/streams/{id}/video, ws-token, and Idempotency-Key", async () => {
    const { proxy, browser, upstream } = setup();
    const job = await browser.createVideoJob([new Condition("door open", { name: "door" })], {
      idempotencyKey: "key-123",
    });
    expect(upstream[0]!.headers.get("idempotency-key")).toBe("key-123");
    const putRes = await proxy.PUT(
      new Request(`${APP}/api/span03/v1/streams/${job.stream_id}/video`, {
        method: "PUT",
        headers: { "content-type": "video/mp4" },
        body: new Uint8Array([0, 0, 0, 24, 102, 116, 121, 112]),
      }),
    );
    expect(putRes.status).toBe(202);
    const live = await browser.createStream([new Condition("door open", { name: "door" })]);
    const tok = await browser.createStreamToken(live.stream_id);
    expect(tok.ws_token).toMatch(/^wt_fake_/);
    expect(upstream.some((r) => new URL(r.url).pathname.endsWith("/ws-token"))).toBe(true);
  });

  it("reports an unreachable upstream", async () => {
    const proxy = createSpan03Proxy({
      apiKey: API_KEY,
      authorize: () => true,
      fetch: () => Promise.reject(new TypeError("fetch failed")),
    });
    const res = await proxy.GET(new Request(`${APP}/api/span03/health`));
    expect(res.status).toBe(502);
  });
});
