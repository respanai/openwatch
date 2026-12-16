import { afterEach, describe, expect, it, vi } from "vitest";
import {
  AuthenticationError,
  BadRequestError,
  Category,
  Condition,
  Event,
  NoFramesYetError,
  Span03,
  TimeNotIncreasingError,
  TransportError,
  V3Client,
  getAnswer,
} from "../../src/index.js";
import { API_KEY, BASE_URL, JPEG, PNG } from "../fakes/span03.js";
import { harness } from "../helpers.js";

const WATCHES = [
  new Event("a cup is lifted", { name: "lift" }),
  new Condition("is the cup on the table", { name: "on_table" }),
  new Category("cup color", ["red", "blue"], { name: "color" }),
];

afterEach(() => {
  vi.unstubAllEnvs();
});

describe("Span03 client", () => {
  it.each([
    [undefined, undefined, "https://gateway.respan.ai"],
    ["", "  ", "https://gateway.respan.ai"],
    [undefined, " https://proxy.example/base/// ", "https://proxy.example/base"],
    ["  ", "http://localhost:8000", "http://localhost:8000"],
    [" https://custom.example/ ", "https://proxy.example", "https://custom.example"],
  ] as const)("resolves baseUrl %s with environment %s to %s", async (baseUrl, env, expected) => {
    vi.stubEnv("OPENWATCH_BASE_URL", env);
    vi.stubEnv("SPAN03_BASE_URL", "https://legacy.example");
    const options = { apiKey: API_KEY, baseUrl };
    expect(new Span03(options).baseUrl).toBe(expected);
    const request = vi.spyOn(globalThis, "fetch").mockResolvedValue(new Response("{}"));
    try {
      await new V3Client(options).getStream("example");
      expect(request.mock.calls[0]?.[0]).toBe(expected + "/v1/streams/example");
    } finally {
      request.mockRestore();
    }
  });

  it("works in a browser without process.env", () => {
    vi.stubGlobal("process", undefined);
    try {
      expect(new Span03({ apiKey: API_KEY }).baseUrl).toBe("https://gateway.respan.ai");
      expect(new Span03({ baseUrl: "/custom/" }).baseUrl).toBe("/custom");
      expect(() => new V3Client({ apiKey: API_KEY })).not.toThrow();
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("requires a key unless pointed at a proxy", () => {
    vi.stubEnv("RESPAN_API_KEY", "");
    vi.stubEnv("OPENWATCH_API_KEY", "");
    vi.stubEnv("SPAN03_API_KEY", "");
    vi.stubEnv("OPENWATCH_BASE_URL", "  ");
    vi.stubEnv("SPAN03_BASE_URL", "https://legacy.example");
    expect(() => new Span03()).toThrow(/no API key/);
    expect(() => new Span03({ baseUrl: "/api/span03" })).not.toThrow();
    vi.stubEnv("RESPAN_API_KEY", "op://YourVault/YourItem/RESPAN_API_KEY");
    expect(() => new Span03()).toThrow(AuthenticationError);
    expect(() => new Span03()).toThrow(/1Password/);
  });

  it("does not show the key", () => {
    const { client } = harness();
    expect(String(client)).not.toContain(API_KEY);
    expect(JSON.stringify(client)).not.toContain(API_KEY);
  });

  it("runs a stream round trip", async () => {
    const { client, fake } = harness();
    const info = await client.createStream(WATCHES, { width: 1280, height: 720 });
    expect([info.model, info.width, info.height]).toEqual(["span-03-v14", 1280, 704]);
    await expect(client.ask(info.stream_id, "is there a cup")).rejects.toThrow(NoFramesYetError);
    const first = await client.sendFrame(info.stream_id, 0, JPEG);
    const second = await client.sendFrame(info.stream_id, 0.2, new Blob([PNG]));
    expect([first.frame, second.frame, second.t]).toEqual([0, 1, 0.2]);
    expect(getAnswer(second, "color")?.value).toBe("red");
    expect(getAnswer(first, "on_table")?.probs).toEqual({ yes: 0.4, no: 0.6 });
    await expect(client.sendFrame(info.stream_id, 0.2, JPEG)).rejects.toThrow(
      TimeNotIncreasingError,
    );
    expect((await client.ask(info.stream_id, "number:how many cups")).answer.value).toBe(1.2);
    const ask = await client.ask(info.stream_id, new Category("which", ["a", "b"]));
    expect(ask.answer.value).toBe("a");
    expect((await client.getStream(info.stream_id)).frames).toBe(2);
    const closed = await client.closeStream(info.stream_id);
    expect(closed.stream_id).toBe(info.stream_id);
    expect(closed.closed).toBe(true);
    // DELETE /v1/streams/{id} is idempotent HTTP 204 per Span-03 contract.
    expect((await client.closeStream(info.stream_id)).closed).toBe(true);
    expect(fake.streams.size).toBe(0);
  });

  it("sends frame times without float noise", async () => {
    const { client } = harness();
    const info = await client.createStream(WATCHES, { width: 640, height: 360 });
    expect((await client.sendFrame(info.stream_id, 0.1 + 0.2, JPEG)).t).toBe(0.3);
  });

  it("sends only the bytes of a Uint8Array view", async () => {
    const { client, fake } = harness();
    const info = await client.createStream(WATCHES, { width: 640, height: 360 });
    const padded = new Uint8Array(JPEG.length + 10);
    padded.set(JPEG, 5);
    await client.sendFrame(info.stream_id, 0, padded.subarray(5, 5 + JPEG.length));
    expect(fake.frameBodies[0]).toEqual(JPEG);
  });

  it("rejects non-image frames", async () => {
    const { client } = harness();
    const info = await client.createStream(WATCHES, { width: 640, height: 360 });
    await expect(
      client.sendFrame(info.stream_id, 0, new TextEncoder().encode("not an image")),
    ).rejects.toThrow(/JPEG, PNG or WebP/);
  });

  it("waits out a cold start", async () => {
    const { client, waits, sleeps } = harness({ coldStarts: 3 });
    const models = await client.models();
    expect(models.latest).toBe("v14");
    expect(waits.map((w) => w.reason)).toEqual(Array(3).fill("engine_starting"));
    expect(sleeps).toEqual([15, 15, 15]);
  });

  it("waits for a free slot when opening", async () => {
    const { client, waits } = harness({ busy: 2, modelBusy: 1 });
    await client.createStream(WATCHES, { width: 640, height: 360 });
    expect(waits.map((w) => w.reason)).toEqual(["no_free_slot", "no_free_slot", "model_busy"]);
  });

  it("waits until ready", async () => {
    const { client, fake, sleeps } = harness({ coldStarts: 1 });
    expect((await client.health()).ready).toBe(false);
    fake.coldStarts = 0;
    expect((await client.waitUntilReady()).ready).toBe(true);
    expect(sleeps).toEqual([]);
  });

  it.each([
    [{ fps: 7 }, /fps/],
    [{ model: "span-03-v1" }, /unknown model/],
  ])("reports server validation errors (%o)", async (extra, match) => {
    const { client } = harness();
    await expect(
      client.createStream(WATCHES, { width: 640, height: 360, ...extra }),
    ).rejects.toThrow(BadRequestError);
    await expect(
      client.createStream(WATCHES, { width: 640, height: 360, ...extra }),
    ).rejects.toThrow(match);
  });

  it("rejects a wrong key", async () => {
    const { client } = harness({}, "wrong");
    await expect(client.models()).rejects.toThrow(AuthenticationError);
  });

  it("retries idempotent requests after network errors", async () => {
    const { client, waits } = harness({ networkErrors: 2 });
    expect((await client.health()).ready).toBe(true);
    expect(waits.map((w) => w.reason)).toEqual(["transport", "transport"]);
  });

  it("never resends a frame after a network error", async () => {
    const { client, fake } = harness();
    const info = await client.createStream(WATCHES, { width: 640, height: 360 });
    fake.networkErrors = 1;
    await expect(client.sendFrame(info.stream_id, 0, JPEG)).rejects.toThrow(TransportError);
    expect(fake.frameBodies).toHaveLength(0);
    expect(fake.networkErrors).toBe(0);
  });

  it("explains a Cloudflare Access login page", async () => {
    const html = new Response("<html>login</html>", { status: 200 });
    Object.defineProperty(html, "url", {
      value: "https://respan.cloudflareaccess.com/cdn-cgi/access/login/x",
    });
    const client = new Span03({ apiKey: API_KEY, fetch: async () => html });
    await expect(client.health()).rejects.toThrow(/Cloudflare Access/);
    const plain = new Span03({
      apiKey: API_KEY,
      fetch: async () => new Response("<html>oops</html>", { status: 200 }),
    });
    await expect(plain.health()).rejects.toThrow(/expected a JSON response/);
  });

  it("stops on abort", async () => {
    const { fake } = harness({ coldStarts: 5 });
    const controller = new AbortController();
    const client = new Span03({
      apiKey: API_KEY,
      baseUrl: BASE_URL,
      fetch: fake.fetch,
      onWait: () => controller.abort(),
    });
    await expect(client.models({ signal: controller.signal })).rejects.toThrow(/abort/i);
    expect(fake.coldStarts).toBe(4);
  });
});
