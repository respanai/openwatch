import { afterEach, expect, it, vi } from "vitest";
import { OpenWatch, Question } from "../../src/index.js";
import { mjpeg } from "@respan/respan/dist/span03/internal/input.js";
import { JPEG } from "../fakes/images.js";

const client = new OpenWatch({
  baseUrl: "https://gateway.example",
  apiKey: "gateway-secret",
  maxHttpRetries: 1,
});
const questions = [{ id: "count", text: "How many?", type: "count" as const }];
const file = new Blob(["video"]);
afterEach(() => vi.unstubAllGlobals());

it("assigns the lowest unused IDs and sends only wire questions without mutating inputs", async () => {
  const input = [
    "Anyone?",
    Question.count("How many?"),
    Question.points("Where?"),
    Question.boxes("Which area?", { id: "q1", heatmap: true }),
    Question.choice("Color?", ["blue", "green"]),
    Question.moment("The door opens", { id: "arrival" }),
    Question.yesNo("Open?", { id: "q3" }),
    ...questions,
  ] as const;
  const original = structuredClone(input);
  const request = vi.fn((_url: string) => new Response('{"type":"ended"}\n'));
  vi.stubGlobal("fetch", request);
  await client.watch(file, input, { fps: 4, res: 320 }).next();
  await client.watch(file, { questions: input, fps: 4, res: 320 }).next();
  expect(input).toEqual(original);
  expect(request).toHaveBeenCalledTimes(2);
  for (const [url] of request.mock.calls) {
    const params = new URL(url).searchParams;
    expect(params.get("fps")).toBe("4");
    expect(params.get("res")).toBe("320");
    expect(JSON.parse(params.get("questions")!)).toEqual([
      { id: "q2", text: "Anyone?", type: "yes_no" },
      { id: "q4", text: "How many?", type: "count" },
      { id: "q5", text: "Where?", type: { points: { heatmap: false } } },
      { id: "q1", text: "Which area?", type: { boxes: { heatmap: true } } },
      { id: "q6", text: "Color?", type: { choice: ["blue", "green"] } },
      { id: "arrival", text: "The door opens", type: "moment" },
      { id: "q3", text: "Open?", type: "yes_no" },
      ...questions,
    ]);
  }
});

it("rejects invalid shorthand before I/O and keeps raw stream creation strict", async () => {
  const request = vi.fn();
  vi.stubGlobal("fetch", request);
  for (const input of [
    "  ",
    Question.count(""),
    Question.count("How many?", { id: " " }),
    [Question.yesNo("Open?", { id: "count" }), ...questions],
    Question.choice("Color?", ["blue", "blue"]),
    Question.choice("Color?", ["blue"]),
    Question.choice("Color?", ["blue", " "]),
  ]) {
    await expect(client.watch(file, input).next()).rejects.toMatchObject({
      code: "invalid_config",
    });
  }
  await expect(
    client.createStream({ questions: [{ text: "Open?", type: "yes_no" } as Question] }),
  ).rejects.toMatchObject({ code: "invalid_config" });
  expect(request).not.toHaveBeenCalled();
});

it("validates questions before opening a source", async () => {
  const request = vi.fn();
  vi.stubGlobal("fetch", request);
  await expect(
    client.watch("https://camera.example/movie", { questions: [] }).next(),
  ).rejects.toMatchObject({ code: "invalid_config" });
  expect(request).not.toHaveBeenCalled();
});

it("does not follow gateway redirects or send gateway credentials to a source", async () => {
  const request = vi.fn((url: string, init: RequestInit) => {
    if (url === "https://camera.example/movie") {
      expect(init.credentials).toBe("omit");
      expect(init.redirect).toBe("error");
      expect(new Headers(init.headers).has("authorization")).toBe(false);
      return new Response(file, { headers: { "content-length": String(file.size) } });
    }
    expect(url.startsWith("https://gateway.example/v1/streams/videos?")).toBe(true);
    expect(init.redirect).toBe("manual");
    return Response.redirect("https://other.example/", 307);
  });
  vi.stubGlobal("fetch", request);
  await expect(
    client.watch("https://camera.example/movie", { questions }).next(),
  ).rejects.toMatchObject({ status: 307 });
  expect(request).toHaveBeenCalledTimes(2);
});

it("stops a pending video upload on abort", async () => {
  let ready!: () => void;
  const started = new Promise<void>((resolve) => {
    ready = resolve;
  });
  const controller = new AbortController();
  vi.stubGlobal(
    "fetch",
    (_url: string, init: RequestInit) =>
      new Promise((_resolve, reject) => {
        init.signal!.addEventListener("abort", () => reject(init.signal!.reason));
        ready();
      }),
  );
  const read = client.watch(file, { questions, signal: controller.signal }).next();
  await started;
  controller.abort();
  await expect(read).rejects.toMatchObject({ name: "AbortError" });
});

it("cancels the streaming response immediately when the reader stops", async () => {
  const cancel = vi.fn();
  vi.stubGlobal(
    "fetch",
    () =>
      new Response(
        new ReadableStream({
          start(controller) {
            controller.enqueue(
              new TextEncoder().encode('{"type":"result","seq":0,"video_ms":333,"answers":[]}\n'),
            );
          },
          cancel,
        }),
      ),
  );
  const rows = client.watch(file, { questions });
  expect((await rows.next()).value.t).toBe(0.333);
  await rows.return(undefined);
  expect(cancel).toHaveBeenCalledOnce();
});

it("retries only a failed multipart part and reports a failed job", async () => {
  let puts = 0;
  const calls: string[] = [];
  vi.stubGlobal("fetch", (url: string, init: RequestInit) => {
    const path = new URL(url).pathname;
    calls.push(path);
    switch (path) {
      case "/v1/streams/videos":
        return new Response(null, { status: 413 });
      case "/v1/streams/videos/uploads":
        return Response.json({ id: "job", min_part_bytes: 5242880, max_parts: 10000 });
      case "/v1/streams/videos/uploads/job/parts/1":
        expect(init.body).toBeInstanceOf(Blob);
        if (++puts === 1) return Response.json({ error: "part_failed" }, { status: 400 });
        return Response.json({ part: 1 });
      case "/v1/streams/videos/uploads/job:complete":
        return Response.json({ id: "job", status: "processing" });
      case "/v1/streams/videos/job":
        return Response.json({ status: "failed", error: "transcode error" });
      default:
        throw new Error("unexpected request");
    }
  });
  await expect(client.watch(file, { questions }).next()).rejects.toMatchObject({
    code: "video_failed",
  });
  expect(puts).toBe(2);
  expect(calls).toHaveLength(6);
});

it("rejects encrypted HLS before opening a gateway stream", async () => {
  const request = vi.fn(
    () => new Response('#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI="key"\nfirst.ts\n'),
  );
  vi.stubGlobal("fetch", request);
  await expect(
    client.watch("https://camera.example/feed.m3u8", { questions }).next(),
  ).rejects.toMatchObject({ code: "unsupported_source" });
  expect(request).toHaveBeenCalledOnce();
});

it("splits multipart boundaries across arbitrary network chunks", async () => {
  const data = await new Blob([
    "--b\r\nContent-Type: image/jpeg\r\n\r\n",
    JPEG,
    "\r\n--b--\r\n",
  ]).arrayBuffer();
  const response = new Response(
    new ReadableStream({
      start(c) {
        for (const b of new Uint8Array(data)) c.enqueue(Uint8Array.of(b));
        c.close();
      },
    }),
  );
  const frames = mjpeg(response, 'multipart/x-mixed-replace; boundary="b"');
  expect((await frames.next()).value).toEqual(JPEG);
  expect((await frames.next()).done).toBe(true);
});

it("derives missing video timestamps from sequence and configured frame rate", async () => {
  vi.stubGlobal(
    "fetch",
    () =>
      new Response(
        [0, 1, 2, 3].map((seq) => JSON.stringify({ type: "result", seq, answers: [] })).join("\n") +
          '\n{"type":"ended"}\n',
      ),
  );
  const rows = client.watch(file, { questions, fps: 4 });
  for (const t of [0, 0.25, 0.5, 0.75]) expect((await rows.next()).value.t).toBe(t);
  expect((await rows.next()).done).toBe(true);
});

it("rejects a relay ending before the source is exhausted", async () => {
  const cleanup = vi.fn();
  vi.stubGlobal("fetch", (url: string, init: RequestInit) => {
    if (init.method === "DELETE") {
      cleanup();
      return new Response(null, { status: 204 });
    }
    if (url.startsWith("https://gateway.example/"))
      return Response.json({ id: "camera", token: "test", ws_url: "wss://gateway.example/ws" });
    return new Response(new Uint8Array(188).fill(0x47), {
      headers: { "content-type": "video/mp2t" },
    });
  });
  vi.stubGlobal(
    "WebSocket",
    class extends EventTarget {
      constructor() {
        super();
        queueMicrotask(() =>
          this.dispatchEvent(
            new MessageEvent("message", {
              data: '{"type":"ack","seq":0,"encoding":"mpegts","input_next":0}',
            }),
          ),
        );
      }
      send() {
        this.dispatchEvent(new MessageEvent("message", { data: '{"type":"ended"}' }));
      }
      close() {}
    },
  );
  await expect(
    client.watch("https://camera.example/live.ts", { questions }).next(),
  ).rejects.toThrow("before source EOF");
  expect(cleanup).toHaveBeenCalledOnce();
});

it("skips a numbered drop while keeping the next video timestamp", async () => {
  vi.stubGlobal(
    "fetch",
    () =>
      new Response(`{"type":"result","seq":0,"answers":[]}
{"type":"dropped","seq":1,"count":1,"reason":"backpressure"}
{"type":"result","seq":2,"answers":[]}
{"type":"ended"}
`),
  );
  const results = [];
  for await (const row of client.watch(file, { questions, fps: 5 })) results.push([row.seq, row.t]);
  expect(results).toEqual([
    [0, 0],
    [2, 0.4],
  ]);
});
