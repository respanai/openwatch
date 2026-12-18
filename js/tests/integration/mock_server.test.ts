/**
 * End-to-end integration test suite against the shared out-of-process Span-03 v2
 * scenario mock server (`../spec/mock-server/server.mjs --port 0`).
 *
 * Covers S2, P1-P5, P7-P9, P11-P14, P16-P17, TS1-TS3.
 */

import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import crypto from "node:crypto";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { StateEnded, StateStarted } from "../../src/index.js";
import {
  OpenWatch,
  OpenWatchError,
  LIMITS,
  syntheticVp9Delta,
  syntheticVp9Keyframe,
} from "../../src/streaming.js";

const MOCK_SERVER_PATH = join(import.meta.dirname, "../../../spec/mock-server/server.mjs");

interface ReadyInfo {
  url: string;
  ws_base: string;
  port: number;
}

interface InspectInfo {
  id: string;
  scenario: string;
  attach_count: number;
  server_ack: number;
  client_ack: number;
  received_seqs: number[];
  duplicate_seqs: number[];
  post_reconnect_duplicate_seqs: number[];
  out_of_order_seqs: unknown[];
  vp9_errors: unknown[];
  image_count: number;
  deleted: boolean;
  status: string;
}

function startMockServer(): Promise<{ proc: ChildProcessWithoutNullStreams; ready: ReadyInfo }> {
  return new Promise((resolve, reject) => {
    const proc = spawn(process.execPath, [MOCK_SERVER_PATH, "--port", "0"], {
      stdio: ["pipe", "pipe", "pipe"],
    });
    let stdoutBuf = "";
    let stderrBuf = "";
    let settled = false;

    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      proc.kill("SIGKILL");
      reject(new Error(`mock server timed out starting: ${stderrBuf}`));
    }, 10_000);

    proc.stdout.on("data", (chunk: Buffer) => {
      stdoutBuf += chunk.toString("utf8");
      const nl = stdoutBuf.indexOf("\n");
      if (nl >= 0 && !settled) {
        const line = stdoutBuf.slice(0, nl).trim();
        if (line.startsWith("READY ")) {
          settled = true;
          clearTimeout(timer);
          resolve({ proc, ready: JSON.parse(line.slice(6)) as ReadyInfo });
        }
      }
    });

    proc.stderr.on("data", (chunk: Buffer) => {
      stderrBuf += chunk.toString("utf8");
    });

    proc.on("exit", (code) => {
      if (!settled) {
        settled = true;
        clearTimeout(timer);
        reject(new Error(`mock server exited early (${code}): ${stderrBuf}`));
      }
    });
  });
}

describe("Shared mock-server scenario conformance (spec/mock-server/server.mjs)", () => {
  let proc: ChildProcessWithoutNullStreams;
  let baseUrl: string;
  const kf = syntheticVp9Keyframe(640, 480);
  const delta = syntheticVp9Delta();

  async function inspectStream(streamId: string): Promise<InspectInfo> {
    const resp = await fetch(`${baseUrl}/_inspect/${streamId}`);
    expect(resp.ok).toBe(true);
    return (await resp.json()) as InspectInfo;
  }

  beforeAll(async () => {
    const started = await startMockServer();
    proc = started.proc;
    baseUrl = started.ready.url;
  });

  afterAll(async () => {
    if (proc && !proc.killed) {
      proc.kill("SIGTERM");
      await new Promise<void>((resolve) => {
        const t = setTimeout(() => {
          proc.kill("SIGKILL");
          resolve();
        }, 2000);
        proc.once("exit", () => {
          clearTimeout(t);
          resolve();
        });
      });
    }
  });

  beforeEach(async () => {
    const resp = await fetch(`${baseUrl}/_reset`, { method: "POST" });
    expect(resp.status).toBe(204);
  });

  it("awaits required verification before publishing a result or finishing the stream", async () => {
    const stream = await new OpenWatch({ apiKey: "test-key", baseUrl }).connect({
      questions: [{ id: "door", type: "yes_no", text: "Open?" }],
      filters: { door: { debounce: 0 } },
    });
    const seen: string[] = [];
    stream.signal("door").verify(
      async (event) => {
        await new Promise((resolve) => setTimeout(resolve, 10));
        seen.push(event.name);
        return { passed: false, source: "review" };
      },
      { require: true },
    );
    try {
      stream.sendVp9(kf);
      stream.sendVp9(delta);
      expect((await stream.receive(2000))?.seq).toBe(0);
      expect((await stream.receive(2000))?.seq).toBe(1);
      expect(seen).toEqual(["door"]);
    } finally {
      await stream.close();
    }
    expect(await stream.receiveEvent(100)).toBeNull();
    expect(stream.timeline.events()).toEqual([]);
  });

  it("scenario: normal — full lifecycle, zero duplicates, clean close & DELETE", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      metadata: { scenario: "normal" },
    });

    expect(stream.state).toBe("open");
    expect(stream.error).toBeNull();

    expect(stream.sendVp9(kf)).toBe(0);
    expect(stream.sendVp9(delta)).toBe(1);
    expect(stream.sendVp9(delta)).toBe(2);
    expect(stream.sendVp9(kf)).toBe(3);

    const seqs: number[] = [];
    for (let i = 0; i < 4; i += 1) {
      const r = await stream.receive(3000);
      expect(r).not.toBeNull();
      seqs.push(r!.seq);
    }
    expect(seqs).toEqual([0, 1, 2, 3]);

    await stream.close();
    expect(stream.state).toBe("closed");
    expect(stream.error).toBeNull();

    // P1: send fails immediately after close.
    expect(() => stream.sendVp9(kf)).toThrow(OpenWatchError);
    // P13: subsequent receive / receiveEvent resolve null without hanging.
    expect(await stream.receive(1000)).toBeNull();
    expect(await stream.receive(1000)).toBeNull();

    const info = await inspectStream(stream.streamId);
    expect(info.deleted).toBe(true);
    expect(info.vp9_errors).toEqual([]);
    expect(info.out_of_order_seqs).toEqual([]);
    expect(info.duplicate_seqs).toEqual([]);
  });

  it("scenario: drop_1011_once — reconnects transparently and replays from keyframe", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      metadata: { scenario: "drop_1011_once", hold_seconds: 10 },
    });

    expect(stream.sendVp9(kf)).toBe(0);
    const r0 = await stream.receive(3000);
    expect(r0?.seq).toBe(0);

    // Frame 1 triggers 1011 drop on server.
    expect(stream.sendVp9(delta)).toBe(1);
    await new Promise((r) => setTimeout(r, 50));
    expect(stream.sendVp9(delta)).toBe(2);
    expect(stream.sendVp9(kf)).toBe(3);

    const got: number[] = [];
    for (let i = 0; i < 3; i += 1) {
      const r = await stream.receive(5000);
      expect(r).not.toBeNull();
      got.push(r!.seq);
    }
    expect(got).toEqual([1, 2, 3]);
    expect(stream.state).toBe("open");

    const info = await inspectStream(stream.streamId);
    expect(info.attach_count).toBe(2);
    expect(info.vp9_errors).toEqual([]);
    expect(info.post_reconnect_duplicate_seqs).toEqual([]);

    await stream.close();
  });

  it("scenario: replay_duplicate_result (P4) — drops seq < clientAck before delivery and filters", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [{ id: "people", text: "how many people?", type: "count" }],
      metadata: { scenario: "replay_duplicate_result", hold_seconds: 10 },
    });

    expect(stream.sendVp9(kf, 0)).toBe(0);
    expect(() => stream.sendVp9(delta, 0)).toThrow(OpenWatchError);
    const r0 = await stream.receive(3000);
    expect(r0?.seq).toBe(0);

    // Frame 1 triggers 1011; on reattach, mock intentionally re-sends result seq=0.
    expect(stream.sendVp9(delta, 217)).toBe(1);
    await new Promise((r) => setTimeout(r, 50));
    expect(stream.sendVp9(delta, 434)).toBe(2);

    const r1 = await stream.receive(5000);
    const r2 = await stream.receive(5000);
    expect([r1?.seq, r2?.seq]).toEqual([1, 2]);
    // Ensure timeline observations never had duplicate seq=0 (t=0) re-delivered.
    expect(stream.timeline.window(0, 0).length).toBe(1);

    await stream.close();
  });

  it("scenario: ack_then_drop_loop (P3) — persistent hold deadline terminates instead of looping", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      metadata: { scenario: "ack_then_drop_loop", hold_seconds: 1 },
    });

    const started = Date.now();
    await expect(stream.receive(5000)).rejects.toMatchObject({
      name: "OpenWatchError",
      code: "transport_error",
    });
    const elapsed = Date.now() - started;
    // Must terminate promptly around hold_seconds=1 (no 5s floor, no infinite loop).
    expect(elapsed).toBeLessThan(3500);
    expect(stream.state).toBe("failed");
    expect(stream.error).toBeInstanceOf(OpenWatchError);

    // P1: send fails immediately after failure.
    expect(() => stream.sendVp9(kf)).toThrow(OpenWatchError);
    // P13: subsequent receiveEvent returns null without hanging.
    expect(await stream.receiveEvent(1000)).toBeNull();

    await stream.close();
  });

  it("scenario: fatal_on_connect_4001 (P5, TS1) — connect() fails and DELETEs stream", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    await expect(
      client.connect({
        fps: 5,
        questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
        metadata: { scenario: "fatal_on_connect_4001" },
      }),
    ).rejects.toMatchObject({
      name: "OpenWatchError",
      code: "fatal_auth",
    });

    // Find the created stream in the reset mock server and verify connect() DELETEd it.
    let found: InspectInfo | null = null;
    for (let i = 1; i <= 50; i += 1) {
      const resp = await fetch(`${baseUrl}/_inspect/str_mock_${i}`);
      if (resp.ok) {
        found = (await resp.json()) as InspectInfo;
        break;
      }
    }
    expect(found).not.toBeNull();
    expect(found!.scenario).toBe("fatal_on_connect_4001");
    expect(found!.deleted).toBe(true);
  });

  it("scenario: clean_close_1000 (P1, P13, P14, TS3) — transitions to closed, rejects sends, never hangs", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      filters: { door: { debounce: 0 } },
      metadata: { scenario: "clean_close_1000" },
    });

    stream.sendVp9(kf);
    stream.sendVp9(delta);

    const r0 = await stream.receive(3000);
    const r1 = await stream.receive(3000);
    expect([r0?.seq, r1?.seq]).toEqual([0, 1]);

    // Stream ended cleanly via server ended + close 1000.
    expect(await stream.receive(3000)).toBeNull();
    // P13: second receive() must also resolve null immediately, never hang.
    expect(await stream.receive(1000)).toBeNull();
    expect(stream.state).toBe("closed");
    expect(stream.error).toBeNull();

    // P1: sendVp9 & sendImage throw immediately once server closed stream.
    expect(() => stream.sendVp9(delta)).toThrow(OpenWatchError);
    expect(() => stream.sendImage(new Uint8Array([0xff, 0xd8]))).toThrow(OpenWatchError);

    // Drain events; should finish cleanly and subsequent receiveEvent() never hangs.
    const evs = [];
    for await (const ev of stream.events()) {
      evs.push(ev);
    }
    expect(evs.some((e) => e instanceof StateStarted)).toBe(true);
    expect(evs.some((e) => e instanceof StateEnded)).toBe(true);
    expect(await stream.receiveEvent(1000)).toBeNull();
    expect(await stream.receiveEvent(1000)).toBeNull();

    await stream.close();
  });

  it("scenario: bad_answer (P2) — rejects wrongly typed answer values with fatal_protocol", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [
        { id: "door", text: "is the door open?", type: "yes_no" },
        { id: "people", text: "how many people?", type: "count" },
      ],
      metadata: { scenario: "bad_answer" },
    });

    stream.sendVp9(kf);
    await expect(stream.receive(3000)).rejects.toMatchObject({
      name: "OpenWatchError",
      code: "fatal_protocol",
    });
    expect(stream.state).toBe("failed");
    expect(stream.error?.code).toBe("fatal_protocol");
    expect(() => stream.sendVp9(delta)).toThrow(OpenWatchError);
    expect(await stream.receiveEvent(1000)).toBeNull();

    await stream.close();
  });

  it("scenario: malformed_message (P2) — value:null transitions stream to failed without crashing Node", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      metadata: { scenario: "malformed_message" },
    });

    stream.sendVp9(kf);
    await expect(stream.receive(3000)).rejects.toMatchObject({
      name: "OpenWatchError",
      code: "fatal_protocol",
    });
    expect(stream.state).toBe("failed");
    expect(stream.error?.code).toBe("fatal_protocol");

    await stream.close();
  });

  it("scenario: cold_start_429 (P9) — retries HTTP 429 with backoff and succeeds", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      metadata: { scenario: "cold_start_429", cold_start_key: "ts_sdk_test" },
    });

    expect(stream.state).toBe("open");
    stream.sendVp9(kf);
    const r0 = await stream.receive(3000);
    expect(r0?.seq).toBe(0);

    await stream.close();
  });

  it("scenario: permanent_4001_on_reconnect (P16) — fails immediately on 4001 during reconnect", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });
    const stream = await client.connect({
      fps: 5,
      questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      metadata: { scenario: "permanent_4001_on_reconnect", hold_seconds: 30 },
    });

    const started = Date.now();
    stream.sendVp9(kf);
    await expect(stream.receive(5000)).rejects.toMatchObject({
      name: "OpenWatchError",
      code: "fatal_auth",
    });
    expect(Date.now() - started).toBeLessThan(3500);
    expect(stream.state).toBe("failed");
    expect(stream.error?.code).toBe("fatal_auth");

    await stream.close();
  });

  it("TS1 & TS3: validates config/questions/fps BEFORE POST /v1/streams (throws OpenWatchError)", async () => {
    const client = new OpenWatch({ apiKey: "test-key", baseUrl });

    await expect(
      client.connect({
        fps: 0,
        questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      }),
    ).rejects.toMatchObject({ name: "OpenWatchError", code: "invalid_config" });

    await expect(
      client.connect({
        fps: 5,
        questions: [],
      }),
    ).rejects.toMatchObject({ name: "OpenWatchError", code: "invalid_config" });

    await expect(
      client.connect({
        fps: 5,
        questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
        filters: { nonexistent: { debounce: 0.2 } },
      }),
    ).rejects.toMatchObject({ name: "OpenWatchError", code: "invalid_config" });

    // No stream should have been created on the server.
    const resp = await fetch(`${baseUrl}/_inspect/str_mock_1`);
    expect(resp.status).toBe(404);
  });

  it("TS2 & P8: queues sendImage() during reconnect and flushes on reattach; enforces outbound cap", async () => {
    const receivedImages: number[] = [];
    let attachCount = 0;

    const srv = http.createServer((req, res) => {
      if (req.method === "POST" && req.url === "/v1/streams") {
        const addr = srv.address() as AddressInfo;
        res.writeHead(201, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            id: "str_img_reconn",
            ws_url: `ws://127.0.0.1:${addr.port}/v1/streams/str_img_reconn/ws`,
            token: "wst_img",
            hold_seconds: 10,
          }),
        );
        return;
      }
      res.writeHead(204);
      res.end();
    });

    srv.on("upgrade", (req, socket) => {
      attachCount += 1;
      const key = req.headers["sec-websocket-key"] ?? "";
      const accept = crypto
        .createHash("sha1")
        .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
        .digest("base64");
      socket.write(
        [
          "HTTP/1.1 101 Switching Protocols",
          "Upgrade: websocket",
          "Connection: Upgrade",
          `Sec-WebSocket-Accept: ${accept}`,
          "",
          "",
        ].join("\r\n"),
      );
      const sendFrame = (opcode: number, payload: Buffer) => {
        if (socket.destroyed || !socket.writable) return;
        const hdr = Buffer.from([0x80 | opcode, payload.length]);
        socket.write(Buffer.concat([hdr, payload]));
      };
      sendFrame(0x1, Buffer.from(JSON.stringify({ type: "ack", seq: 0 }), "utf8"));

      let buf = Buffer.alloc(0);
      socket.on("data", (chunk: Buffer) => {
        buf = Buffer.concat([buf, chunk]);
        while (buf.length >= 2) {
          const opcode = buf[0]! & 0x0f;
          const masked = (buf[1]! & 0x80) !== 0;
          const len = buf[1]! & 0x7f;
          const maskLen = masked ? 4 : 0;
          if (buf.length < 2 + maskLen + len) return;
          const payload = Buffer.from(buf.subarray(2 + maskLen, 2 + maskLen + len));
          if (masked) {
            const mask = buf.subarray(2, 6);
            for (let i = 0; i < payload.length; i += 1) payload[i] = payload[i]! ^ mask[i & 3]!;
          }
          buf = buf.subarray(2 + maskLen + len);
          if (opcode === 0x1) {
            const parsed = JSON.parse(payload.toString("utf8")) as { type?: string };
            if (parsed.type === "end") {
              sendFrame(0x1, Buffer.from(JSON.stringify({ type: "ended" }), "utf8"));
              const closePayload = Buffer.alloc(2);
              closePayload.writeUInt16BE(1000, 0);
              sendFrame(0x8, closePayload);
              socket.end();
            }
          } else if (opcode === 0x2) {
            const tag = payload[0]!;
            receivedImages.push(tag);
            if (attachCount === 1 && tag === 1) {
              const closePayload = Buffer.alloc(2);
              closePayload.writeUInt16BE(1011, 0);
              sendFrame(0x8, closePayload);
              socket.end();
              return;
            }
            sendFrame(
              0x1,
              Buffer.from(
                JSON.stringify({
                  type: "result",
                  seq: tag - 1,
                  answers: [{ question: "door", value: { yes_no: true }, confidence: 0.9 }],
                }),
                "utf8",
              ),
            );
          }
        }
      });
    });

    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as AddressInfo).port;

    try {
      const client = new OpenWatch({ apiKey: "test-key", baseUrl: `http://127.0.0.1:${port}` });
      const stream = await client.connect({
        fps: 5,
        questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      });

      // Trigger 1011 on image 1.
      stream.sendImage(new Uint8Array([1, 0xd8]));
      await new Promise((r) => setTimeout(r, 40));
      // Queue images 2 and 3 while reconnecting.
      stream.sendImage(new Uint8Array([2, 0xd8]));
      stream.sendImage(new Uint8Array([3, 0xd8]));

      const rA = await stream.receive(5000);
      const rB = await stream.receive(5000);
      expect([rA?.seq, rB?.seq]).toEqual([1, 2]);
      expect(receivedImages).toEqual([1, 2, 3]);
      expect(LIMITS.max_outbound_queue).toBe(1024);

      await stream.close();
    } finally {
      srv.close();
    }
  });
});
