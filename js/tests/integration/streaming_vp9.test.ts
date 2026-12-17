import crypto from "node:crypto";
import http from "node:http";
import type { AddressInfo } from "node:net";
import type { Duplex } from "node:stream";
import { describe, expect, it } from "vitest";
import { StateStarted } from "../../src/index.js";
import {
  OpenWatch,
  OpenWatchError,
  Vp9ReplayBuffer,
  decodeFrame,
  encodeFrame,
  parseVp9Header,
  syntheticVp9Delta,
  syntheticVp9Keyframe,
} from "../../src/streaming.js";

function sendWsFrame(socket: Duplex, opcode: number, payload: string | Buffer) {
  if (socket.destroyed || !socket.writable) return;
  const buf = typeof payload === "string" ? Buffer.from(payload, "utf8") : payload;
  const header =
    buf.length < 126
      ? Buffer.from([0x80 | opcode, buf.length])
      : Buffer.from([0x80 | opcode, 126, (buf.length >> 8) & 0xff, buf.length & 0xff]);
  socket.write(Buffer.concat([header, buf]));
}

function sendWsClose(socket: Duplex, code: number, reason = "") {
  if (socket.destroyed || !socket.writable) return;
  const reasonBuf = Buffer.from(reason, "utf8");
  const payload = Buffer.alloc(2 + reasonBuf.length);
  payload.writeUInt16BE(code, 0);
  reasonBuf.copy(payload, 2);
  sendWsFrame(socket, 0x8, payload);
  socket.end();
}

function attachWsReader(socket: Duplex, onMessage: (msg: string | Buffer) => void) {
  let buf = Buffer.alloc(0);
  socket.on("data", (chunk: Buffer) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const opcode = buf[0]! & 0x0f;
      const masked = (buf[1]! & 0x80) !== 0;
      let len = buf[1]! & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (buf.length < 4) return;
        len = buf.readUInt16BE(2);
        offset = 4;
      }
      const maskLen = masked ? 4 : 0;
      if (buf.length < offset + maskLen + len) return;
      const mask = masked ? buf.subarray(offset, offset + 4) : null;
      const payload = Buffer.from(buf.subarray(offset + maskLen, offset + maskLen + len));
      buf = buf.subarray(offset + maskLen + len);
      if (mask) {
        for (let i = 0; i < payload.length; i += 1) payload[i] = payload[i]! ^ mask[i & 3]!;
      }
      if (opcode === 0x1 || opcode === 0x2) {
        onMessage(opcode === 0x1 ? payload.toString("utf8") : payload);
      }
    }
  });
}

describe("Span-03 v2 VP9 framing, filters/events, and ingress image mode", () => {
  it("parses VP9 keyframes and delta frames and round-trips v2 framing", () => {
    const kf = syntheticVp9Keyframe(1280, 720);
    const info = parseVp9Header(kf);
    expect(info.isKeyframe).toBe(true);
    expect(info.width).toBe(1280);
    expect(info.height).toBe(720);

    const delta = syntheticVp9Delta();
    const dInfo = parseVp9Header(delta);
    expect(dInfo.isKeyframe).toBe(false);

    const wire = encodeFrame(42, kf);
    const decoded = decodeFrame(wire);
    expect(decoded.seq).toBe(42);
    expect(Array.from(decoded.vp9)).toEqual(Array.from(kf));
  });

  it("enforces keyframe-first and keyframe-aligned replay trimming", () => {
    const kf = syntheticVp9Keyframe(640, 360);
    const delta = syntheticVp9Delta();
    const buf = new Vp9ReplayBuffer();

    expect(() => buf.push(delta)).toThrow(OpenWatchError);

    expect(buf.push(kf)).toBe(0);
    expect(buf.push(delta)).toBe(1);
    expect(buf.push(delta)).toBe(2);
    expect(buf.push(kf)).toBe(3);
    expect(buf.push(delta)).toBe(4);

    expect(buf.framesFrom(2).map((f) => f.seq)).toEqual([0, 1, 2, 3, 4]);

    buf.applyServerAck(3);
    expect(buf.length).toBe(2);
    expect(buf.framesFrom(4).map((f) => f.seq)).toEqual([3, 4]);
  });

  it("rejects corrupted VP9 marker and truncated payloads", () => {
    expect(() => parseVp9Header(new Uint8Array([]))).toThrow(OpenWatchError);
    expect(() => parseVp9Header(new Uint8Array([0x00, 0x00]))).toThrow(OpenWatchError);
    expect(() => decodeFrame(new Uint8Array([0, 0, 0, 1]))).toThrow(OpenWatchError);
  });

  it("runs Stream with client-side filters, events, values, timeline, and sendImage()", async () => {
    const receivedBinary: Buffer[] = [];
    let seqCounter = 0;

    const srv = http.createServer((req, res) => {
      if (req.method === "POST" && req.url === "/v1/streams") {
        const addr = srv.address() as AddressInfo;
        res.writeHead(201, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            id: "str_ts_v2_1",
            ws_url: `ws://127.0.0.1:${addr.port}/v1/streams/str_ts_v2_1/ws`,
            token: "wst_ts_1",
            hold_seconds: 30,
          }),
        );
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end("{}");
    });

    srv.on("upgrade", (req, socket) => {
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
      sendWsFrame(socket, 0x1, JSON.stringify({ type: "ack", seq: 0 }));
      attachWsReader(socket, (msg) => {
        if (typeof msg === "string") {
          const parsed = JSON.parse(msg) as { type?: string };
          if (parsed.type === "end") {
            sendWsFrame(socket, 0x1, JSON.stringify({ type: "ended", reason: "client_ended" }));
            sendWsClose(socket, 1000, "ended");
          }
          return;
        }
        if (Buffer.isBuffer(msg)) {
          receivedBinary.push(msg);
          const seq = seqCounter;
          seqCounter += 1;
          sendWsFrame(
            socket,
            0x1,
            JSON.stringify({
              type: "result",
              seq,
              answers: [
                {
                  question: "door",
                  value: { yes_no: seq >= 1 },
                  confidence: 0.94,
                  heatmap: null,
                },
              ],
              latency_ms: 8.5,
            }),
          );
        }
      });
    });

    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as AddressInfo).port;

    try {
      const client = new OpenWatch({ apiKey: "test-key", baseUrl: `http://127.0.0.1:${port}` });
      const stream = await client.connect({
        fps: 5,
        res: 640,
        questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
        filters: { door: { debounce: 0.2 } },
      });

      // Push raw JPEG bytes via sendImage() (e.g. targeting span-ingress) — must NOT fail VP9 check!
      const fakeJpeg = new Uint8Array([0xff, 0xd8, 0xff, 0xd9]);
      expect(stream.sendImage(fakeJpeg)).toBe(0);
      await new Promise((resolve) => setTimeout(resolve, 210));
      expect(stream.sendImage(fakeJpeg)).toBe(1);
      await new Promise((resolve) => setTimeout(resolve, 210));
      expect(stream.sendImage(fakeJpeg)).toBe(2);

      const r0 = await stream.receive(3000);
      const r1 = await stream.receive(3000);
      const r2 = await stream.receive(3000);
      expect([r0?.seq, r1?.seq, r2?.seq]).toEqual([0, 1, 2]);

      const ev = await stream.receiveEvent(2000);
      expect(ev).toBeInstanceOf(StateStarted);
      expect(stream.values.door).toBe(true);
      expect(stream.timeline.toText()).toContain("door");
      expect(receivedBinary.length).toBe(3);
      expect(receivedBinary[0]![0]).toBe(0xff);
      expect(receivedBinary[0]![1]).toBe(0xd8);

      await stream.close();
    } finally {
      srv.close();
    }
  });

  it("H4: reconnects on 1011 and replays frames queued during reconnect without duplicates", async () => {
    const receivedSeqs: number[] = [];
    let droppedOnce = false;

    const srv = http.createServer((req, res) => {
      if (req.method === "POST" && req.url === "/v1/streams") {
        const addr = srv.address() as AddressInfo;
        res.writeHead(201, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            id: "str_ts_h4",
            ws_url: `ws://127.0.0.1:${addr.port}/v1/streams/str_ts_h4/ws`,
            token: "wst_h4",
            hold_seconds: 15,
          }),
        );
        return;
      }
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end("{}");
    });

    srv.on("upgrade", (req, socket) => {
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
      const url = new URL(req.url ?? "/", "http://127.0.0.1");
      const clientAck = Number(url.searchParams.get("ack") ?? "0");
      sendWsFrame(socket, 0x1, JSON.stringify({ type: "ack", seq: 0 }));
      attachWsReader(socket, (msg) => {
        if (typeof msg === "string") {
          const parsed = JSON.parse(msg) as { type?: string };
          if (parsed.type === "end") {
            sendWsFrame(socket, 0x1, JSON.stringify({ type: "ended", reason: "client_ended" }));
            sendWsClose(socket, 1000, "ended");
          }
          return;
        }
        if (!Buffer.isBuffer(msg)) return;
        const { seq } = decodeFrame(new Uint8Array(msg));
        receivedSeqs.push(seq);
        if (seq === 1 && !droppedOnce) {
          droppedOnce = true;
          sendWsClose(socket, 1011, "simulated GPU failover");
          return;
        }
        if (seq < clientAck) return;
        sendWsFrame(
          socket,
          0x1,
          JSON.stringify({
            type: "result",
            seq,
            answers: [{ question: "door", value: { yes_no: true }, confidence: 0.9 }],
            latency_ms: 5,
          }),
        );
      });
    });

    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as AddressInfo).port;

    try {
      const client = new OpenWatch({ apiKey: "test-key", baseUrl: `http://127.0.0.1:${port}` });
      const stream = await client.connect({
        fps: 5,
        res: 640,
        questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      });

      const kf = syntheticVp9Keyframe(640, 480);
      const delta = syntheticVp9Delta();

      expect(stream.sendVp9(kf)).toBe(0);
      const r0 = await stream.receive(3000);
      expect(r0?.seq).toBe(0);

      // Trigger 1011 disconnect at seq=1, then queue seq=2 and seq=3 while reconnecting.
      expect(stream.sendVp9(delta)).toBe(1);
      await new Promise((r) => setTimeout(r, 30));
      expect(stream.sendVp9(delta)).toBe(2);
      expect(stream.sendVp9(delta)).toBe(3);

      const got: number[] = [];
      for (let i = 0; i < 3; i += 1) {
        const res = await stream.receive(5000);
        expect(res).not.toBeNull();
        got.push(res!.seq);
      }
      expect(got).toEqual([1, 2, 3]);
      expect(receivedSeqs.filter((s) => s === 2).length).toBe(1);
      expect(receivedSeqs.filter((s) => s === 3).length).toBe(1);

      await stream.close();
    } finally {
      srv.close();
    }
  });

  it("H5: fails fast on permanent close codes (4001 and 4004) during reconnect", async () => {
    for (const [fatalCode, expectedAction] of [
      [4001, "fatal_auth"],
      [4004, "fatal_not_found"],
    ] as const) {
      let connCount = 0;

      const srv = http.createServer((req, res) => {
        if (req.method === "POST" && req.url === "/v1/streams") {
          const addr = srv.address() as AddressInfo;
          res.writeHead(201, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify({
              id: `str_ts_h5_${fatalCode}`,
              ws_url: `ws://127.0.0.1:${addr.port}/v1/streams/str_ts_h5_${fatalCode}/ws`,
              token: "wst_h5",
              hold_seconds: 30,
            }),
          );
          return;
        }
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end("{}");
      });

      srv.on("upgrade", (req, socket) => {
        connCount += 1;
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
        if (connCount > 1) {
          sendWsClose(socket, fatalCode, `permanent ${fatalCode}`);
          return;
        }
        sendWsFrame(socket, 0x1, JSON.stringify({ type: "ack", seq: 0 }));
        attachWsReader(socket, (msg) => {
          if (Buffer.isBuffer(msg)) {
            sendWsClose(socket, 1011, "trigger reconnect");
          }
        });
      });

      await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
      const port = (srv.address() as AddressInfo).port;

      try {
        const client = new OpenWatch({ apiKey: "test-key", baseUrl: `http://127.0.0.1:${port}` });
        const stream = await client.connect({
          fps: 5,
          res: 640,
          questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
        });

        stream.sendVp9(syntheticVp9Keyframe(640, 480));
        const started = Date.now();
        await expect(stream.receive(5000)).rejects.toMatchObject({
          name: "OpenWatchError",
          code: expectedAction,
        });
        // Must fail fast (well under hold_seconds=30s) and only reconnect once.
        expect(Date.now() - started).toBeLessThan(4000);
        expect(connCount).toBe(2);

        await stream.close();
      } finally {
        srv.close();
      }
    }
  });

  it("N3 & N12: POST /v1/streams sends Idempotency-Key, retries only 429/503; DELETE best-effort never retries", async () => {
    const postKeys: Array<string | undefined> = [];
    let postStatuses: number[] = [429, 503, 201];
    let deleteCount = 0;

    const srv = http.createServer((req, res) => {
      if (req.method === "POST" && req.url === "/v1/streams") {
        const idx = postKeys.length;
        const rawKey = req.headers["idempotency-key"];
        postKeys.push(typeof rawKey === "string" ? rawKey : undefined);
        const status = postStatuses[idx] ?? 201;
        if (status === 201) {
          res.writeHead(201, { "Content-Type": "application/json" });
          res.end(
            JSON.stringify({
              id: `str_n3_${idx}`,
              ws_url: "ws://127.0.0.1:1/ws",
              token: "tok",
              hold_seconds: 5,
            }),
          );
          return;
        }
        res.writeHead(status, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "temporary" }));
        return;
      }
      if (req.method === "DELETE") {
        deleteCount += 1;
        res.writeHead(500, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "internal" }));
        return;
      }
      res.writeHead(404);
      res.end();
    });

    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as AddressInfo).port;

    try {
      const client = new OpenWatch({
        apiKey: "test-key",
        baseUrl: `http://127.0.0.1:${port}`,
        maxHttpRetries: 3,
      });
      const cfg = {
        fps: 5,
        questions: [{ id: "door", text: "is the door open?", type: "yes_no" as const }],
      };

      const created = await client.createStream(cfg);
      expect(created.id).toBe("str_n3_2");
      expect(postKeys.length).toBe(3);
      expect(postKeys[0]).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i,
      );
      expect(new Set(postKeys).size).toBe(1);

      // 500, 502, 504 must NOT be retried on POST /v1/streams.
      for (const status of [500, 502, 504]) {
        postKeys.length = 0;
        postStatuses = [status, 201];
        await expect(client.createStream(cfg)).rejects.toMatchObject({
          name: "OpenWatchError",
          status,
        });
        expect(postKeys.length).toBe(1);
      }

      // N12: deleteStreamBestEffort makes only a single attempt on 500.
      deleteCount = 0;
      await expect(client.deleteStreamBestEffort("str_n3_2")).rejects.toBeInstanceOf(
        OpenWatchError,
      );
      expect(deleteCount).toBe(1);
    } finally {
      srv.close();
    }
  });

  it("N19: keeps AbortController active across body read and enforces answer schema + default confidence 0.0", async () => {
    // Part 1: stalled HTTP response body times out cleanly.
    const stallSrv = http.createServer((_req, res) => {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.write("{");
      // Intentionally never call res.end() so headers resolve immediately but body stalls.
    });
    await new Promise<void>((r) => stallSrv.listen(0, "127.0.0.1", r));
    const stallPort = (stallSrv.address() as AddressInfo).port;
    try {
      const client = new OpenWatch({
        apiKey: "test-key",
        baseUrl: `http://127.0.0.1:${stallPort}`,
        httpTimeoutMs: 120,
        maxHttpRetries: 2,
      });
      const started = Date.now();
      await expect(
        client.createStream({
          fps: 5,
          questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
        }),
      ).rejects.toMatchObject({ name: "OpenWatchError", code: "transport_error" });
      // Must fail fast after single timeout (no retry on POST timeout, body read aborted!).
      expect(Date.now() - started).toBeLessThan(1000);
    } finally {
      stallSrv.closeAllConnections();
      stallSrv.close();
    }

    // Part 2: missing confidence defaults to 0.0 (does not bypass min_conf) & wrong answer shape fails with fatal_protocol.
    let frameCount = 0;
    const srv = http.createServer((req, res) => {
      if (req.method === "POST" && req.url === "/v1/streams") {
        const addr = srv.address() as AddressInfo;
        res.writeHead(201, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            id: "str_n19",
            ws_url: `ws://127.0.0.1:${addr.port}/v1/streams/str_n19/ws`,
            token: "tok",
            hold_seconds: 5,
          }),
        );
        return;
      }
      res.writeHead(204);
      res.end();
    });
    srv.on("upgrade", (req, socket) => {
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
      sendWsFrame(socket, 0x1, JSON.stringify({ type: "ack", seq: 0 }));
      attachWsReader(socket, (msg) => {
        if (!Buffer.isBuffer(msg)) return;
        const { seq } = decodeFrame(new Uint8Array(msg));
        frameCount += 1;
        if (frameCount === 1) {
          // Missing confidence -> must default to 0.0 and be gated by min_conf: 0.5.
          sendWsFrame(
            socket,
            0x1,
            JSON.stringify({
              type: "result",
              seq,
              answers: [{ question: "door", value: { yes_no: true } }],
            }),
          );
        } else {
          // Wrong shape: count for a yes_no question -> must fail with fatal_protocol.
          sendWsFrame(
            socket,
            0x1,
            JSON.stringify({
              type: "result",
              seq,
              answers: [{ question: "door", value: { count: 3 }, confidence: 0.9 }],
            }),
          );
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
        filters: { door: { debounce: 0, min_conf: 0.5 } },
      });

      stream.sendVp9(syntheticVp9Keyframe(320, 240));
      const r0 = await stream.receive(3000);
      expect(r0?.answers?.[0]?.confidence).toBe(0.0);
      // Because confidence defaulted to 0.0 < min_conf (0.5), state did NOT activate.
      expect(stream.values.door).toBeNull();

      stream.sendVp9(syntheticVp9Delta());
      await expect(stream.receive(3000)).rejects.toMatchObject({
        name: "OpenWatchError",
        code: "fatal_protocol",
      });
      await stream.close();
    } finally {
      srv.close();
    }
  });

  it("N4 & N7: idle stream resets stale reconnectDeadline after >= hold_seconds and ignores unknown server types", async () => {
    let connCount = 0;
    let triggerSecondDrop: (() => void) | null = null;
    let firstDropDone: (() => void) | null = null;
    const firstDropped = new Promise<void>((r) => {
      firstDropDone = r;
    });

    const srv = http.createServer((req, res) => {
      if (req.method === "POST" && req.url === "/v1/streams") {
        const addr = srv.address() as AddressInfo;
        res.writeHead(201, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            id: "str_n4_n7",
            ws_url: `ws://127.0.0.1:${addr.port}/v1/streams/str_n4_n7/ws`,
            token: "tok_n4",
            hold_seconds: 0.35,
          }),
        );
        return;
      }
      res.writeHead(204);
      res.end();
    });

    srv.on("upgrade", (req, socket) => {
      connCount += 1;
      const idx = connCount;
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
      // N7: unknown message type before ack AND after ack must be ignored cleanly.
      sendWsFrame(socket, 0x1, JSON.stringify({ type: "stats", fps: 5 }));
      sendWsFrame(socket, 0x1, JSON.stringify({ type: "ack", seq: 0 }));
      sendWsFrame(socket, 0x1, JSON.stringify({ type: "telemetry", gpu: 0.1 }));

      if (idx === 1) {
        setTimeout(() => {
          sendWsClose(socket, 1011, "first idle drop");
          firstDropDone?.();
        }, 20);
        return;
      }
      if (idx === 2) {
        triggerSecondDrop = () => {
          sendWsClose(socket, 1011, "second idle drop after hold_seconds");
        };
        return;
      }
      attachWsReader(socket, (msg) => {
        if (typeof msg === "string") {
          const parsed = JSON.parse(msg) as { type?: string };
          if (parsed.type === "end") {
            sendWsFrame(socket, 0x1, JSON.stringify({ type: "ended" }));
            sendWsClose(socket, 1000, "done");
          }
          return;
        }
        if (Buffer.isBuffer(msg)) {
          const { seq } = decodeFrame(new Uint8Array(msg));
          sendWsFrame(
            socket,
            0x1,
            JSON.stringify({
              type: "result",
              seq,
              answers: [{ question: "door", value: { yes_no: true }, confidence: 0.9 }],
            }),
          );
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

      await firstDropped;
      // Wait for reconnect #2 to attach and remain idle longer than hold_seconds (350ms).
      await new Promise((r) => setTimeout(r, 750));
      expect(stream.state).toBe("open");
      expect(triggerSecondDrop).not.toBeNull();
      triggerSecondDrop!();

      // Wait for reconnect #3 — N4 ensures stale deadline was reset so reconnect succeeds!
      await new Promise((r) => setTimeout(r, 450));
      expect(stream.state).toBe("open");
      expect(connCount).toBe(3);

      stream.sendVp9(syntheticVp9Keyframe(320, 240));
      const r0 = await stream.receive(3000);
      expect(r0?.seq).toBe(0);
      await stream.close();
    } finally {
      srv.close();
    }
  });

  it("P9: fails fast on reconnect when WebSocket handshake error exposes HTTP 401/403/404", async () => {
    const RealWebSocket = globalThis.WebSocket;
    let wsCreated = 0;

    class Handshake401ReconnectWebSocket extends EventTarget {
      static readonly CONNECTING = 0;
      static readonly OPEN = 1;
      static readonly CLOSING = 2;
      static readonly CLOSED = 3;
      readyState = 0;
      bufferedAmount = 0;
      readonly url: string;

      // Node 22 provides WebSocket but does not expose a global CloseEvent constructor.
      private emitClose(code: number, reason: string): void {
        this.dispatchEvent(Object.assign(new Event("close"), { code, reason, wasClean: false }));
      }

      constructor(url: string) {
        super();
        this.url = url;
        wsCreated += 1;
        const idx = wsCreated;
        queueMicrotask(() => {
          if (idx === 1) {
            this.readyState = 1;
            this.dispatchEvent(
              new MessageEvent("message", { data: JSON.stringify({ type: "ack", seq: 0 }) }),
            );
            setTimeout(() => {
              this.readyState = 3;
              this.emitClose(1011, "transient drop");
            }, 20);
          } else {
            this.readyState = 3;
            const errEv = new Event("error") as Event & { message?: string };
            errEv.message = "Unexpected server response: 401";
            this.dispatchEvent(errEv);
            this.emitClose(1006, "");
          }
        });
      }

      send(_data: unknown): void {}

      close(): void {
        this.readyState = 3;
      }
    }

    const srv = http.createServer((req, res) => {
      if (req.method === "POST" && req.url === "/v1/streams") {
        res.writeHead(201, { "Content-Type": "application/json" });
        res.end(
          JSON.stringify({
            id: "str_p9_401",
            ws_url: "ws://127.0.0.1:1/v1/streams/str_p9_401/ws",
            token: "tok_401",
            hold_seconds: 60,
          }),
        );
        return;
      }
      res.writeHead(204);
      res.end();
    });

    await new Promise<void>((r) => srv.listen(0, "127.0.0.1", r));
    const port = (srv.address() as AddressInfo).port;
    (globalThis as unknown as { WebSocket: unknown }).WebSocket = Handshake401ReconnectWebSocket;
    try {
      const client = new OpenWatch({ apiKey: "test-key", baseUrl: `http://127.0.0.1:${port}` });
      const stream = await client.connect({
        fps: 5,
        questions: [{ id: "door", text: "is the door open?", type: "yes_no" }],
      });

      const started = Date.now();
      await expect(stream.receive(5000)).rejects.toMatchObject({
        name: "OpenWatchError",
        code: "fatal_auth",
        status: 401,
      });
      // Must fail fast (well under hold_seconds=60s) on first reconnect attempt.
      expect(Date.now() - started).toBeLessThan(3000);
      expect(wsCreated).toBe(2);
      await stream.close();
    } finally {
      (globalThis as unknown as { WebSocket: unknown }).WebSocket = RealWebSocket;
      srv.close();
    }
  });
});
