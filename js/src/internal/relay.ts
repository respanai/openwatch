import { OpenWatchError } from "../error.js";
import { parseServerMessage, LIMITS } from "../protocol.js";
import { attachWsUrl, openWebSocketAndAwaitAck } from "../transport.js";
import { BoundedQueue } from "../queue.js";
import { interruptible, maxSegment, type Packet } from "./input.js";
import { invalid, resultsFor, type Gateway, type Settings } from "./upload.js";
import type { OpenWatch } from "../api.js";

type RelayEvent = MessageEvent | { packet: Packet | undefined };

function pack(packet: Packet, index: number) {
  const { bytes, pts, flags } = packet;
  if (!bytes.length || bytes.length > maxSegment) invalid("Invalid relay packet");
  const wire = new Uint8Array(17 + bytes.length);
  const header = new DataView(wire.buffer);
  header.setBigUint64(0, BigInt(index));
  header.setBigUint64(8, BigInt(pts));
  wire[16] = flags;
  wire.set(bytes, 17);
  return wire;
}

export async function* relay(
  client: OpenWatch,
  gateway: Gateway,
  settings: Settings,
  first: Packet,
  rest: AsyncGenerator<Packet>,
) {
  const { signal, model, res, questions, fps } = settings;
  const { encoding } = first;
  const decode = resultsFor(settings);
  const session = await interruptible(
    client.createStream({ questions, res, model }),
    signal,
    (created) => gateway.remove(created.id),
  );
  let ws: WebSocket | undefined;
  const inbox = new BoundedQueue<RelayEvent>(LIMITS.max_result_queue);
  let removed: Promise<void> | undefined;
  const stop = () => {
    inbox.close();
    ws?.close();
    removed ??= gateway.remove(session.id).catch(() => {});
  };
  signal.addEventListener("abort", stop, { once: true });
  try {
    signal.throwIfAborted();
    const url =
      attachWsUrl(session.ws_url, session.token, 0) +
      "&" +
      new URLSearchParams({ encoding, res: String(res), fps: String(fps) }).toString();
    ws = await openWebSocketAndAwaitAck(
      url,
      gateway.handshake,
      (socket, ack, msg) => {
        if (ack !== 0 || msg.encoding !== encoding || msg.input_next !== 0)
          throw new OpenWatchError("Gateway did not accept " + encoding, "unsupported_encoding");
        socket.addEventListener("message", (e) => inbox.push(e));
        socket.addEventListener("close", () =>
          inbox.close(new OpenWatchError("Relay closed before ended", "transport_error")),
        );
        socket.addEventListener("error", () =>
          inbox.close(new OpenWatchError("Relay transport error", "transport_error")),
        );
        return socket;
      },
      undefined,
      signal,
    );
    let endSent = false;
    let next = 0,
      waiting = false;
    inbox.push({ packet: first });
    for (;;) {
      signal.throwIfAborted();
      const event = await inbox.receive(gateway.timeout);
      signal.throwIfAborted();
      if (!event) return;
      if ("packet" in event) {
        if (!event.packet) {
          endSent = true;
          ws.send(JSON.stringify({ type: "end" }));
        } else {
          if (event.packet.encoding !== encoding) invalid("Source changed codec");
          waiting = true;
          ws.send(pack(event.packet, next++));
        }
        continue;
      }
      if (typeof event.data !== "string") invalid("Expected a relay message");
      const msg = parseServerMessage(event.data);
      if (msg.type === "input_ack") {
        if (!waiting || msg.next !== next) invalid("Invalid relay acknowledgement");
        waiting = false;
        // Only one source read may be pending. A stalled camera must not
        // withhold results or a terminal message from the gateway.
        void rest.next().then(
          (part) => inbox.push({ packet: part.done ? undefined : part.value }),
          (error: unknown) =>
            inbox.close(
              error instanceof Error
                ? error
                : new OpenWatchError("Source read failed", "capture_failed"),
            ),
        );
        continue;
      }
      const row = decode(event.data);
      if (row === "ended") {
        if (!endSent) invalid("Relay ended before source EOF");
        return;
      }
      if (row) {
        ws.send(JSON.stringify({ type: "ack", seq: row.seq + 1 }));
        yield row;
      }
    }
  } finally {
    signal.removeEventListener("abort", stop);
    stop();
    await removed;
  }
}
