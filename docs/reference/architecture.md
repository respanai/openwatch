# Streaming architecture

All six SDKs use [protocol v2](spec.md). The HTTP API path remains `/v1/streams`. In Python and TypeScript, `OpenWatch.connect` creates the stream and waits for the initial WebSocket acknowledgement before returning a `Stream`.

## Sending

The application owns capture. A [local source](../guides/vp9-source.md) can encode video to VP9, or an image-capable gateway can transcode individual images. The SDK assigns sequence numbers and timestamps to VP9 packets and buffers keyframes and their dependent packets for replay.

## Receiving

The SDK validates result messages, suppresses duplicate sequence numbers and associates answers with questions. The filter engine converts answers into observations and derives state changes and events. Required verifiers run before event publication. Applications can read raw answers or consume the filtered [event stream](../concepts/events.md).

## Reconnecting and closing

After a retryable failure, the SDK reattaches within the server hold window. VP9 replay uses the original sequence and timestamp. Encoding failures stop replay to prevent a sequence gap. Image sends have no local VP9 replay buffer. Use `client_seq` for matching.

Closing drains the stream, finishes active states and requests deletion. Check the reported error if draining fails. The [shared scenarios](../../spec/mock-server/) exercise state transitions without model inference.

## Where to make a change

The public clients compose the following modules. Paths are relative to each SDK's source directory.

| SDK | Wire format and validation | VP9 and replay | Connection and delivery | Filters and timeline |
| --- | --- | --- | --- | --- |
| Python | `protocol.py`, `errors.py` | `vp9.py`, `ffmpeg.py`, `media.py` | `api.py`, `transport.py`, `stream.py` | `answer.py`, `filters.py`, `signals/`, `timeline.py` |
| TypeScript | `protocol.ts`, `error.ts` | `vp9.ts`, `webcodecs.ts`, `node.ts` | `api.ts`, `transport.ts`, `stream.ts`, `queue.ts` | `filters.ts`, `signals/`, `timeline.ts` |
| Go | `protocol.go`, `errors.go`, `close_codes.go` | `vp9.go`, `replay_buffer.go` | `client.go`, `transport.go`, `stream.go`, `worker.go`, `reconnect.go`, `queue.go` | `engine.go`, `state.go` |
| Java | `Protocol.java`, `ServerMessage.java`, `OpenWatchException.java` | `Vp9.java`, `ReplayBuffer.java` | `OpenWatchClient.java`, `WebSocketTransport.java`, `OpenWatchStream.java` | `FilterEngine.java` |
| Rust | `protocol.rs`, `error.rs` | `vp9.rs`, `replay_buffer.rs` | `client.rs`, `client/{transport,reconnect,queue,delivery}.rs` | `engine.rs` |
| C++ | `protocol.cpp`, `error.hpp` | `vp9.cpp`, `replay_buffer.cpp` | `http.cpp`, `client.cpp`, `transport.hpp` | `engine.cpp`, `filter_core.hpp` |

When changing a wire field, add a vector to [the shared protocol fixtures](../../spec/protocol/) and exercise both encoding and decoding. A new socket must acknowledge before replay begins. A repeated acknowledgement alone cannot renew the reconnect window. Keep expensive filter snapshots and timeline formatting outside the lock that protects outbound sequence numbers and replay state.

## Migrating low-level v2 code

- Go's `DecodeV2Frame` now returns `(V2Frame, error)`. Read `Seq`, `TMS` and `VP9` from the frame. Rust and C++ return a `V2Frame` with `seq`, `t_ms` and `vp9`. Go and Rust borrow the input bytes. C++ owns a copy.
- Java answers and events are sealed interfaces with records for each variant. Construct answers with factories such as `Protocol.Answer.yesNo("door", true, 0.95)`. The existing getters and event factories remain available.
- C++ accepts JSON strings for configuration and offline result input. Call `.dump()` first if your application owns a JSON object. `receive_result()` returns an optional `FrameResult` with typed answers. Read `result->seq` and `result->answers`. For all wire fields, including heatmaps, use `receive_result_json()` instead. Each call consumes one result. Filter values use `std::variant`, and `values_json()` returns a JSON string.
- Python and TypeScript support verification on state and moment signals. Counts and locations have no onset to verify, so registering a verifier on them raises a type error.
- Synthetic VP9 generators live in the SDK test suites. For an application or a runnable example, supply a real VP9 frame or use a [local source](../guides/vp9-source.md).
