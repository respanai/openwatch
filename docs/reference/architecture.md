# Streaming architecture

All six SDKs use [protocol v2](spec.md). The HTTP API path remains `/v1/streams`. In Python and TypeScript, `OpenWatch.connect` creates the stream and waits for the initial WebSocket acknowledgement before returning a `Stream`.

## Source selection

`watch()` opens the source locally. OpenWatch alpha.12 delegates uploads to Respan at `/v1/streams/videos`. This path covers single requests, multipart uploads, job status and results. Earlier releases use `/v1/videos`. If you run a proxy, allow both paths while upgrading. Keep the gateway base URL unchanged. Images and local VP9 use the stream API. [Compressed live sources](../../spec/ingress-forwarding.md) require the gateway to confirm the encoding and advertise the packet and byte limits. The SDK pipelines data within those limits and advances the window on cumulative acknowledgements.

## Sending

Each stream has one send log. The first accepted frame selects raw VP9 or encoded images. Keep using that input type until close. Create another stream to switch inputs. This keeps a single sequence space for timestamp lookup across reconnects.

With `connect()`, the application owns capture. A [local source](../guides/vp9-source.md) can encode video to VP9, or an image-capable gateway can transcode individual images. The SDK assigns sequence numbers and timestamps to VP9 packets and buffers keyframes and their dependent packets for replay.

## Receiving

The SDK validates result messages, suppresses duplicate sequence numbers and associates answers with questions. Live streams deliver raw results by default. Only question IDs listed in `filters` produce observations, current values and events. Required verifiers run before event publication. Applications can read raw answers or consume the filtered [event stream](../concepts/events.md).

### Receive deadlines and end of stream

Result and event readers follow the same rules. A zero deadline polls the queue. A timeout leaves the stream open and consumes nothing. Retry the read without resending a frame. On shutdown, each reader drains its own backlog, including final state events. Subsequent reads report the same terminal failure or clean end.

| SDK | Poll for a result | Timeout | Clean end | Wait indefinitely |
| --- | --- | --- | --- | --- |
| Python | `await stream.receive(wait_s=0)` | `TimeoutError` | `None` | Omit `wait_s` |
| TypeScript | `await stream.receive(0)` | `OpenWatchError` with code `timeout` | `null` | Omit the timeout |
| Go | `stream.ReceiveResult(ctx)` with a zero-duration deadline | `context.DeadlineExceeded` | `io.EOF` | Use a context without a deadline |
| Rust | `stream.receive_result(Some(Duration::ZERO)).await` | `Err(OpenWatchError::Timeout)` | `Ok(None)` | Pass `None` |
| Java | `stream.receiveResult(0)` | `OpenWatchException` with code `TIMEOUT` | `Optional.empty()` | Pass `-1` |
| C++ | `stream.receive_result(0)` | `OpenWatchError` with code `Timeout` | `std::nullopt` | Pass `-1` |

## Reconnecting and closing

After a retryable failure, the SDK reattaches within the server hold window. VP9 replay uses the original sequence and timestamp. Encoding failures stop replay to prevent a sequence gap. Image streams resend [buffered, unanswered images](spec.md#matching-results-to-input-images) in order. Use `client_seq` for matching.

Closing drains the stream, finishes active states and requests deletion. Check the reported error if draining fails. The [shared scenarios](../../spec/mock-server/) exercise state transitions without model inference.

## Where to make a change

### Respan adapters

OpenWatch alpha.12 uses the [Respan SDKs](https://github.com/respanai/respan) for Span-03. Application code keeps its OpenWatch imports and calls. Respan handles requests, media inputs, WebSocket acknowledgements, replay, filtering and result delivery. OpenWatch Media still provides the local worker. If you only need the model API, see the [Respan SDK guides](https://www.respan.ai/docs/span-03/sdks).

To work on the adapters, clone the OpenWatch repository. Run these commands from the repository root unless noted.

| SDK | Local development setup | OpenWatch entry point |
|---|---|---|
| Python | `python -m pip install -e ./python` in a virtual environment | [api.py](../../python/src/openwatch/api.py) |
| TypeScript | `cd js && npm ci && npm run build`, then `npm install /absolute/path/to/openwatch/js` in the app | [index.ts](../../js/src/index.ts) |
| Go | In the app, run `go mod edit -replace github.com/respanai/openwatch/go=/absolute/path/to/openwatch/go`, then `go mod tidy` | [openwatch.go](../../go/openwatch.go) |
| Java | `mvn -f java/pom.xml install` with an isolated Maven repository | [OpenWatchClient.java](../../java/src/main/java/dev/openwatch/OpenWatchClient.java) |
| Rust | In the app, run `cargo add --path /absolute/path/to/openwatch/rust/openwatch-core` | [lib.rs](../../rust/openwatch-core/src/lib.rs) |
| C++ | Use `add_subdirectory(/absolute/path/to/openwatch/cpp openwatch)` and link `openwatch::openwatch` | [client.cpp](../../cpp/src/client.cpp) |

OpenWatch keeps the [original gateway configuration](../quickstart.md#api-base-url). If you specify a worker path, `RESPAN_MEDIA_BIN` takes priority over `OPENWATCH_MEDIA_BIN` in alpha.12. Match errors by type and code. The underlying exception name in Python and TypeScript is `SpanError`, and Go error strings use the `span03` prefix.

When changing a wire field, add a vector to [the shared protocol fixtures](../../spec/protocol/) and exercise both encoding and decoding. A new socket must acknowledge before replay begins. A repeated acknowledgement alone cannot renew the reconnect window. Keep expensive filter snapshots and timeline formatting outside the lock that protects outbound sequence numbers and replay state.

## Migrating low-level v2 code

### Changes in alpha.8

- Handle [receive timeouts separately from clean end](#receive-deadlines-and-end-of-stream). Java callers that used zero to wait indefinitely should pass `-1`. In Rust, `receive_event` now returns `Result<Option<StreamEvent>>`. Check the error before matching the event.
- Construct Java events with the matching record constructor, such as `new StreamEvent.StateStarted(...)`. The four static event factories have been removed.
- Send images and raw VP9 on separate streams. A mixed send fails locally before assigning a sequence.
- Use finite, non-negative durations and a minimum confidence between 0 and 1. Question IDs must be unique.
- Read the last state from the `StateEnded` event after finish. Live yes/no and choice signals become inactive and their current value is cleared.
- Check the result of Go `Close` and Rust `close` for drain failures. Other SDKs expose terminal errors through the stream. An error already delivered before closing is distinct from a failure during shutdown.
- TypeScript `values` now returns the full points or boxes array. Use the location signal’s `point` or `box` for the first detection. For boxes, `point` is the first box’s center.
- Python and TypeScript streams own remote cleanup. Use the public delete operation only when managing streams explicitly.
- Go and Rust applications should use frame-level filter processing and inspect typed errors. Low-level answer dispatch and wire error mapping are internal. Go requires the pong timeout to exceed the ping interval.
- Java keeps queue and timeout constants internal. C++ keeps HTTP error construction internal. VP9 width and height are now 32-bit in Go, Rust and C++ to represent 65,536 pixels.

The client sends binary frames and receives JSON. Binary frame decoders now live with the mock servers in the test suites. Send raw VP9 through the stream and let it add the sequence and timestamp.

The alpha SDKs now keep replay buffers, close-code tables, individual filter machines and conformance fixtures behind the streaming API. Use the public filter engine for offline processing. For an application that needs encoded frames, supply a real VP9 frame or use a [local source](../guides/vp9-source.md).

### Python and TypeScript

A custom Python `ws_connect` callable now takes only the attachment URL. The default connector handles the HTTP upgrade and reports its status directly.

Import `Where` and `VerifierContext` from the package root. In Python, use signal selectors such as `door.started`, `door.ended` and `entry.fired` in place of importing `EventSelector` from the root. Both SDKs accept verifiers on state and moment signals. Counts and locations have no onset to verify.

TypeScript's `AnswerValue` contains exactly one answer kind. Pass signal options directly when creating a signal. The SDK normalizes aliases such as `min_conf` internally. The `imageBytes` adapter remains available from `openwatch`.

### Go and Rust

In Go, use `Stream.SendVP9At` to send a timestamped frame and `Stream.ReceiveResult` to read a typed result. Wire helpers such as `DecodeV2Frame` are internal. Use `IsHTTPRetryStatus` to check a status in place of the former `HTTPRetryStatuses` slice. Use `NewFilterEngine` and `ProcessFrame` for offline results.

In Rust, import types from the crate root, for example `use openwatch::{OpenWatchClient, StreamConfig, StreamEvent};`. Use `stream.send_vp9(bytes)?` to get a `u64` sequence number directly. Image sends still return `Result<Option<u64>>`.

### Java

Use `receiveResult` and `receiveEvent` on the stream. Use `processFrame` and `finish` on the filter engine. When you need JSON, call `toJson()` on the returned frame or event. A successful `sendVp9` returns a primitive `long`.

Read variant-specific fields on the matching record. For example, given a `Protocol.Answer` and a `FilterEngine.StreamEvent`:

```java
if (answer instanceof Protocol.Answer.YesNo door && Boolean.TRUE.equals(door.value())) {
    System.out.println(door.question());
}
if (event instanceof FilterEngine.StreamEvent.StateStarted started) {
    System.out.println(started.confirmedT());
}
```

### C++

Use `OpenWatchClient`, `LiveStream` and `OpenWatchError` in the `openwatch` namespace. Pass JSON strings for configuration and offline result input. Use `send_vp9` directly in place of `encode_v2_frame`. A successful send returns a `uint64_t`. Each call to `receive_result()` or `receive_result_json()` consumes one result. The JSON form includes all wire fields, including heatmaps.

`StreamEvent` is a C++17 variant. Use `std::visit` or `std::get_if` to read a specific event and `event_to_json` to serialize the same event without consuming another one.

```cpp
if (auto event = stream.receive_event()) {
    if (auto started = std::get_if<openwatch::StateStarted>(&*event)) {
        std::cout << started->confirmed_t << '\n';
    }
    std::cout << openwatch::event_to_json(*event) << '\n';
}
```
