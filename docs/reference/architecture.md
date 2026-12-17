# Streaming architecture

All six SDKs use [protocol v2](spec.md). The HTTP API path remains `/v1/streams`. In Python and TypeScript, `OpenWatch.connect` creates the stream and waits for the initial WebSocket acknowledgement before returning a `Stream`.

## Sending

The application owns capture. A [local source](../guides/vp9-source.md) can encode video to VP9, or an image-capable gateway can transcode individual images. The SDK assigns sequence numbers and timestamps to VP9 packets and buffers keyframes and their dependent packets for replay.

## Receiving

The SDK validates result messages, suppresses duplicate sequence numbers and associates answers with questions. The filter engine converts answers into observations and derives state changes and events. Required verifiers run before event publication. Applications can read raw answers or consume the filtered [event stream](../concepts/events.md).

## Reconnecting and closing

After a retryable failure, the SDK reattaches within the server hold window. VP9 replay uses the original sequence and timestamp. Encoding failures stop replay to prevent a sequence gap. Image sends have no local VP9 replay buffer. Use `client_seq` for matching.

Closing drains the stream, finishes active states and requests deletion. Check the reported error if draining fails. The [shared scenarios](../../spec/mock-server/) exercise state transitions without model inference.
