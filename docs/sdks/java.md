# OpenWatch Java SDK (`dev.openwatch:openwatch`)

For files and RTSP cameras, try [`client.watch()` with OpenWatch Media](../quickstart.md#java) in the development checkout. The published alpha.8 package uses the lower-level stream API.

A **100% pure Java 17+ SDK** for the OpenWatch Span-03 protocol v2 streaming perception API.

- **Zero external runtime dependencies**: Built exclusively on the JDK 17+ standard library (`java.net.http.HttpClient`, `java.net.http.WebSocket`, and an internal strict JSON parser/serializer).
- **Zero native libraries**: No JNI, no `.so`/`.dylib`/`.dll` artifacts required.
- **Full Span-03 protocol v2**: `POST /v1/streams`, `GET /v1/streams/{id}`, `DELETE /v1/streams/{id}`, WebSocket binary `seq:u64 | t_ms:u64 | vp9`, raw image ingress (`sendImage`) with unanswered images resent after a reconnect, bidirectional acks, keyframe-aligned VP9 replay buffer, zero-duplicate reconnect replay, and fail-fast close-code handling.
- **Complete 8-Filter perception engine**: `debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer` (round-half-to-even), `min_conf`, typed semantic events, `valuesJson()`, `eventsJson()`, and `timelineText()`.

For RTSP cameras or files, use [`Vp9Source`](../guides/vp9-source.md#java-17). It tries the native GStreamer worker first and falls back to FFmpeg if needed before the first frame.

See [runtime setup](../guides/vp9-source.md#install-openwatch-media) for automatic installation, supported platforms and offline builds. The development SDK forwards original video files by default. Compressed live forwarding requires gateway support.

## Installation (Maven)

```xml
<dependency>
    <groupId>dev.openwatch</groupId>
    <artifactId>openwatch</artifactId>
    <version>0.1.0-alpha.8</version>
</dependency>
```

## Build & Run Tests (JDK 17+)

```bash
cd java
mvn test
```

## Quickstart (Java 17+)

`new OpenWatchClient(key)` reads `OPENWATCH_BASE_URL`
and defaults to `https://gateway.respan.ai`. A nonblank URL passed as the second argument takes precedence.

```java
import dev.openwatch.FilterEngine;
import dev.openwatch.OpenWatchClient;
import dev.openwatch.OpenWatchStream;
import dev.openwatch.Protocol;
import java.util.Map;

Protocol.StreamConfig config = Protocol.StreamConfig.of(
        Protocol.Question.yesNo("door", "is the door open?"),
        Protocol.Question.count("people", "how many people are visible?"),
        Protocol.Question.moment("spill", "did a spill happen?")
).withRes(640);

Map<String, FilterEngine.FilterOptions> filters = Map.of(
        "door", FilterEngine.FilterOptions.defaults().debounce(0.6, 1.0),
        "people", FilterEngine.FilterOptions.defaults().window(1.0).deadband(0.6).integer(true),
        "spill", FilterEngine.FilterOptions.defaults().throttle(2.0).minConf(0.7)
);

try (OpenWatchClient client = new OpenWatchClient(System.getenv("RESPAN_API_KEY"));
     OpenWatchStream stream = client.connect(config, filters)) {
    stream.sendVp9(vp9KeyframeBytes);

    stream.receiveResult(5_000).ifPresent(result ->
            System.out.println("Frame " + result.seq() + ": " + result.toJson()));

    stream.receiveEvent(1_000).ifPresent(event ->
            System.out.println("Event: " + event.toJson()));

    System.out.println("Values:   " + stream.valuesJson());
    System.out.println("Timeline:\n" + stream.timelineText());
}
```
