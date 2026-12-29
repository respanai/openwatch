# OpenWatch Java SDK (`dev.openwatch:openwatch`)

For files and RTSP cameras, use [`client.watch()` with OpenWatch Media](../quickstart.md#java). Use the lower-level API below for custom frame handling.

A **100% pure Java 17+ SDK** for the OpenWatch Span-03 protocol v2 streaming perception API.

- The SDK uses `java.net.http.HttpClient` and `java.net.http.WebSocket`. Maven resolves the Respan dependency automatically.
- **Zero native libraries**: No JNI, no `.so`/`.dylib`/`.dll` artifacts required.
- **Full Span-03 protocol v2**: `POST /v1/streams`, `GET /v1/streams/{id}`, `DELETE /v1/streams/{id}`, WebSocket binary `seq:u64 | t_ms:u64 | vp9`, raw image ingress (`sendImage`) with unanswered images resent after a reconnect, bidirectional acks, keyframe-aligned VP9 replay buffer, zero-duplicate reconnect replay, and fail-fast close-code handling.
- **Complete 8-Filter perception engine**: `debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer` (round-half-to-even), `min_conf`, typed semantic events, `valuesJson()`, `eventsJson()`, and `timelineText()`.

For local VP9 on an existing stream, use [`Vp9Source`](../guides/vp9-source.md#java-17). It tries the native GStreamer worker first and falls back to FFmpeg if needed before the first frame.

See [runtime setup](../guides/vp9-source.md#install-openwatch-media) for automatic installation, supported platforms and offline builds. The SDK forwards original video files by default. Compressed live forwarding requires gateway support.

## Installation (Maven)

```xml
<dependency>
    <groupId>dev.openwatch</groupId>
    <artifactId>openwatch</artifactId>
    <version>0.1.0-alpha.12</version>
</dependency>
```

## Build & Run Tests (JDK 17+)

```bash
cd java
mvn test
```

## Ask a question with watch

Set `RESPAN_API_KEY` and save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory.

```java
import dev.openwatch.OpenWatchClient;
import dev.openwatch.Protocol;
import dev.openwatch.Protocol.Question;
import java.util.List;
import java.util.function.Predicate;

public class Wildlife {
    public static void main(String[] args) throws Exception {
        Predicate<Protocol.FrameResult> onResult = frame -> {
            for (var answer : frame.answers()) {
                System.out.println(frame.t() + "s " + answer.question() + " " + answer.value());
            }
            return true;
        };
        try (var client = new OpenWatchClient(System.getenv("RESPAN_API_KEY"))) {
            String source = "wildlife.mp4";
            client.watch(source, "Is an animal visible?", onResult);
        }
    }
}
```

Plain text asks a yes/no question with ID `q1`. Return `false` to stop. For several questions, give each one an ID. Replace the watch call in the program above with the following block. Here `answer.question()` distinguishes the two counts.

```java
client.watch(source, List.of(
    Question.count("people", "How many people are visible?"),
    Question.count("cars", "How many cars are visible?")
), onResult);
```

The six helpers are `yesNo`, `count`, `moment`, `choice`, `points` and `boxes`. Omit the ID for an automatic one, as in `Question.count("How many people are visible?")`. IDs start at `q1` and skip all explicit IDs, including later ones. Points and boxes request heatmaps only when you pass `true`. The same question forms work with `Iterable<byte[]>` image sequences and with local encoding via `client.watch(source, question, true, onResult)`.

## Quickstart (Java 17+)

`new OpenWatchClient(key)` reads `OPENWATCH_BASE_URL`
and defaults to `https://gateway.respan.ai`. A nonblank URL passed as the second argument takes precedence.

```java
import dev.openwatch.FilterEngine;
import dev.openwatch.OpenWatchClient;
import dev.openwatch.OpenWatchStream;
import dev.openwatch.Protocol;
import java.util.Map;

public class LiveWatch {
    public static void main(String[] args) throws Exception {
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
            try (var source = new dev.openwatch.Vp9Source("wildlife.mp4")) {
                byte[] first = source.nextFrame();
                if (first != null) stream.sendVp9(first);
            }

            stream.receiveResult(5_000).ifPresent(result ->
                    System.out.println("Frame " + result.seq() + ": " + result.toJson()));

            stream.receiveEvent(1_000).ifPresent(event ->
                    System.out.println("Event: " + event.toJson()));

            System.out.println("Values:   " + stream.valuesJson());
            System.out.println("Timeline:\n" + stream.timelineText());
        }
    }
}
```
