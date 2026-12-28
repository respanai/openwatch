# OpenWatch Java SDK

Java 17 SDK for Span-03, Respan's real-time video understanding model. The `dev.openwatch` API delegates HTTP, WebSocket connections and signal processing to the Respan Java SDK, which Maven installs automatically. RTSP capture and optional local VP9 encoding use a separate native worker process.

> **Status:** alpha pre-release (`0.1.0-alpha.10`). The API is stabilizing.

## Install

```xml
<dependency>
    <groupId>dev.openwatch</groupId>
    <artifactId>openwatch</artifactId>
    <version>0.1.0-alpha.10</version>
</dependency>
```

## Ask a question with watch

```java
import dev.openwatch.OpenWatchClient;
import dev.openwatch.Protocol;
import dev.openwatch.Protocol.Question;
import java.util.List;
import java.util.function.Predicate;

Predicate<Protocol.FrameResult> onResult = frame -> {
    for (var answer : frame.answers()) {
        System.out.println(frame.t() + "s " + answer.question() + " " + answer.value());
    }
    return true;
};
try (var client = new OpenWatchClient(System.getenv("RESPAN_API_KEY"))) {
    client.watch("lobby.mp4", "Is anyone here?", onResult);
}
```

Plain text asks a yes/no question with ID `q1`. Return `false` to stop. For several questions, give each one an ID. Here `answer.question()` distinguishes the two counts.

```java
client.watch(source, List.of(
    Question.count("people", "How many people are visible?"),
    Question.count("cars", "How many cars are visible?")
), onResult);
```

The six helpers are `yesNo`, `count`, `moment`, `choice`, `points` and `boxes`. Omit the ID for an automatic one, as in `Question.count("How many people are visible?")`. IDs start at `q1` and skip all explicit IDs, including later ones. Points and boxes request heatmaps only when you pass `true`. The same question forms work with `Iterable<byte[]>` image sequences and with local encoding via `client.watch(source, question, true, onResult)`.

## Watch a video with a config

Use one callback for files, HTTP(S) sources and RTSP cameras.

```java
import dev.openwatch.OpenWatchClient;
import dev.openwatch.Protocol;

var config = Protocol.StreamConfig.of(
    Protocol.Question.count("people", "How many people are visible?"),
    Protocol.Question.moment("entry", "Someone enters the room")
);
try (var client = new OpenWatchClient(System.getenv("RESPAN_API_KEY"))) {
    client.watch("lobby.mp4", config, result -> {
        System.out.println(result.toJson());
        return true;
    });
}
```

Return `false` to stop. A video file uploads in its original format. A large upload uses multipart transfer, then polls the job and reads paginated results. HTTP(S) files are downloaded locally to temporary storage and deleted after use. Image files and `Iterable<byte[]>` sequences send one encoded image at a time. HTTP MJPEG works the same way. For images and locally encoded VP9, sending continues independently of decisions. A receiver thread runs callbacks serially, possibly while the next input is being read. At EOF, watch drains remaining results before returning.

For an RTSP or RTSPS camera, pass the camera URL in place of the filename. The worker forwards H.264, H.265 or JPEG without re-encoding. HLS accepts unencrypted TS and fMP4 playlists without byte ranges. Chunked HTTP `video/mp2t` sends groups of TS packets. Compressed video requires compatible gateway support. The SDK checks the negotiated encoding before sending data. For compressed streams the SDK serializes callbacks on a receiver thread.

Use `client.watch(input, config, true, handler)` to encode a file or RTSP source locally as VP9. Set `OPENWATCH_MEDIA_BIN` to the worker executable or put `openwatch-gst-vp9` on PATH. Otherwise a packaged SDK fetches the version-matched worker on first use, verifies the release SHA-256 checksum and caches it under `~/.cache/openwatch`. Set `OPENWATCH_MEDIA_OFFLINE=1` to prevent downloads. Source builds without Maven version metadata require an installed worker. Local VP9 encoding can fall back to FFmpeg.

## Low-level streaming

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

## Documentation

- [Full Java guide](https://openwatch.dev/docs/sdks/java/): every option, input and example
- [Quickstart](https://openwatch.dev/docs/quickstart/), [Watches](https://openwatch.dev/docs/concepts/watches/), [Events and values](https://openwatch.dev/docs/concepts/events/) and [Filters](https://openwatch.dev/docs/concepts/filters/)
- [Capture RTSP cameras and files with Vp9Source](https://openwatch.dev/docs/guides/vp9-source/)
- Source of these docs: [`docs/`](https://github.com/respanai/openwatch/tree/main/docs) in respanai/openwatch

## Development

```bash
cd java
mvn test
```

## License

Apache-2.0
