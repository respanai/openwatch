# OpenWatch Java SDK

Pure Java 17+ SDK for streaming VP9 video to Span-03, Respan's real-time video understanding model. It uses only the JDK (`java.net.http`), with no JNI or native libraries, and turns answers into filtered events, current values and a timeline.

> **Status:** alpha pre-release (`0.1.0-alpha.4`). The API is stabilizing.

## Install

```xml
<dependency>
    <groupId>dev.openwatch</groupId>
    <artifactId>openwatch</artifactId>
    <version>0.1.0-alpha.4</version>
</dependency>
```

## Quickstart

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
).withFps(5).withRes(640);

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
