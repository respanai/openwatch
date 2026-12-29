# OpenWatch Java SDK

Java 17 SDK for Span-03, Respan's real-time video understanding model. RTSP capture and optional local VP9 encoding use a separate native worker process.

> **Status:** alpha pre-release (`0.1.0-alpha.12`). The API is stabilizing.

## Install

```xml
<dependency>
    <groupId>dev.openwatch</groupId>
    <artifactId>openwatch</artifactId>
    <version>0.1.0-alpha.12</version>
</dependency>
```

OpenWatch alpha.12 uses the Respan SDK for Span-03 requests. The package manager resolves this dependency automatically. `watch()` uploads the original file to `/v1/streams/videos` by default. Set `RESPAN_API_KEY` on the server.

## Ask a question with watch

Save the class as `Wildlife.java`. Save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory.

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

[Full Java guide](https://openwatch.dev/docs/sdks/java/) · [Multiple questions](https://openwatch.dev/docs/quickstart/#ask-several-questions-at-once) · [Media setup](https://openwatch.dev/docs/guides/vp9-source/) · [Migration guide](https://openwatch.dev/docs/quickstart/#upgrading-to-alpha12)

## Development

```bash
cd java
mvn test
```

## License

Apache-2.0
