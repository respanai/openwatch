package dev.openwatch;

import ai.respan.span03.SpanClient;
import ai.respan.span03.SpanException;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static dev.openwatch.OpenWatchException.call;

/** OpenWatch API backed by Respan's Span-03 client. */
public final class OpenWatchClient implements AutoCloseable {
    public static final Duration HTTP_REQUEST_TIMEOUT = SpanClient.HTTP_REQUEST_TIMEOUT;
    public static final Duration CLOSE_DELETE_TIMEOUT = SpanClient.CLOSE_DELETE_TIMEOUT;

    private final SpanClient delegate;

    public OpenWatchClient(String apiKey) {
        this(apiKey, null);
    }

    /** A blank or omitted base URL uses OPENWATCH_BASE_URL, then the public gateway. */
    public OpenWatchClient(String apiKey, String baseUrl) {
        String url = baseUrl == null || baseUrl.isBlank() ? System.getenv("OPENWATCH_BASE_URL") : baseUrl;
        delegate = call(() -> new SpanClient(apiKey, url == null || url.isBlank() ? Protocol.DEFAULT_BASE_URL : url));
    }

    public String baseUrl() { return delegate.baseUrl(); }

    public Protocol.CreateStreamResponse createStream(Protocol.StreamConfig config) {
        return call(() -> Protocol.CreateStreamResponse.wrap(delegate.createStream(unwrap(config))));
    }

    public Protocol.StreamStatus getStream(String streamId) {
        return call(() -> Protocol.StreamStatus.wrap(delegate.getStream(streamId)));
    }

    public void deleteStream(String streamId) {
        OpenWatchException.run(() -> delegate.deleteStream(streamId));
    }

    private static ai.respan.span03.Protocol.StreamConfig unwrap(Protocol.StreamConfig config) {
        return config == null ? null : config.delegate;
    }

    private static Predicate<ai.respan.span03.Protocol.FrameResult> adapt(Predicate<Protocol.FrameResult> handler) {
        return handler == null ? null : frame -> handler.test(Protocol.FrameResult.wrap(frame));
    }

    /** Ask one yes/no question with ID q1. Return false to stop early. */
    public void watch(String input, String text,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(input, Protocol.Question.yesNo(text), onResult);
    }

    public void watch(String input, Protocol.Question question,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(input, Protocol.StreamConfig.of(question), onResult);
    }

    public void watch(String input, List<Protocol.Question> questions,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(input, Protocol.StreamConfig.of(questions), onResult);
    }

    /** Forward a file, HTTP(S) source or camera. Return false to stop early. */
    public void watch(String input, Protocol.StreamConfig config,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(input, config, false, onResult);
    }

    public void watch(String input, String text, boolean encodeLocally,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(input, Protocol.Question.yesNo(text), encodeLocally, onResult);
    }

    public void watch(String input, Protocol.Question question, boolean encodeLocally,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(input, Protocol.StreamConfig.of(question), encodeLocally, onResult);
    }

    public void watch(String input, List<Protocol.Question> questions, boolean encodeLocally,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(input, Protocol.StreamConfig.of(questions), encodeLocally, onResult);
    }

    /** Set encodeLocally to encode a video file or RTSP camera as VP9 on this machine. */
    public void watch(String input, Protocol.StreamConfig config, boolean encodeLocally,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        try {
            delegate.watch(input, unwrap(config), encodeLocally, adapt(onResult));
        } catch (SpanException e) {
            throw OpenWatchException.wrap(e);
        }
    }

    public void watch(Iterable<byte[]> images, String text,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(images, Protocol.Question.yesNo(text), onResult);
    }

    public void watch(Iterable<byte[]> images, Protocol.Question question,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(images, Protocol.StreamConfig.of(question), onResult);
    }

    public void watch(Iterable<byte[]> images, List<Protocol.Question> questions,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        watch(images, Protocol.StreamConfig.of(questions), onResult);
    }

    /** Read images independently of results. The receiver calls the handler serially on a separate thread. */
    public void watch(Iterable<byte[]> images, Protocol.StreamConfig config,
                      Predicate<Protocol.FrameResult> onResult) throws IOException {
        try {
            delegate.watch(images, unwrap(config), adapt(onResult));
        } catch (SpanException e) {
            throw OpenWatchException.wrap(e);
        }
    }

    public OpenWatchStream connect(Protocol.StreamConfig config) {
        return call(() -> new OpenWatchStream(delegate.connect(unwrap(config))));
    }

    public OpenWatchStream connect(Protocol.StreamConfig config, Map<String, FilterEngine.FilterOptions> filters) {
        return call(() -> new OpenWatchStream(delegate.connect(unwrap(config), FilterEngine.unwrap(filters))));
    }

    public OpenWatchStream connect(String configJson) {
        return call(() -> new OpenWatchStream(delegate.connect(configJson)));
    }

    public OpenWatchStream connect(String configJson, String filtersJson) {
        return call(() -> new OpenWatchStream(delegate.connect(configJson, filtersJson)));
    }

    @Override public void close() { OpenWatchException.run(delegate::close); }
}
