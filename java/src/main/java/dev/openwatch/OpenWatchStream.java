package dev.openwatch;

import ai.respan.span03.SpanStream;
import ai.respan.span03.SpanException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** An attached stream. Sending frames and reading results can proceed independently. */
public final class OpenWatchStream implements AutoCloseable {
    /**
     * Canonical Span-03 v2 client connection state machine states ({@code spec/protocol/state_machine.json}).
     */
    public enum State {
        CONNECTING("connecting"),
        OPEN("open"),
        RECONNECTING("reconnecting"),
        CLOSING("closing"),
        CLOSED("closed"),
        FAILED("failed");

        private final String wireName;

        State(String wireName) {
            this.wireName = wireName;
        }

        public String wireName() {
            return wireName;
        }
    }

    private final SpanStream delegate;
    private SpanException terminal;
    private OpenWatchException failure;

    OpenWatchStream(SpanStream delegate) {
        this.delegate = delegate;
    }

    // Result and event readers should observe the same terminal exception.
    private synchronized OpenWatchException translate(SpanException error) {
        if (error == terminal) return failure;
        if (delegate.lastError().orElse(null) != error) return OpenWatchException.wrap(error);
        terminal = error;
        failure = OpenWatchException.wrap(error);
        return failure;
    }

    private <T> T call(Supplier<T> operation) {
        try {
            return operation.get();
        } catch (SpanException error) {
            throw translate(error);
        }
    }

    public String streamId() { return delegate.streamId(); }
    public State state() { return State.valueOf(delegate.state().name()); }
    public Optional<OpenWatchException> lastError() { return delegate.lastError().map(this::translate); }
    public void setMaxFps(Double maxFps) { OpenWatchException.run(() -> delegate.setMaxFps(maxFps)); }
    public boolean shouldSend() { return delegate.shouldSend(); }
    public long sendVp9(byte[] vp9Bytes) { return call(() -> delegate.sendVp9(vp9Bytes)); }
    public long sendVp9(byte[] vp9Bytes, long tMs) { return call(() -> delegate.sendVp9(vp9Bytes, tMs)); }
    public OptionalLong sendImage(byte[] imageBytes) { return call(() -> delegate.sendImage(imageBytes)); }

    /**
     * Read a result. Zero polls, negative waits indefinitely. Empty means clean end.
     * @throws OpenWatchException on timeout, terminal failure or RESULT_OVERFLOW (read again for retained results)
     */
    public Optional<Protocol.FrameResult> receiveResult(long timeoutMs) {
        return call(() -> delegate.receiveResult(timeoutMs).map(Protocol.FrameResult::wrap));
    }

    /** Same timeout and end semantics as {@link #receiveResult(long)}. */
    public Optional<FilterEngine.StreamEvent> receiveEvent(long timeoutMs) {
        return call(() -> delegate.receiveEvent(timeoutMs).map(FilterEngine::wrap));
    }

    public Map<String, Object> values() { return call(delegate::values); }
    public String valuesJson() { return call(delegate::valuesJson); }
    public List<FilterEngine.StreamEvent> events() { return call(() -> FilterEngine.wrap(delegate.events())); }
    public String eventsJson() { return call(delegate::eventsJson); }
    public String timelineText() { return call(delegate::timelineText); }
    public long serverAck() { return delegate.serverAck(); }
    public Map<String, Long> droppedFrames() { return delegate.droppedFrames(); }
    public long clientAck() { return delegate.clientAck(); }

    @Override public void close() { OpenWatchException.run(delegate::close); }
}
