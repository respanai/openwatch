package dev.openwatch;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Thread-safe Span-03 v2 live WebSocket stream with explicit connection state machine,
 * background event loop, bidirectional acks, keyframe-aligned VP9 replay buffer,
 * zero-duplicate reconnect replay, persistent {@code hold_seconds} deadline,
 * strict server message validation, bounded queues, and integrated {@link FilterEngine}.
 */
public final class OpenWatchStream implements AutoCloseable {
    public static final int MAX_RESULT_QUEUE = 1024;
    public static final int MAX_EVENT_QUEUE = 1024;
    public static final int MAX_OUTBOUND_QUEUE = 1024;
    public static final long ACK_INTERVAL_SECONDS = 1L;
    public static final long END_DRAIN_TIMEOUT_SECONDS = 5L;
    public static final Duration WS_CONNECT_TIMEOUT = Duration.ofSeconds(15);

    private static final long ACK_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(ACK_INTERVAL_SECONDS);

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

    private sealed interface LoopEvent permits SendFrame, SendEnd, WsText, WsClosed, WsError {}
    private record SendFrame(Long seq, byte[] encoded) implements LoopEvent {}
    private record SendEnd(CountDownLatch done) implements LoopEvent {}
    private record WsText(WebSocket ws, String text) implements LoopEvent {}
    private record WsClosed(WebSocket ws, int code, String reason) implements LoopEvent {}
    private record WsError(WebSocket ws, Throwable error) implements LoopEvent {}

    private static final class ResultItem {
        static final ResultItem END = new ResultItem(null, null, true);

        final Protocol.FrameResult result;
        final OpenWatchException error;
        final boolean isEnd;

        private ResultItem(Protocol.FrameResult result, OpenWatchException error, boolean isEnd) {
            this.result = result;
            this.error = error;
            this.isEnd = isEnd;
        }

        static ResultItem ofResult(Protocol.FrameResult r) {
            return new ResultItem(r, null, false);
        }

        static ResultItem ofError(OpenWatchException e) {
            return new ResultItem(null, e, false);
        }
    }

    private static final class EventItem {
        static final EventItem END = new EventItem(null, true);

        final FilterEngine.StreamEvent event;
        final boolean isEnd;

        private EventItem(FilterEngine.StreamEvent event, boolean isEnd) {
            this.event = event;
            this.isEnd = isEnd;
        }

        static EventItem ofEvent(FilterEngine.StreamEvent e) {
            return new EventItem(e, false);
        }
    }

    private final OpenWatchClient client;
    private final HttpClient http;
    private final Protocol.CreateStreamResponse created;
    private final int fps;

    private final Object stateLock = new Object();
    private final Map<String, Long> droppedFrames = new java.util.HashMap<>();
    private final ReplayBuffer replay = new ReplayBuffer();
    private final FilterEngine engine;
    private long nextImageSeq;
    private final long startedNanos = System.nanoTime();
    private final Map<Long, Long> timestamps = new java.util.HashMap<>();
    private long lastMs = -1;

    private long elapsedMs() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
    }

    private void recordTime(long seq, long tMs) {
        lastMs = tMs;
        timestamps.put(seq, tMs);
        timestamps.remove(seq - ReplayBuffer.DEFAULT_MAX_BUFFER_FRAMES);
    }
    private int outboundQueued;
    private Double maxFps;
    private Long lastPacedNanos;
    private volatile State state = State.OPEN;
    private volatile OpenWatchException lastError;
    private volatile boolean closeInitiated;
    private volatile boolean workerExited;

    private final Object closeMonitor = new Object();
    private final CountDownLatch closeCompleteLatch = new CountDownLatch(1);
    private final LinkedBlockingQueue<LoopEvent> loopQueue = new LinkedBlockingQueue<>();
    private final BlockingQueue<ResultItem> resultQueue = new ArrayBlockingQueue<>(MAX_RESULT_QUEUE + 2);
    private final ArrayBlockingQueue<EventItem> eventQueue = new ArrayBlockingQueue<>(MAX_EVENT_QUEUE + 64);
    private final Thread workerThread;

    private OpenWatchStream(
            OpenWatchClient client,
            HttpClient http,
            Protocol.StreamConfig config,
            Protocol.CreateStreamResponse created,
            FilterEngine engine,
            WebSocket initialWs,
            long initialServerAck
    ) {
        this.client = client;
        this.http = http;
        this.created = created;
        this.fps = Math.max(1, config.fps());
        this.engine = engine;
        this.replay.applyServerAck(initialServerAck);
        this.workerThread = new Thread(() -> runLoop(initialWs), "openwatch-ws-" + created.id());
        this.workerThread.setDaemon(true);
        this.workerThread.start();
    }

    static OpenWatchStream attach(
            OpenWatchClient client,
            HttpClient http,
            Protocol.StreamConfig config,
            Protocol.CreateStreamResponse created,
            FilterEngine engine
    ) {
        String url = buildWsAttachUrl(created.wsUrl(), created.token(), 0L);
        LinkedBlockingQueue<LoopEvent> stagingQueue = new LinkedBlockingQueue<>();
        CompletableFuture<LoopEvent> initialMsg = new CompletableFuture<>();
        StreamListener listener = new StreamListener(stagingQueue, initialMsg);

        WebSocket ws = connectWebSocket(http, url, listener, WS_CONNECT_TIMEOUT);

        // P5: Wait for initial server ack (ws_initial_ack) before transitioning connecting -> open.
        LoopEvent first;
        try {
            first = initialMsg.get(WS_CONNECT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            initialMsg.cancel(true);
            closeQuietly(ws);
            throw new OpenWatchException(
                    OpenWatchException.ErrorCode.TRANSPORT,
                    "timed out waiting for initial server ack",
                    e
            );
        } catch (InterruptedException e) {
            initialMsg.cancel(true);
            closeQuietly(ws);
            Thread.currentThread().interrupt();
            throw new OpenWatchException(
                    OpenWatchException.ErrorCode.TRANSPORT,
                    "interrupted waiting for initial server ack",
                    e
            );
        } catch (ExecutionException e) {
            closeQuietly(ws);
            Throwable cause = e.getCause();
            throw new OpenWatchException(
                    OpenWatchException.ErrorCode.TRANSPORT,
                    "failed waiting for initial server ack: " + (cause != null ? cause.getMessage() : e.getMessage()),
                    cause != null ? cause : e
            );
        }

        long initialServerAck;
        if (first instanceof WsText wt) {
            try {
                Map<String, Object> msg = Json.parseObject(wt.text());
                String type = Json.asString(msg.get("type"));
                if (!"ack".equals(type)) {
                    throw new OpenWatchException(
                            OpenWatchException.ErrorCode.PROTOCOL,
                            "expected initial server ack, got message type '" + type + "'"
                    );
                }
                Long seqObj = Json.asLong(msg.get("seq"));
                if (seqObj == null || seqObj < 0L) {
                    throw new OpenWatchException(
                            OpenWatchException.ErrorCode.PROTOCOL,
                            "initial server ack missing valid seq"
                    );
                }
                initialServerAck = seqObj;
            } catch (OpenWatchException e) {
                closeQuietly(ws);
                throw e;
            }
        } else if (first instanceof WsClosed wc) {
            closeQuietly(ws);
            throw OpenWatchException.fromWsClose(wc.code(), wc.reason());
        } else if (first instanceof WsError we) {
            closeQuietly(ws);
            Throwable err = we.error();
            throw new OpenWatchException(
                    OpenWatchException.ErrorCode.TRANSPORT,
                    "WebSocket error before initial ack: " + (err != null ? err.getMessage() : "unknown"),
                    err
            );
        } else {
            closeQuietly(ws);
            throw new OpenWatchException(
                    OpenWatchException.ErrorCode.PROTOCOL,
                    "unexpected event before initial server ack"
            );
        }

        OpenWatchStream stream = new OpenWatchStream(client, http, config, created, engine, ws, initialServerAck);
        listener.bindTarget(stream.loopQueue);
        return stream;
    }

    public String streamId() {
        return created.id();
    }

    public int fps() {
        return fps;
    }

    /**
     * Current connection state machine state.
     */
    public State state() {
        return state;
    }

    /**
     * Terminal error if the stream entered {@link State#FAILED}, or empty otherwise.
     */
    public Optional<OpenWatchException> lastError() {
        return Optional.ofNullable(lastError);
    }

    public void setMaxFps(Double maxFps) {
        if (maxFps != null && (!Double.isFinite(maxFps) || maxFps <= 0.0)) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                    "maxFps must be finite and > 0, got " + maxFps);
        }
        synchronized (stateLock) {
            this.maxFps = maxFps;
        }
    }

    public boolean shouldSend() {
        synchronized (stateLock) {
            if (maxFps == null || lastPacedNanos == null) {
                return true;
            }
            double elapsedS = (System.nanoTime() - lastPacedNanos) / 1e9;
            return elapsedS >= (1.0 / maxFps) - 1e-6;
        }
    }

    /**
     * Push one raw VP9 frame (frame 0 must be a keyframe).
     *
     * <p>Never drops already-encoded VP9 frames due to {@code maxFps} pacing (call {@link #shouldSend()}
     * before encoding instead). Sequence assignment and outbound queueing occur atomically under the
     * same lock so concurrent callers never emit out-of-order frames on the wire.
     *
     * @return Assigned sequence number.
     */
    public OptionalLong sendVp9(byte[] vp9Bytes) {
        synchronized (stateLock) {
            return sendVp9(vp9Bytes, Math.max(lastMs + 1, elapsedMs()));
        }
    }

    public OptionalLong sendVp9(byte[] vp9Bytes, long tMs) {
        synchronized (stateLock) {
            ensureSendableLocked();
            if (outboundQueued >= MAX_OUTBOUND_QUEUE) {
                throw new OpenWatchException(
                        OpenWatchException.ErrorCode.TRANSPORT,
                        "outbound queue full (max " + MAX_OUTBOUND_QUEUE + ")"
                );
            }
            if (tMs <= lastMs) {
                throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "t_ms must strictly increase");
            }
            long seq = replay.push(vp9Bytes, tMs);
            recordTime(seq, tMs);
            byte[] encoded = Vp9.encodeV2Frame(seq, vp9Bytes, tMs);
            lastPacedNanos = System.nanoTime();
            outboundQueued++;
            loopQueue.offer(new SendFrame(seq, encoded));
            return OptionalLong.of(seq);
        }
    }

    /**
     * Push one raw JPEG/PNG/WebP image frame to an ingress edge transcoder (e.g. {@code span-ingress}).
     *
     * <p>Skips local VP9 header validation and forwards raw image bytes directly.
     */
    public OptionalLong sendImage(byte[] imageBytes) {
        if (imageBytes == null || imageBytes.length == 0) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                    "image payload must not be empty");
        }
        byte[] copy = Arrays.copyOf(imageBytes, imageBytes.length);
        synchronized (stateLock) {
            ensureSendableLocked();
            if (!checkPacingLocked()) {
                return OptionalLong.empty();
            }
            if (outboundQueued >= MAX_OUTBOUND_QUEUE) {
                throw new OpenWatchException(
                        OpenWatchException.ErrorCode.TRANSPORT,
                        "outbound queue full (max " + MAX_OUTBOUND_QUEUE + ")"
                );
            }
            long seq = nextImageSeq++;
            recordTime(seq, elapsedMs());
            lastPacedNanos = System.nanoTime();
            outboundQueued++;
            loopQueue.offer(new SendFrame(null, copy));
            return OptionalLong.of(seq);
        }
    }

    /**
     * Wait for the next {@link Protocol.FrameResult}.
     *
     * @param timeoutMs timeout in milliseconds ({@code <= 0} waits indefinitely).
     * @return frame result, or empty on timeout or clean stream end.
     * @throws OpenWatchException if the stream failed with a fatal error.
     */
    public Optional<Protocol.FrameResult> receiveResult(long timeoutMs) {
        ResultItem item;
        try {
            if (timeoutMs <= 0L) {
                item = resultQueue.take();
            } else {
                item = resultQueue.poll(timeoutMs, TimeUnit.MILLISECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "interrupted waiting for result", e);
        }
        if (item == null) {
            return Optional.empty();
        }
        if (item.isEnd) {
            resultQueue.offer(ResultItem.END);
            return Optional.empty();
        }
        if (item.error != null) {
            throw item.error;
        }
        return Optional.of(item.result);
    }

    /**
     * Convenience helper returning the next frame result serialized as JSON.
     */
    public Optional<String> receiveResultJson(long timeoutMs) {
        return receiveResult(timeoutMs).map(Protocol.FrameResult::toJson);
    }

    /**
     * Wait for the next filtered {@link FilterEngine.StreamEvent}.
     *
     * <p>Returns {@link Optional#empty()} cleanly once the stream ends or fails, even when
     * {@code timeoutMs <= 0}.
     *
     * @param timeoutMs timeout in milliseconds ({@code <= 0} waits indefinitely until event or stream end).
     * @return semantic event, or empty on timeout or stream end.
     */
    public Optional<FilterEngine.StreamEvent> receiveEvent(long timeoutMs) {
        try {
            EventItem item = (timeoutMs <= 0L)
                    ? eventQueue.take()
                    : eventQueue.poll(timeoutMs, TimeUnit.MILLISECONDS);
            if (item == null) {
                return Optional.empty();
            }
            if (item.isEnd) {
                eventQueue.offer(EventItem.END);
                return Optional.empty();
            }
            return Optional.of(item.event);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "interrupted waiting for event", e);
        }
    }

    public Optional<String> receiveEventJson(long timeoutMs) {
        return receiveEvent(timeoutMs).map(FilterEngine.StreamEvent::toJson);
    }

    public Map<String, Object> values() {
        synchronized (stateLock) {
            return engine.values();
        }
    }

    public String valuesJson() {
        synchronized (stateLock) {
            return engine.valuesJson();
        }
    }

    public List<FilterEngine.StreamEvent> events() {
        synchronized (stateLock) {
            return engine.events();
        }
    }

    public String eventsJson() {
        synchronized (stateLock) {
            return engine.eventsJson();
        }
    }

    public String timelineText() {
        synchronized (stateLock) {
            return engine.timelineText();
        }
    }

    public long serverAck() {
        synchronized (stateLock) {
            return replay.serverAck();
        }
    }

    /** Cumulative ingress image drops by reason. */
    public Map<String, Long> droppedFrames() {
        synchronized (stateLock) {
            return Map.copyOf(droppedFrames);
        }
    }

    public long clientAck() {
        synchronized (stateLock) {
            return replay.clientAck();
        }
    }

    /**
     * Gracefully send {@code {"type":"end"}}, drain {@code ended}, finalize active states,
     * and delete the stream. Concurrent {@code close()} calls block until the first completes
     * its {@code DELETE /v1/streams/{id}}.
     */
    @Override
    public void close() {
        CountDownLatch done = new CountDownLatch(1);
        boolean initiator;
        synchronized (stateLock) {
            if (closeInitiated) {
                initiator = false;
            } else {
                closeInitiated = true;
                initiator = true;
                if (state != State.CLOSED && state != State.FAILED) {
                    state = State.CLOSING;
                }
                synchronized (closeMonitor) {
                    if (!workerExited) {
                        loopQueue.offer(new SendEnd(done));
                        closeMonitor.notifyAll();
                    } else {
                        done.countDown();
                    }
                }
            }
        }
        if (!initiator) {
            try {
                closeCompleteLatch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return;
        }
        try {
            try {
                done.await(END_DRAIN_TIMEOUT_SECONDS + 1L, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (workerThread.isAlive()) {
                workerThread.interrupt();
            }
            try {
                workerThread.join(2_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            try {
                client.deleteStreamBestEffort(created.id());
            } catch (RuntimeException ignored) {
                // Best-effort cleanup on close.
            }
        } finally {
            synchronized (stateLock) {
                if (state != State.FAILED) {
                    state = State.CLOSED;
                }
            }
            closeCompleteLatch.countDown();
        }
    }

    private void ensureSendableLocked() {
        if (state == State.FAILED) {
            OpenWatchException err = lastError;
            if (err != null) {
                throw err;
            }
            throw new OpenWatchException(OpenWatchException.ErrorCode.CLOSED, "stream has failed");
        }
        if (state == State.CLOSING || state == State.CLOSED || closeInitiated) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.CLOSED, "stream is closed");
        }
    }

    private boolean isStopping() {
        State s = state;
        return closeInitiated || s == State.CLOSING || s == State.CLOSED || s == State.FAILED;
    }

    private boolean checkPacingLocked() {
        if (maxFps == null || lastPacedNanos == null) {
            return true;
        }
        double elapsedS = (System.nanoTime() - lastPacedNanos) / 1e9;
        return elapsedS >= (1.0 / maxFps) - 1e-6;
    }

    private void transitionClosed() {
        synchronized (stateLock) {
            if (state != State.FAILED) {
                state = State.CLOSED;
            }
        }
    }

    private void transitionState(State next) {
        synchronized (stateLock) {
            if (state != State.CLOSED && state != State.FAILED && !closeInitiated) {
                state = next;
            }
        }
    }

    private void failStream(OpenWatchException err) {
        boolean firstFailure;
        synchronized (stateLock) {
            firstFailure = (state != State.FAILED);
            if (firstFailure) {
                lastError = err;
                state = State.FAILED;
            }
        }
        if (firstFailure) {
            enqueueTerminalResult(ResultItem.ofError(err));
        }
    }

    private void enqueueResult(Protocol.FrameResult fr) {
        while (resultQueue.size() >= MAX_RESULT_QUEUE) {
            resultQueue.poll();
        }
        resultQueue.offer(ResultItem.ofResult(fr));
    }

    private void enqueueTerminalResult(ResultItem item) {
        while (!resultQueue.offer(item)) {
            ResultItem dropped = resultQueue.poll();
            if (dropped != null && (dropped.error != null || dropped.isEnd)) {
                // Never drop an existing terminal error or END sentinel.
                resultQueue.offer(dropped);
                break;
            }
        }
    }

    private void enqueueEvent(FilterEngine.StreamEvent ev) {
        while (eventQueue.size() >= MAX_EVENT_QUEUE) {
            eventQueue.poll();
        }
        eventQueue.offer(EventItem.ofEvent(ev));
    }

    private void enqueueTerminalEvent(FilterEngine.StreamEvent ev) {
        while (!eventQueue.offer(EventItem.ofEvent(ev))) {
            eventQueue.poll();
        }
    }

    private void enqueueEventEnd() {
        while (!eventQueue.offer(EventItem.END)) {
            eventQueue.poll();
        }
    }

    private void runLoop(WebSocket initialWs) {
        WebSocket currentWs = initialWs;
        long lastAckTickNanos = System.nanoTime();
        long lastSentAck = 0L;
        long imageBase = 0L;
        CountDownLatch endingLatch = null;
        long endDeadlineNanos = 0L;
        boolean reconnecting = false;
        Long reconnectDeadlineNanos = null;
        long lastAttachedNanos = System.nanoTime();
        long preDropServerAck = 0L;
        long preDropClientAck = 0L;
        Long replayedUpTo = null;
        long holdSeconds = Math.max(1L, created.holdSeconds());
        long holdNanos = TimeUnit.SECONDS.toNanos(holdSeconds);

        try {
            while (true) {
                if (reconnecting) {
                    if (isStopping() || endingLatch != null) {
                        break;
                    }
                    transitionState(State.RECONNECTING);
                    if (reconnectDeadlineNanos != null
                            && (System.nanoTime() - lastAttachedNanos) >= holdNanos) {
                        reconnectDeadlineNanos = null;
                    }
                    if (reconnectDeadlineNanos == null) {
                        reconnectDeadlineNanos = System.nanoTime() + holdNanos;
                        synchronized (stateLock) {
                            preDropServerAck = replay.serverAck();
                            preDropClientAck = replay.clientAck();
                        }
                    }
                    closeQuietly(currentWs);
                    currentWs = null;

                    int attempt = 0;
                    boolean reconnected = false;
                    boolean cleanEnded = false;
                    OpenWatchException fatalErr = null;

                    while (System.nanoTime() < reconnectDeadlineNanos && !isStopping()) {
                        attempt++;
                        long backoffMs = Math.min(3_000L, 100L * (1L << Math.min(attempt, 5)));
                        long remainingMs = Math.max(0L, TimeUnit.NANOSECONDS.toMillis(reconnectDeadlineNanos - System.nanoTime()));
                        long sleepMs = Math.min(backoffMs, remainingMs);
                        if (sleepMs > 0L) {
                            sleepInterruptible(sleepMs);
                        }
                        if (isStopping() || System.nanoTime() >= reconnectDeadlineNanos) {
                            break;
                        }

                        long clientAck;
                        synchronized (stateLock) {
                            clientAck = replay.clientAck();
                        }
                        String reconnectUrl = buildWsAttachUrl(created.wsUrl(), created.token(), clientAck);
                        if (imageBase > 0) {
                            reconnectUrl += "&image_base=" + imageBase + "&image_elapsed_ms=" + elapsedMs();
                        }
                        CompletableFuture<LoopEvent> firstMsg = new CompletableFuture<>();
                        StreamListener listener = new StreamListener(loopQueue, firstMsg);

                        WebSocket newWs;
                        try {
                            long connectRemainMs = Math.max(500L, Math.min(
                                    WS_CONNECT_TIMEOUT.toMillis(),
                                    TimeUnit.NANOSECONDS.toMillis(reconnectDeadlineNanos - System.nanoTime())
                            ));
                            newWs = connectWebSocket(http, reconnectUrl, listener, Duration.ofMillis(connectRemainMs));
                        } catch (OpenWatchException e) {
                            if (!e.isRetryable()) {
                                fatalErr = e;
                                break;
                            }
                            continue;
                        }

                        // Wait for server's initial ack (or permanent close code) on the new socket.
                        LoopEvent first;
                        try {
                            long waitMs = Math.max(100L, Math.min(
                                    5_000L,
                                    TimeUnit.NANOSECONDS.toMillis(reconnectDeadlineNanos - System.nanoTime())
                            ));
                            first = firstMsg.get(waitMs, TimeUnit.MILLISECONDS);
                        } catch (TimeoutException | ExecutionException e) {
                            firstMsg.cancel(true);
                            closeQuietly(newWs);
                            continue;
                        } catch (InterruptedException e) {
                            firstMsg.cancel(true);
                            Thread.currentThread().interrupt();
                            closeQuietly(newWs);
                            break;
                        }

                        if (first instanceof WsText wt) {
                            Map<String, Object> msg;
                            try {
                                msg = Json.parseObject(wt.text());
                            } catch (OpenWatchException e) {
                                closeQuietly(newWs);
                                fatalErr = e;
                                break;
                            }
                            String type = Json.asString(msg.get("type"));
                            if ("ack".equals(type)) {
                                Long ackSeqObj = Json.asLong(msg.get("seq"));
                                if (ackSeqObj == null || ackSeqObj < 0L) {
                                    closeQuietly(newWs);
                                    fatalErr = new OpenWatchException(
                                            OpenWatchException.ErrorCode.PROTOCOL,
                                            "reattach server ack missing valid seq"
                                    );
                                    break;
                                }
                                long ackSeq = ackSeqObj;
                                List<byte[]> toReplay = new ArrayList<>();
                                Long maxSeq = null;
                                synchronized (stateLock) {
                                    replay.applyServerAck(ackSeq);
                                    List<ReplayBuffer.BufferedFrame> frames = replay.framesFrom(ackSeq);
                                    for (ReplayBuffer.BufferedFrame f : frames) {
                                        toReplay.add(Vp9.encodeV2Frame(f.seq(), f.vp9(), f.tMs()));
                                        maxSeq = f.seq();
                                    }
                                }
                                boolean sendOk = true;
                                for (byte[] encoded : toReplay) {
                                    if (!sendBinarySync(newWs, encoded)) {
                                        sendOk = false;
                                        break;
                                    }
                                }
                                if (sendOk) {
                                    currentWs = newWs;
                                    lastAttachedNanos = System.nanoTime();
                                    if (maxSeq != null) {
                                        replayedUpTo = (replayedUpTo == null) ? maxSeq : Math.max(replayedUpTo, maxSeq);
                                    }
                                    // P3: Only reset persistent deadline if forward progress was made.
                                    if (ackSeq > preDropServerAck) {
                                        reconnectDeadlineNanos = null;
                                    }
                                    transitionState(State.OPEN);
                                    reconnected = true;
                                    break;
                                } else {
                                    closeQuietly(newWs);
                                }
                            } else if ("ended".equals(type)) {
                                closeQuietly(newWs);
                                transitionClosed();
                                cleanEnded = true;
                                break;
                            } else {
                                closeQuietly(newWs);
                                fatalErr = new OpenWatchException(
                                        OpenWatchException.ErrorCode.PROTOCOL,
                                        "unexpected server message during reattach: " + type
                                );
                                break;
                            }
                        } else if (first instanceof WsClosed wc) {
                            closeQuietly(newWs);
                            CloseCodes.CloseAction action = CloseCodes.classify(wc.code());
                            if (action == CloseCodes.CloseAction.CLEAN_END) {
                                transitionClosed();
                                cleanEnded = true;
                                break;
                            }
                            if (!action.isRetryable()) {
                                fatalErr = OpenWatchException.fromWsClose(wc.code(), wc.reason());
                                break;
                            }
                            // Retryable close code: continue against persistent deadline.
                        } else {
                            // WsError: retry against persistent deadline.
                            closeQuietly(newWs);
                        }
                    }

                    if (fatalErr != null) {
                        failStream(fatalErr);
                        break;
                    }
                    if (cleanEnded || isStopping()) {
                        transitionClosed();
                        break;
                    }
                    if (!reconnected) {
                        failStream(new OpenWatchException(
                                OpenWatchException.ErrorCode.TRANSPORT,
                                "failed to reconnect within hold_seconds (" + holdSeconds + "s)"
                        ));
                        break;
                    }
                    reconnecting = false;
                }

                // Periodic client -> server ack every 1 second.
                long now = System.nanoTime();
                if (endingLatch == null && currentWs != null && (now - lastAckTickNanos >= ACK_INTERVAL_NANOS)) {
                    lastAckTickNanos = now;
                    long curAck;
                    synchronized (stateLock) {
                        curAck = replay.clientAck();
                    }
                    if (curAck > lastSentAck) {
                        if (sendTextSync(currentWs, Protocol.encodeClientAck(curAck))) {
                            lastSentAck = curAck;
                        } else {
                            reconnecting = true;
                            continue;
                        }
                    }
                }

                if (endingLatch != null && System.nanoTime() >= endDeadlineNanos) {
                    transitionClosed();
                    break;
                }

                LoopEvent ev;
                try {
                    ev = loopQueue.poll(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                if (ev == null) {
                    continue;
                }

                if (ev instanceof SendFrame sf) {
                    synchronized (stateLock) {
                        outboundQueued = Math.max(0, outboundQueued - 1);
                    }
                    if (endingLatch != null) {
                        continue;
                    }
                    // Skip queued frames already sent during reconnect replay.
                    if (sf.seq() != null && replayedUpTo != null && sf.seq() <= replayedUpTo) {
                        continue;
                    }
                    if (sf.seq() == null) imageBase++;
                    if (currentWs == null || !sendBinarySync(currentWs, sf.encoded())) {
                        reconnecting = true;
                    }
                } else if (ev instanceof SendEnd se) {
                    endingLatch = se.done();
                    endDeadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(END_DRAIN_TIMEOUT_SECONDS);
                    if (currentWs == null || !sendTextSync(currentWs, Protocol.encodeClientEnd())) {
                        throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "failed to send end");
                    }
                } else if (ev instanceof WsText wt) {
                    if (wt.ws() != currentWs) {
                        continue;
                    }
                    Map<String, Object> msg = Json.parseObject(wt.text());
                    String type = Json.asString(msg.get("type"));
                    if (type == null || type.isEmpty()) {
                        throw new OpenWatchException(
                                OpenWatchException.ErrorCode.PROTOCOL,
                                "server message missing string 'type'"
                        );
                    }
                    if ("ack".equals(type)) {
                        Long seq = Json.asLong(msg.get("seq"));
                        if (seq == null || seq < 0L) {
                            throw new OpenWatchException(
                                    OpenWatchException.ErrorCode.PROTOCOL,
                                    "server ack message missing valid seq"
                            );
                        }
                        synchronized (stateLock) {
                            replay.applyServerAck(seq);
                        }
                        if (reconnectDeadlineNanos != null && seq > preDropServerAck) {
                            reconnectDeadlineNanos = null;
                        }
                    } else if ("dropped".equals(type)) {
                        Long count = Json.asLong(msg.get("count"));
                        if (count == null || count <= 0 || !(msg.get("reason") instanceof String reason)) {
                            throw new OpenWatchException(OpenWatchException.ErrorCode.PROTOCOL, "invalid dropped notification");
                        }
                        synchronized (stateLock) {
                            droppedFrames.merge(reason, count, Long::sum);
                        }
                    } else if ("result".equals(type)) {
                        Protocol.FrameResult parsed = Protocol.FrameResult.fromMap(msg);
                        long seq = parsed.seq();
                        double roundedT;
                        synchronized (stateLock) {
                            long input = parsed.clientSeq() == null ? seq : parsed.clientSeq();
                            roundedT = timestamps.getOrDefault(input, elapsedMs()) / 1000.0;
                        }
                        Protocol.FrameResult fr = new Protocol.FrameResult(
                                seq, roundedT, parsed.answers(), parsed.error(), parsed.latencyMs(), parsed.clientSeq()
                        );

                        List<FilterEngine.StreamEvent> emitted;
                        synchronized (stateLock) {
                            // P4: Drop duplicate / already-acknowledged results before delivery and filtering.
                            if (seq < replay.clientAck()) {
                                continue;
                            }
                            replay.recordResultReceived(seq);
                            emitted = engine.processFrame(fr);
                            if (reconnectDeadlineNanos != null && replay.clientAck() > preDropClientAck) {
                                reconnectDeadlineNanos = null;
                            }
                        }
                        for (FilterEngine.StreamEvent se : emitted) {
                            enqueueEvent(se);
                        }
                        enqueueResult(fr);
                    } else if ("ended".equals(type)) {
                        transitionClosed();
                        break;
                    } else if ("error".equals(type)) {
                        String detail = Json.asString(msg.get("message"));
                        if (detail == null) {
                            detail = Json.asString(msg.get("error"));
                        }
                        throw new OpenWatchException(
                                OpenWatchException.ErrorCode.PROTOCOL,
                                detail != null ? detail : "server error message"
                        );
                    }
                    // N7: Unknown server message types (e.g. future "stats" frames) are ignored cleanly.
                } else if (ev instanceof WsClosed wc) {
                    if (wc.ws() != currentWs) {
                        continue;
                    }
                    CloseCodes.CloseAction action = CloseCodes.classify(wc.code());
                    if ((endingLatch != null || isStopping()) && action != CloseCodes.CloseAction.CLEAN_END) {
                        throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT,
                                "WebSocket closed during drain (" + wc.code() + ")");
                    }
                    if (action == CloseCodes.CloseAction.CLEAN_END) {
                        transitionClosed();
                        break;
                    }
                    if (action.isRetryable()) {
                        reconnecting = true;
                    } else {
                        failStream(OpenWatchException.fromWsClose(wc.code(), wc.reason()));
                        break;
                    }
                } else if (ev instanceof WsError we) {
                    if (we.ws() != currentWs) {
                        continue;
                    }
                    if (endingLatch != null || isStopping()) {
                        throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "connection lost during drain");
                    }
                    reconnecting = true;
                }
            }
        } catch (OpenWatchException e) {
            failStream(e);
        } catch (Exception e) {
            failStream(new OpenWatchException(
                    OpenWatchException.ErrorCode.PROTOCOL,
                    "stream worker failed: " + e.getMessage(),
                    e
            ));
        } finally {
            transitionClosed();
            closeQuietly(currentWs);
            List<FilterEngine.StreamEvent> finalEvents;
            synchronized (stateLock) {
                outboundQueued = 0;
                finalEvents = engine.finish("stream_ended");
            }
            for (FilterEngine.StreamEvent ev : finalEvents) {
                enqueueTerminalEvent(ev);
            }
            enqueueEventEnd();
            enqueueTerminalResult(ResultItem.END);
            synchronized (closeMonitor) {
                workerExited = true;
                if (endingLatch != null) {
                    endingLatch.countDown();
                }
                LoopEvent leftover;
                while ((leftover = loopQueue.poll()) != null) {
                    if (leftover instanceof SendEnd se) {
                        se.done().countDown();
                    }
                }
                closeMonitor.notifyAll();
            }
        }
    }

    private void sleepInterruptible(long ms) {
        synchronized (closeMonitor) {
            if (isStopping()) return;
            try {
                closeMonitor.wait(ms);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static boolean sendBinarySync(WebSocket ws, byte[] data) {
        try {
            ws.sendBinary(ByteBuffer.wrap(data), true).get(10, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    private static boolean sendTextSync(WebSocket ws, String text) {
        try {
            ws.sendText(text, true).get(10, TimeUnit.SECONDS);
            return true;
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    private static void closeQuietly(WebSocket ws) {
        if (ws == null) return;
        try {
            if (!ws.isOutputClosed()) {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "").get(1, TimeUnit.SECONDS);
            }
        } catch (Exception ignored) {
            try {
                ws.abort();
            } catch (Exception ignored2) {
                // ignore
            }
        }
    }

    private static WebSocket connectWebSocket(
            HttpClient http,
            String url,
            WebSocket.Listener listener,
            Duration timeout
    ) {
        CompletableFuture<WebSocket> future = http.newWebSocketBuilder()
                .connectTimeout(timeout)
                .buildAsync(URI.create(url), listener);
        return awaitWebSocketFuture(future, timeout.toMillis() + 2000L);
    }

    static WebSocket awaitWebSocketFuture(CompletableFuture<WebSocket> future, long timeoutMs) {
        AtomicBoolean timedOut = new AtomicBoolean(false);
        AtomicBoolean closedOnAbort = new AtomicBoolean(false);
        future.whenComplete((ws, err) -> {
            if (ws != null && timedOut.get() && closedOnAbort.compareAndSet(false, true)) {
                closeQuietly(ws);
            }
        });
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            timedOut.set(true);
            WebSocket late = (!future.isCompletedExceptionally() && !future.isCancelled())
                    ? future.getNow(null)
                    : null;
            if (late != null && closedOnAbort.compareAndSet(false, true)) {
                closeQuietly(late);
            }
            Thread.currentThread().interrupt();
            throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "WebSocket connect interrupted", e);
        } catch (TimeoutException e) {
            timedOut.set(true);
            WebSocket late = (!future.isCompletedExceptionally() && !future.isCancelled())
                    ? future.getNow(null)
                    : null;
            if (late != null && closedOnAbort.compareAndSet(false, true)) {
                closeQuietly(late);
            }
            throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "WebSocket connect timed out", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof WebSocketHandshakeException whe && whe.getResponse() != null) {
                int status = whe.getResponse().statusCode();
                throw OpenWatchException.fromHttp(status, "WebSocket handshake failed with HTTP " + status);
            }
            throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT,
                    "WebSocket connect failed: " + (cause != null ? cause.getMessage() : e.getMessage()),
                    cause != null ? cause : e);
        }
    }

    static String buildWsAttachUrl(String wsUrl, String token, long ack) {
        if (wsUrl == null || (!wsUrl.startsWith("ws://") && !wsUrl.startsWith("wss://"))) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                    "invalid ws_url '" + wsUrl + "'");
        }
        String encToken = URLEncoder.encode(token != null ? token : "", StandardCharsets.UTF_8).replace("+", "%20");
        String sep = wsUrl.contains("?") ? "&" : "?";
        return wsUrl + sep + "token=" + encToken + "&ack=" + ack;
    }

    private static final class StreamListener implements WebSocket.Listener {
        private final StringBuilder textBuf = new StringBuilder();
        private final CompletableFuture<LoopEvent> firstMsg;
        private final LinkedBlockingQueue<LoopEvent> staging;
        private volatile LinkedBlockingQueue<LoopEvent> target;

        StreamListener(LinkedBlockingQueue<LoopEvent> queue, CompletableFuture<LoopEvent> firstMsg) {
            this.staging = queue;
            this.target = queue;
            this.firstMsg = firstMsg;
        }

        void bindTarget(LinkedBlockingQueue<LoopEvent> realTarget) {
            synchronized (this) {
                this.target = realTarget;
                LoopEvent drained;
                while ((drained = staging.poll()) != null) {
                    realTarget.offer(drained);
                }
            }
        }

        private void emit(LoopEvent ev) {
            if (firstMsg != null && firstMsg.complete(ev)) {
                return;
            }
            synchronized (this) {
                target.offer(ev);
            }
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            textBuf.append(data);
            if (last) {
                String complete = textBuf.toString();
                textBuf.setLength(0);
                emit(new WsText(webSocket, complete));
            }
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            emit(new WsClosed(webSocket, statusCode, reason));
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            emit(new WsError(webSocket, error));
        }
    }
}
