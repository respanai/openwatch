package dev.openwatch;

import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static dev.openwatch.WebSocketTransport.*;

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
            Protocol.CreateStreamResponse created,
            FilterEngine engine,
            Attachment initial,
            long initialServerAck
    ) {
        this.client = client;
        this.http = http;
        this.created = created;
        this.engine = engine;
        this.replay.applyServerAck(initialServerAck);
        this.workerThread = new Thread(() -> runLoop(initial), "openwatch-ws-" + created.id());
        this.workerThread.setDaemon(true);
    }

    static OpenWatchStream attach(
            OpenWatchClient client,
            HttpClient http,
            Protocol.CreateStreamResponse created,
            FilterEngine engine
    ) {
        String url = buildWsAttachUrl(created.wsUrl(), created.token(), 0L);
        Attachment attachment = connectAndAwaitAck(http, url, System.nanoTime() + WS_CONNECT_TIMEOUT.toNanos(), false);
        OpenWatchStream stream = new OpenWatchStream(client, http, created, engine, attachment, attachment.ack());
        attachment.listener().bindTarget(stream.loopQueue);
        stream.workerThread.start();
        return stream;
    }

    public String streamId() {
        return created.id();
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
            byte[] encoded = Vp9.packFrame(seq, vp9Bytes, tMs);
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
            if (lastError != null) throw lastError;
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
        synchronized (engine) {
            return engine.values();
        }
    }

    public String valuesJson() {
        synchronized (engine) {
            return engine.valuesJson();
        }
    }

    public List<FilterEngine.StreamEvent> events() {
        synchronized (engine) {
            return engine.events();
        }
    }

    public String eventsJson() {
        synchronized (engine) {
            return engine.eventsJson();
        }
    }

    public String timelineText() {
        synchronized (engine) {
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

    private void runLoop(Attachment initial) {
        WebSocket currentWs = initial.socket();
        StreamListener listener = initial.listener();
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
                        Attachment attachment;
                        try {
                            long deadline = Math.min(reconnectDeadlineNanos, System.nanoTime() + WS_CONNECT_TIMEOUT.toNanos());
                            attachment = connectAndAwaitAck(http, reconnectUrl, deadline, true);
                        } catch (OpenWatchException e) {
                            if (!e.isRetryable()) {
                                fatalErr = e;
                                break;
                            }
                            if (Thread.currentThread().isInterrupted()) break;
                            continue;
                        }
                        if (attachment == null) {
                            cleanEnded = true;
                            break;
                        }
                        WebSocket newWs = attachment.socket();
                        try {
                            List<ReplayBuffer.BufferedFrame> frames;
                            synchronized (stateLock) {
                                replay.applyServerAck(attachment.ack());
                                frames = replay.framesFrom(attachment.ack());
                            }
                            boolean sent = true;
                            for (ReplayBuffer.BufferedFrame frame : frames) {
                                if (isStopping() || !sendBinarySync(newWs,
                                        Vp9.packFrame(frame.seq(), frame.vp9(), frame.tMs()))) {
                                    sent = false;
                                    break;
                                }
                            }
                            if (!sent) continue;
                            if (!frames.isEmpty()) {
                                long maxSeq = frames.get(frames.size() - 1).seq();
                                replayedUpTo = replayedUpTo == null ? maxSeq : Math.max(replayedUpTo, maxSeq);
                            }
                            currentWs = newWs;
                            listener = attachment.listener();
                            listener.bindTarget(loopQueue);
                            lastAttachedNanos = System.nanoTime();
                            if (attachment.ack() > preDropServerAck) reconnectDeadlineNanos = null;
                            transitionState(State.OPEN);
                            reconnected = true;
                            break;
                        } finally {
                            if (!reconnected) closeQuietly(newWs);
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
                if (endingLatch == null && !isStopping() && !listener.heartbeat(currentWs, now)) {
                    reconnecting = true;
                    continue;
                }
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
                    ServerMessage message = ServerMessage.parse(wt.text());
                    Map<String, Object> msg = message.fields();
                    String type = message.type();
                    if ("ack".equals(type)) {
                        long seq = message.requireAck();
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
                            // Drop duplicate / already-acknowledged results before delivery and filtering.
                            if (seq < replay.clientAck()) {
                                continue;
                            }
                            replay.recordResultReceived(seq);
                            if (reconnectDeadlineNanos != null && replay.clientAck() > preDropClientAck) {
                                reconnectDeadlineNanos = null;
                            }
                        }
                        synchronized (engine) {
                            emitted = engine.processFrame(fr);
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
                    // Unknown server message types (e.g. future "stats" frames) are ignored cleanly.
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
            }
            synchronized (engine) {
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
}
