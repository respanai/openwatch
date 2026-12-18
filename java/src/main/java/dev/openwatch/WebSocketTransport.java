package dev.openwatch;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

final class WebSocketTransport {
    private WebSocketTransport() {}

    sealed interface LoopEvent permits SendFrame, SendEnd, WsText, WsClosed, WsError {}
    record SendFrame(Long seq, byte[] encoded) implements LoopEvent {}
    record SendEnd(CountDownLatch done) implements LoopEvent {}
    record WsText(WebSocket ws, String text) implements LoopEvent {}
    record WsClosed(WebSocket ws, int code, String reason) implements LoopEvent {}
    record WsError(WebSocket ws, Throwable error) implements LoopEvent {}

    private static boolean send(java.util.function.Supplier<CompletableFuture<WebSocket>> action) {
        try {
            action.get().get(10, TimeUnit.SECONDS);
            return true;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception failed) {
            return false;
        }
    }

    static boolean sendBinarySync(WebSocket ws, byte[] data) {
        return send(() -> ws.sendBinary(ByteBuffer.wrap(data), true));
    }

    static boolean sendTextSync(WebSocket ws, String text) {
        return send(() -> ws.sendText(text, true));
    }

    static void closeQuietly(WebSocket ws) {
        if (ws == null) return;
        try {
            if (!ws.isOutputClosed()) {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "").get(1, TimeUnit.SECONDS);
            }
        } catch (Exception ignored) {
            if (ignored instanceof InterruptedException) Thread.currentThread().interrupt();
            try {
                ws.abort();
            } catch (Exception ignored2) {
                // ignore
            }
        }
    }

    static WebSocket connectWebSocket(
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

    record Attachment(WebSocket socket, long ack, StreamListener listener) {}

    // Stage subsequent events until the worker has accepted the socket. An ack and
    // the first result may both arrive before connectWebSocket returns.
    static Attachment connectAndAwaitAck(HttpClient http, String url, long deadline, boolean resume) {
        StreamListener listener = new StreamListener();
        long budget = Math.min(OpenWatchStream.WS_CONNECT_TIMEOUT.toNanos(), deadline - System.nanoTime());
        if (budget <= 0) throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "attach timeout");
        WebSocket ws = connectWebSocket(http, url, listener, Duration.ofNanos(budget));
        boolean accepted = false;
        try {
            while (true) {
                long remaining = deadline - System.nanoTime();
                LoopEvent first = remaining <= 0 ? null : listener.staging.poll(remaining, TimeUnit.NANOSECONDS);
                if (first == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT,
                            "timed out waiting for initial server ack");
                }
                if (first instanceof WsClosed close) {
                    if (resume && CloseCodes.classify(close.code()) == CloseCodes.CloseAction.CLEAN_END) {
                        return null;
                    }
                    throw OpenWatchException.fromWsClose(close.code(), close.reason());
                }
                if (first instanceof WsError failure) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT,
                            "WebSocket error before initial ack", failure.error());
                }
                if (first instanceof WsText text) {
                    ServerMessage message = ServerMessage.parse(text.text());
                    switch (message.type()) {
                        case "ack" -> {
                            Attachment attachment = new Attachment(ws, message.requireAck(), listener);
                            accepted = true;
                            return attachment;
                        }
                        case "ended" -> {
                            if (resume) return null;
                            throw new OpenWatchException(OpenWatchException.ErrorCode.PROTOCOL,
                                    "stream ended before initial ack");
                        }
                        case "error", "result" -> throw new OpenWatchException(OpenWatchException.ErrorCode.PROTOCOL,
                                "unexpected message before initial ack: " + message.type());
                        default -> { /* Ignore extensions during attach. */ }
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT,
                    "interrupted waiting for initial server ack", e);
        } finally {
            if (!accepted) closeQuietly(ws);
        }
    }

    static final class StreamListener implements WebSocket.Listener {
        // Listener callbacks update read activity even when the delivery queue is busy.
        private volatile long lastRead = System.nanoTime();
        private long lastPing = lastRead;

        boolean heartbeat(WebSocket socket, long now) {
            if (now - lastRead >= TimeUnit.SECONDS.toNanos(30)) return false;
            if (now - lastPing < TimeUnit.SECONDS.toNanos(15)) return true;
            lastPing = now;
            return send(() -> socket.sendPing(ByteBuffer.allocate(0)));
        }

        private final StringBuilder textBuf = new StringBuilder();
        private final LinkedBlockingQueue<LoopEvent> staging = new LinkedBlockingQueue<>();
        private LinkedBlockingQueue<LoopEvent> target = staging;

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
            lastRead = System.nanoTime();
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
            lastRead = System.nanoTime();
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
            lastRead = System.nanoTime();
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
            lastRead = System.nanoTime();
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
