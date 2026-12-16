package dev.openwatch;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;

/**
 * Pure-Java 17 HTTP and WebSocket client for the OpenWatch Span-03 v3 API ({@code /v1/streams}).
 *
 * <p>Uses only {@link java.net.http.HttpClient} and {@link java.net.http.WebSocket} with zero
 * external runtime dependencies and zero native libraries.
 */
public final class OpenWatchClient implements AutoCloseable {
    public static final Duration WS_CONNECT_TIMEOUT = Duration.ofSeconds(15);
    public static final Duration HTTP_REQUEST_TIMEOUT = Duration.ofSeconds(30);
    public static final Duration CLOSE_DELETE_TIMEOUT = Duration.ofSeconds(5);
    private static final int MAX_HTTP_ATTEMPTS = 4;
    private static final long INITIAL_RETRY_BACKOFF_MS = 200L;
    private static final long MAX_RETRY_AFTER_MS = 5_000L;

    private final String apiKey;
    private final String baseUrl;
    private final HttpClient http;

    public OpenWatchClient(String apiKey) {
        this(apiKey, null);
    }

    /** A blank or omitted base URL uses OPENWATCH_BASE_URL, then the public gateway. */
    public OpenWatchClient(String apiKey, String baseUrl) {
        String rawBase = baseUrl;
        if (rawBase == null || rawBase.isBlank()) {
            rawBase = System.getenv("OPENWATCH_BASE_URL");
        }
        rawBase = (rawBase == null || rawBase.isBlank()) ? Protocol.DEFAULT_BASE_URL : rawBase.strip();
        while (rawBase.endsWith("/")) {
            rawBase = rawBase.substring(0, rawBase.length() - 1);
        }
        if (!rawBase.startsWith("http://") && !rawBase.startsWith("https://")) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                    "baseUrl must start with http:// or https://, got '" + rawBase + "'");
        }
        this.apiKey = apiKey != null ? apiKey : "";
        this.baseUrl = rawBase;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(WS_CONNECT_TIMEOUT)
                .build();
    }

    public String baseUrl() {
        return baseUrl;
    }

    /**
     * {@code POST /v1/streams} — create a v3 stream and obtain its WebSocket URL and token.
     */
    public Protocol.CreateStreamResponse createStream(Protocol.StreamConfig config) {
        if (config == null) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "config must not be null");
        }
        config.validate();
        String url = baseUrl + "/v1/streams";
        String bodyJson = config.toJson();

        String idempotencyKey = UUID.randomUUID().toString();
        HttpRequest.Builder req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(HTTP_REQUEST_TIMEOUT)
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofString(bodyJson, StandardCharsets.UTF_8));
        applyAuth(req);

        HttpResponse<String> resp = sendWithRetry(req.build(), true);
        if (resp.statusCode() >= 400) {
            throw OpenWatchException.fromHttp(resp.statusCode(), resp.body());
        }
        return Protocol.CreateStreamResponse.fromJson(resp.body());
    }

    /**
     * {@code GET /v1/streams/{id}} — inspect stream status, last seq in/out, and delay.
     */
    public Protocol.StreamStatus getStream(String streamId) {
        if (streamId == null || streamId.isBlank()) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "streamId must not be empty");
        }
        String url = baseUrl + "/v1/streams/" + encodePathSegment(streamId);
        HttpRequest.Builder req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(HTTP_REQUEST_TIMEOUT)
                .GET();
        applyAuth(req);

        HttpResponse<String> resp = sendWithRetry(req.build(), false);
        if (resp.statusCode() >= 400) {
            throw OpenWatchException.fromHttp(resp.statusCode(), resp.body());
        }
        return Protocol.StreamStatus.fromJson(resp.body());
    }

    /**
     * {@code DELETE /v1/streams/{id}} — end the stream (404 is treated as already ended).
     */
    public void deleteStream(String streamId) {
        if (streamId == null || streamId.isBlank()) {
            return;
        }
        String url = baseUrl + "/v1/streams/" + encodePathSegment(streamId);
        HttpRequest.Builder req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(HTTP_REQUEST_TIMEOUT)
                .DELETE();
        applyAuth(req);

        HttpResponse<String> resp = sendWithRetry(req.build(), false);
        int status = resp.statusCode();
        if (status >= 400 && status != 404) {
            throw OpenWatchException.fromHttp(status, resp.body());
        }
    }

    /**
     * Single best-effort {@code DELETE /v1/streams/{id}} with a short timeout and no retry loop,
     * used during {@link OpenWatchStream#close()} and attach-failure cleanup.
     */
    void deleteStreamBestEffort(String streamId) {
        if (streamId == null || streamId.isBlank()) {
            return;
        }
        String url = baseUrl + "/v1/streams/" + encodePathSegment(streamId);
        HttpRequest.Builder req = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(CLOSE_DELETE_TIMEOUT)
                .DELETE();
        applyAuth(req);

        try {
            http.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException ignored) {
            // Best-effort cleanup; never retry or block close().
        }
    }

    /**
     * Create a stream via {@code POST /v1/streams} and attach to its v3 WebSocket.
     */
    public OpenWatchStream connect(Protocol.StreamConfig config) {
        return connect(config, Map.of());
    }

    /**
     * Create a stream via {@code POST /v1/streams} and attach to its v3 WebSocket with client-side filters.
     */
    public OpenWatchStream connect(
            Protocol.StreamConfig config,
            Map<String, FilterEngine.FilterOptions> filters
    ) {
        if (config == null) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "config must not be null");
        }
        config.validate();
        FilterEngine engine = new FilterEngine(config.questions(), filters);
        Protocol.CreateStreamResponse created = createStream(config);
        try {
            return OpenWatchStream.attach(this, http, config, created, engine);
        } catch (RuntimeException err) {
            try {
                deleteStreamBestEffort(created.id());
            } catch (RuntimeException ignored) {
                // Best-effort cleanup on attach failure.
            }
            throw err;
        }
    }

    /**
     * Convenience overload accepting JSON strings for config and optional filters.
     */
    public OpenWatchStream connect(String configJson) {
        return connect(configJson, null);
    }

    /**
     * Convenience overload accepting JSON strings for config and filters.
     */
    public OpenWatchStream connect(String configJson, String filtersJson) {
        Protocol.StreamConfig config = Protocol.StreamConfig.fromJson(configJson);
        Map<String, FilterEngine.FilterOptions> filters = FilterEngine.FilterOptions.parseFilterMapJson(filtersJson);
        return connect(config, filters);
    }

    @Override
    public void close() {
        // java.net.http.HttpClient does not require explicit closing on JDK 17.
    }

    private void applyAuth(HttpRequest.Builder req) {
        if (!apiKey.isEmpty()) {
            req.header("Authorization", "Bearer " + apiKey);
        }
    }

    private static boolean isCreateRetryableStatus(int status) {
        return status == 429 || status == 503;
    }

    private HttpResponse<String> sendWithRetry(HttpRequest request, boolean createMode) {
        OpenWatchException lastTransportErr = null;
        for (int attempt = 1; attempt <= MAX_HTTP_ATTEMPTS; attempt++) {
            try {
                HttpResponse<String> resp = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                int status = resp.statusCode();
                boolean retryableStatus = createMode
                        ? isCreateRetryableStatus(status)
                        : OpenWatchException.isRetryableHttpStatus(status);
                if (!retryableStatus || attempt == MAX_HTTP_ATTEMPTS) {
                    return resp;
                }
                long delayMs = computeRetryDelayMs(resp, attempt);
                sleepRetry(delayMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "HTTP request interrupted", e);
            } catch (IOException e) {
                lastTransportErr = new OpenWatchException(
                        OpenWatchException.ErrorCode.TRANSPORT,
                        "HTTP request failed: " + e.getMessage(),
                        e
                );
                if (createMode || attempt == MAX_HTTP_ATTEMPTS) {
                    throw lastTransportErr;
                }
                sleepRetry(INITIAL_RETRY_BACKOFF_MS * (1L << (attempt - 1)));
            }
        }
        throw lastTransportErr != null
                ? lastTransportErr
                : new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "HTTP request failed");
    }

    private static long computeRetryDelayMs(HttpResponse<String> resp, int attempt) {
        String retryAfter = resp.headers().firstValue("Retry-After").orElse(null);
        if (retryAfter != null && !retryAfter.isBlank()) {
            try {
                long secs = Long.parseLong(retryAfter.trim());
                if (secs >= 0L) {
                    return Math.min(MAX_RETRY_AFTER_MS, secs * 1000L);
                }
            } catch (NumberFormatException ignored) {
                // Ignore non-integer Retry-After (e.g. HTTP-date) and fall back to exponential backoff.
            }
        }
        return Math.min(MAX_RETRY_AFTER_MS, INITIAL_RETRY_BACKOFF_MS * (1L << (attempt - 1)));
    }

    private static void sleepRetry(long delayMs) {
        if (delayMs <= 0L) {
            return;
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "HTTP retry interrupted", e);
        }
    }

    private static String encodePathSegment(String segment) {
        return URLEncoder.encode(segment, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
