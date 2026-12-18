package dev.openwatch;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end integration tests spawning the shared Node.js mock server
 * ({@code node ../spec/mock-server/server.mjs --port 0}) covering all canonical scenarios
 * and cross-SDK invariants.
 */
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class MockServerIntegrationTest {
    private static Process serverProcess;
    private static String baseUrl;
    private static HttpClient controlHttp;

    @BeforeAll
    static void startSharedMockServer() throws Exception {
        Path serverScript = TestSupport.resolveSpecRoot().resolve("mock-server/server.mjs");
        ProcessBuilder pb = new ProcessBuilder("node", serverScript.toString(), "--port", "0");
        pb.redirectErrorStream(false);
        serverProcess = pb.start();

        BufferedReader reader = new BufferedReader(
                new InputStreamReader(serverProcess.getInputStream(), StandardCharsets.UTF_8)
        );
        String readyLine = null;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            String line = reader.readLine();
            if (line == null) {
                break;
            }
            if (line.startsWith("READY ")) {
                readyLine = line.substring("READY ".length()).trim();
                break;
            }
        }
        assertNotNull(readyLine, "shared mock server did not print READY line");
        Map<String, Object> ready = Json.parseObject(readyLine);
        baseUrl = Json.asString(ready.get("url"));
        assertNotNull(baseUrl, "READY payload missing url");

        controlHttp = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .build();
    }

    @AfterAll
    static void stopSharedMockServer() {
        if (serverProcess != null) {
            serverProcess.destroy();
            try {
                if (!serverProcess.waitFor(3, TimeUnit.SECONDS)) {
                    serverProcess.destroyForcibly();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                serverProcess.destroyForcibly();
            }
        }
    }

    @BeforeEach
    void resetServerState() throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/_reset"))
                .POST(HttpRequest.BodyPublishers.noBody())
                .timeout(Duration.ofSeconds(5))
                .build();
        HttpResponse<String> resp = controlHttp.send(req, HttpResponse.BodyHandlers.ofString());
        assertEquals(204, resp.statusCode(), "failed to reset mock server");
    }

    private static Map<String, Object> inspectStream(String streamId) throws IOException, InterruptedException {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/_inspect/" + streamId))
                .GET()
                .timeout(Duration.ofSeconds(5))
                .build();
        HttpResponse<String> resp = controlHttp.send(req, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, resp.statusCode(), "inspect failed for " + streamId);
        return Json.parseObject(resp.body());
    }

    private static Protocol.StreamConfig configFor(String scenario, Map<String, Object> extraMeta) {
        Map<String, Object> meta = new java.util.LinkedHashMap<>();
        meta.put("scenario", scenario);
        if (extraMeta != null) {
            meta.putAll(extraMeta);
        }
        return Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?"),
                Protocol.Question.count("people", "how many people?"),
                Protocol.Question.choice("light", "traffic light", "red", "green"),
                Protocol.Question.moment("spill", "did a spill happen?"),
                Protocol.Question.points("hands", "where are the hands?", false),
                Protocol.Question.boxes("cars", "where are the cars?", false)
        ).withRes(640).withMetadata(meta);
    }

    @Test
    void scenarioNormalAllKindsFiltersAndCleanClose() throws Exception {
        Protocol.StreamConfig config = configFor("normal", null);
        Map<String, FilterEngine.FilterOptions> filters = Map.of(
                "door", FilterEngine.FilterOptions.defaults().debounce(0.0)
        );
        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1, 2});
        byte[] delta = Vp9Fixtures.syntheticDelta(new byte[]{3, 4});

        String streamId;
        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl)) {
            OpenWatchStream stream = client.connect(config, filters);
            streamId = stream.streamId();
            assertEquals(OpenWatchStream.State.OPEN, stream.state());
            assertTrue(stream.lastError().isEmpty());

            assertEquals(0L, stream.sendVp9(kf, 0L));
            assertThrows(OpenWatchException.class, () -> stream.sendVp9(delta, 0L));
            assertEquals(1L, stream.sendVp9(delta));
            assertEquals(2L, stream.sendVp9(delta));

            for (long expectedSeq = 0; expectedSeq < 3; expectedSeq++) {
                Optional<Protocol.FrameResult> r = stream.receiveResult(5_000);
                assertTrue(r.isPresent(), "expected result " + expectedSeq);
                assertEquals(expectedSeq, r.get().seq());
                assertEquals(6, r.get().answers().size());
            }

            Protocol.StreamStatus status = client.getStream(streamId);
            assertEquals(2L, status.lastSeqIn());
            assertEquals(2L, status.lastResultOut());
            assertTrue(stream.valuesJson().contains("\"door\":true"));
            assertTrue(stream.timelineText().contains("FIRED  spill"));

            stream.close();
            assertEquals(OpenWatchStream.State.CLOSED, stream.state());
            assertTrue(stream.lastError().isEmpty());

            // Sending after close must fail immediately.
            OpenWatchException sendErr = assertThrows(OpenWatchException.class, () -> stream.sendVp9(delta));
            assertEquals(OpenWatchException.ErrorCode.CLOSED, sendErr.code());

            // receiveEvent(0) and receiveResult(0) must terminate cleanly without hanging.
            while (stream.receiveEvent(0).isPresent()) {
                // drain buffered events until END sentinel
            }
            assertTrue(stream.receiveEvent(0).isEmpty());
            assertTrue(stream.receiveResult(0).isEmpty());
        }

        Map<String, Object> inspected = inspectStream(streamId);
        assertEquals(Boolean.TRUE, inspected.get("deleted"));
        assertEquals(List.of(), inspected.get("out_of_order_seqs"));
        assertEquals(List.of(), inspected.get("vp9_errors"));
    }

    @Test
    void scenarioDrop1011OnceReplaysAndZeroDuplicates() throws Exception {
        Protocol.StreamConfig config = configFor("drop_1011_once", null);
        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});
        byte[] delta = Vp9Fixtures.syntheticDelta(new byte[]{2});

        String streamId;
        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            streamId = stream.streamId();
            stream.sendVp9(kf);    // seq 0
            Optional<Protocol.FrameResult> r0 = stream.receiveResult(5_000);
            assertTrue(r0.isPresent() && r0.get().seq() == 0L);

            stream.sendVp9(delta); // seq 1 triggers 1011 drop
            Thread.sleep(50);
            stream.sendVp9(delta); // seq 2 during reconnect
            stream.sendVp9(delta); // seq 3 during reconnect

            List<Long> got = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                Optional<Protocol.FrameResult> r = stream.receiveResult(8_000);
                assertTrue(r.isPresent(), "expected result after reconnect at index " + i);
                got.add(r.get().seq());
            }
            assertEquals(List.of(1L, 2L, 3L), got);
        }

        Map<String, Object> inspected = inspectStream(streamId);
        assertTrue(Json.asLong(inspected.get("attach_count")) >= 2L);
        assertEquals(List.of(), inspected.get("post_reconnect_duplicate_seqs"));
        assertEquals(List.of(), inspected.get("out_of_order_seqs"));
        assertEquals(List.of(), inspected.get("vp9_errors"));
    }

    @Test
    void scenarioReplayDuplicateResultDropsSeqBelowClientAckP4() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.count("people", "how many people?")
        ).withRes(640).withMetadata(Map.of("scenario", "replay_duplicate_result"));

        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});
        byte[] delta = Vp9Fixtures.syntheticDelta(new byte[]{2});

        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            stream.sendVp9(kf);    // seq 0 -> answered before drop
            Optional<Protocol.FrameResult> r0 = stream.receiveResult(5_000);
            assertTrue(r0.isPresent() && r0.get().seq() == 0L);

            stream.sendVp9(delta); // seq 1 -> triggers 1011 drop; on reconnect server re-sends result seq=0!
            Thread.sleep(50);
            stream.sendVp9(delta); // seq 2

            List<Long> afterReconnect = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                Optional<Protocol.FrameResult> r = stream.receiveResult(8_000);
                assertTrue(r.isPresent(), "expected result " + i);
                afterReconnect.add(r.get().seq());
            }
            // duplicate seq=0 MUST have been dropped before delivery and filter evaluation!
            assertEquals(List.of(1L, 2L), afterReconnect);
            assertEquals(new HashSet<>(afterReconnect).size(), afterReconnect.size());
        }
    }

    @Test
    void scenarioAckThenDropLoopTerminatesAtHoldDeadlineP3() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of(
                "scenario", "ack_then_drop_loop",
                "hold_seconds", 1
        ));

        long t0 = System.nanoTime();
        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            OpenWatchException err = assertThrows(OpenWatchException.class, () -> stream.receiveResult(8_000));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

            assertEquals(OpenWatchException.ErrorCode.TRANSPORT, err.code());
            assertEquals(OpenWatchStream.State.FAILED, stream.state());
            assertTrue(stream.lastError().isPresent());
            assertTrue(elapsedMs >= 800L && elapsedMs < 6_000L,
                    "expected persistent hold_seconds=1 deadline expiry, took " + elapsedMs + "ms");
        }
    }

    @Test
    void scenarioFatalOnConnect4001FailsConnectAndDeletesStreamP5() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of("scenario", "fatal_on_connect_4001"));

        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl)) {
            OpenWatchException err = assertThrows(OpenWatchException.class, () -> client.connect(config));
            assertEquals(OpenWatchException.ErrorCode.AUTH, err.code());
            assertEquals(4001, err.wsCloseCode());
        }

        // /_reset clears streams but keeps nextId monotonic; find the single stream created in this test.
        Map<String, Object> inspected = null;
        for (int i = 1; i <= 100; i++) {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + "/_inspect/str_mock_" + i))
                    .GET()
                    .timeout(Duration.ofSeconds(5))
                    .build();
            HttpResponse<String> resp = controlHttp.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 200) {
                inspected = Json.parseObject(resp.body());
                break;
            }
        }
        assertNotNull(inspected, "expected to find created stream record in mock server");
        assertEquals("fatal_on_connect_4001", inspected.get("scenario"));
        assertEquals(Boolean.TRUE, inspected.get("deleted"),
                "connect() must DELETE created stream when initial WS attach fails");
    }

    @Test
    void scenarioCleanClose1000TransitionsClosedAndRejectsSendsP1P13P14() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of("scenario", "clean_close_1000"));

        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});
        byte[] delta = Vp9Fixtures.syntheticDelta(new byte[]{2});

        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            assertEquals(OpenWatchException.ErrorCode.TIMEOUT,
                    assertThrows(OpenWatchException.class, () -> stream.receiveResult(0)).code());
            assertEquals(OpenWatchException.ErrorCode.TIMEOUT,
                    assertThrows(OpenWatchException.class, () -> stream.receiveEvent(2)).code());
            stream.sendVp9(kf);
            stream.sendVp9(delta);

            assertTrue(stream.receiveResult(5_000).isPresent());
            assertTrue(stream.receiveResult(5_000).isPresent());
            assertTrue(stream.receiveResult(5_000).isEmpty());

            assertEquals(OpenWatchStream.State.CLOSED, stream.state());
            assertTrue(stream.lastError().isEmpty());

            // Subsequent sendVp9 must fail immediately!
            OpenWatchException sendErr = assertThrows(OpenWatchException.class, () -> stream.sendVp9(delta));
            assertEquals(OpenWatchException.ErrorCode.CLOSED, sendErr.code());

            // receiveEvent(0) must not hang after clean end.
            while (stream.receiveEvent(0).isPresent()) {
                // drain
            }
            assertTrue(stream.receiveEvent(0).isEmpty());
        }
    }

    @Test
    void scenarioBadAnswerFailsStreamWithProtocolErrorP2Jv1() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.count("people", "how many people?"),
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of("scenario", "bad_answer"));

        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});
        byte[] delta = Vp9Fixtures.syntheticDelta(new byte[]{2});

        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            stream.sendVp9(kf);

            OpenWatchException err = assertThrows(OpenWatchException.class, () -> stream.receiveResult(5_000));
            assertEquals(OpenWatchException.ErrorCode.PROTOCOL, err.code());
            assertEquals(OpenWatchStream.State.FAILED, stream.state());
            assertTrue(stream.lastError().isPresent());
            assertEquals(OpenWatchException.ErrorCode.PROTOCOL, stream.lastError().get().code());

            assertEquals(err, assertThrows(OpenWatchException.class, () -> stream.receiveResult(5_000)));
            // Sending after failure must fail immediately.
            assertThrows(OpenWatchException.class, () -> stream.sendVp9(delta));
            assertEquals(err, assertThrows(OpenWatchException.class, () -> stream.receiveEvent(0)));
        }
    }

    @Test
    void fullQueueDrainsAllFinalItemsBeforeFailure() {
        var queue = new DeliveryQueue<Integer>(1);
        var failure = new OpenWatchException(OpenWatchException.ErrorCode.PROTOCOL, "failed");
        queue.push(1);
        queue.close(failure, List.of(2, 3));
        queue.close(null, List.of());
        for (int n = 1; n <= 3; n++) assertEquals(n, queue.receive(0).orElseThrow());
        assertEquals(failure, assertThrows(OpenWatchException.class, () -> queue.receive(0)));
    }

    @Test
    void fatalCloseCodeSurvivesDrain() {
        var config = Protocol.StreamConfig.of(Protocol.Question.yesNo("door", "open?"))
                .withMetadata(Map.of("scenario", "credits_during_drain"));
        try (var client = new OpenWatchClient("test-key", baseUrl)) {
            var stream = client.connect(config);
            stream.close();
            assertEquals(OpenWatchException.ErrorCode.OUT_OF_CREDITS, stream.lastError().orElseThrow().code());
            var failure = stream.lastError().orElseThrow();
            assertEquals(failure, assertThrows(OpenWatchException.class, () -> stream.receiveResult(0)));
            assertEquals(failure, assertThrows(OpenWatchException.class, () -> stream.receiveEvent(0)));
            assertEquals(failure, assertThrows(OpenWatchException.class, () -> stream.receiveResult(0)));
        }
    }

    @Test
    void keepsBothBoxesInStreamValues() {
        var config = Protocol.StreamConfig.of(Protocol.Question.boxes("objects", "where?"))
                .withMetadata(Map.of("scenario", "two_boxes"));
        try (var client = new OpenWatchClient("test-key", baseUrl);
             var stream = client.connect(config)) {
            stream.sendVp9(Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1}));
            assertTrue(stream.receiveResult(5000).isPresent());
            assertThrows(OpenWatchException.class, () -> stream.sendImage(new byte[]{1}));
            assertEquals(2, ((List<?>) stream.values().get("objects")).size());
        }
    }

    @Test
    void rejectsDuplicateQuestionsAndInvalidFilters() {
        var door = Protocol.Question.yesNo("door", "open?");
        assertThrows(OpenWatchException.class, () -> new FilterEngine(List.of(door, door), Map.of()));
        for (double timeout : new double[]{-1, Double.NaN, Double.POSITIVE_INFINITY}) {
            var opts = new FilterEngine.FilterOptions().timeout(timeout);
            assertThrows(OpenWatchException.class, () -> new FilterEngine(List.of(door), Map.of("door", opts)));
        }
    }

    @Test
    void scenarioMalformedMessageFailsStreamWithProtocolErrorP2() throws Exception {
        for (String scenario : List.of("malformed_message", "server_error")) {
            Protocol.StreamConfig config = Protocol.StreamConfig.of(
                    Protocol.Question.yesNo("door", "is the door open?")
            ).withRes(640).withMetadata(Map.of("scenario", scenario));

            byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});

            try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
                 OpenWatchStream stream = client.connect(config)) {
                stream.sendVp9(kf);

                OpenWatchException err = assertThrows(OpenWatchException.class, () -> stream.receiveResult(5_000));
                assertEquals(OpenWatchException.ErrorCode.PROTOCOL, err.code());
                assertEquals(OpenWatchStream.State.FAILED, stream.state());
                assertTrue(stream.lastError().isPresent());
                assertEquals(err, assertThrows(OpenWatchException.class, () -> stream.receiveEvent(0)));
            }
        }
    }

    @Test
    void scenarioColdStart429RetriesAndSucceedsP9() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of(
                "scenario", "cold_start_429",
                "cold_start_key", "java-p9-test"
        ));

        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});

        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            assertEquals(OpenWatchStream.State.OPEN, stream.state());
            stream.sendVp9(kf);
            Optional<Protocol.FrameResult> r0 = stream.receiveResult(5_000);
            assertTrue(r0.isPresent() && r0.get().seq() == 0L);
        }
    }

    @Test
    void scenarioPermanent4001OnReconnectFailsFastP16() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of(
                "scenario", "permanent_4001_on_reconnect",
                "hold_seconds", 60
        ));

        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});

        long t0 = System.nanoTime();
        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            stream.sendVp9(kf);
            OpenWatchException err = assertThrows(OpenWatchException.class, () -> stream.receiveResult(6_000));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

            assertEquals(OpenWatchException.ErrorCode.AUTH, err.code());
            assertEquals(4001, err.wsCloseCode());
            assertEquals(OpenWatchStream.State.FAILED, stream.state());
            assertTrue(stream.lastError().isPresent());
            assertTrue(elapsedMs < 4_000L, "4001 on reconnect must fail fast, took " + elapsedMs + "ms");
        }
    }

    @Test
    void scenarioSendImageRawJpegPayload() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of("scenario", "send_image"));

        byte[] fakeJpeg = new byte[]{(byte) 0xFF, (byte) 0xD8, (byte) 0xFF, (byte) 0xE0, 0x01, 0x02, (byte) 0xFF, (byte) 0xD9};
        String streamId;
        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            streamId = stream.streamId();
            assertEquals(OptionalLong.of(0L), stream.sendImage(fakeJpeg));
            Optional<Protocol.FrameResult> r0 = stream.receiveResult(5_000);
            assertTrue(r0.isPresent() && r0.get().seq() == 0L);
        }
        Map<String, Object> inspected = inspectStream(streamId);
        assertEquals(1L, Json.asLong(inspected.get("image_count")));
    }

    @Test
    void sendVp9NeverDropsEncodedFramesDueToMaxFpsP6() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of("scenario", "normal"));

        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});
        byte[] delta = Vp9Fixtures.syntheticDelta(new byte[]{2});

        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            stream.setMaxFps(0.1); // Very slow pacing: 10s per frame
            assertEquals(0L, stream.sendVp9(kf));
            assertFalse(stream.shouldSend(), "shouldSend() should advise callers to wait before encoding");
            // Already-encoded VP9 frames passed to sendVp9 MUST still be sent (never silently dropped).
            assertEquals(1L, stream.sendVp9(delta));
            assertEquals(2L, stream.sendVp9(delta));

            for (long seq = 0; seq < 3; seq++) {
                Optional<Protocol.FrameResult> r = stream.receiveResult(5_000);
                assertTrue(r.isPresent() && r.get().seq() == seq);
            }
        }
    }

    @Test
    void concurrentSendVp9PreservesStrictWireOrderP10() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of("scenario", "normal"));

        byte[] kf = Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1});
        byte[] delta = Vp9Fixtures.syntheticDelta(new byte[]{2});

        String streamId;
        int threads = 4;
        int perThread = 25;
        int totalFrames = 1 + threads * perThread;

        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl);
             OpenWatchStream stream = client.connect(config)) {
            streamId = stream.streamId();
            assertEquals(0L, stream.sendVp9(kf));

            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < perThread; i++) {
                            stream.sendVp9(delta);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
            pool.shutdown();

            for (int i = 0; i < totalFrames; i++) {
                Optional<Protocol.FrameResult> r = stream.receiveResult(8_000);
                assertTrue(r.isPresent(), "expected result " + i);
                assertEquals((long) i, r.get().seq());
            }
        }

        Map<String, Object> inspected = inspectStream(streamId);
        assertEquals(List.of(), inspected.get("out_of_order_seqs"),
                "concurrent sendVp9 must never send frames out of order on the wire");
        assertEquals(List.of(), inspected.get("vp9_errors"));
    }

    @Test
    void concurrentCloseWaitsForDeleteJv2() throws Exception {
        Protocol.StreamConfig config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "is the door open?")
        ).withRes(640).withMetadata(Map.of("scenario", "normal"));

        String streamId;
        try (OpenWatchClient client = new OpenWatchClient("test-key", baseUrl)) {
            OpenWatchStream stream = client.connect(config);
            streamId = stream.streamId();
            stream.sendVp9(Vp9Fixtures.syntheticKeyframe(640, 360, new byte[]{1}));
            assertTrue(stream.receiveResult(5_000).isPresent());

            ExecutorService pool = Executors.newFixedThreadPool(2);
            CountDownLatch start = new CountDownLatch(1);
            Future<?> c1 = pool.submit(() -> {
                try {
                    start.await();
                    stream.close();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            Future<?> c2 = pool.submit(() -> {
                try {
                    start.await();
                    stream.close();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            start.countDown();
            c1.get(10, TimeUnit.SECONDS);
            c2.get(10, TimeUnit.SECONDS);
            pool.shutdown();

            // By the time BOTH close() calls return, DELETE must already have completed.
            Map<String, Object> inspected = inspectStream(streamId);
            assertEquals(Boolean.TRUE, inspected.get("deleted"));
        }
    }
}
