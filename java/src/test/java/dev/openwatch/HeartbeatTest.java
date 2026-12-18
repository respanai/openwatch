package dev.openwatch;

import java.lang.reflect.Proxy;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class HeartbeatTest {
    @Test
    void silentSocketsExpireAndPongsRefreshTheDeadline() {
        var pings = new AtomicInteger();
        WebSocket ws = (WebSocket) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { WebSocket.class }, (socket, method, args) -> {
                    if (method.getName().equals("sendPing")) {
                        pings.incrementAndGet();
                        return CompletableFuture.completedFuture(socket);
                    }
                    return null;
                });
        var listener = new WebSocketTransport.StreamListener();
        long start = System.nanoTime();
        assertTrue(listener.heartbeat(ws, start));
        assertTrue(listener.heartbeat(ws, start + TimeUnit.SECONDS.toNanos(16)));
        assertEquals(1, pings.get());
        assertFalse(listener.heartbeat(ws, start + TimeUnit.SECONDS.toNanos(31)));
        listener.onPong(ws, ByteBuffer.allocate(0));
        assertTrue(listener.heartbeat(ws, System.nanoTime()));
    }
}
