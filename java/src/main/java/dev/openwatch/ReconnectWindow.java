package dev.openwatch;

import java.util.concurrent.TimeUnit;

final class ReconnectWindow {
    private final long hold;
    private long attached = System.nanoTime();
    private Long deadline;
    private long server;
    private long client;

    ReconnectWindow(long seconds) {
        hold = TimeUnit.SECONDS.toNanos(Math.max(1, seconds));
    }

    long begin(ReplayBuffer replay) {
        long now = System.nanoTime();
        if (deadline == null || now - attached >= hold) {
            deadline = now + hold;
            server = replay.serverAck();
            client = replay.clientAck();
        }
        return deadline;
    }

    void attached(long ack) {
        attached = System.nanoTime();
        progress(0, ack);
    }

    void progress(long clientAck, long serverAck) {
        if (clientAck > client || serverAck > server) deadline = null;
    }
}
