package dev.openwatch;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/** The live capacity excludes final events, which are bounded by the active signals. */
final class DeliveryQueue<T> {
    private final ArrayDeque<T> items = new ArrayDeque<>();
    private final int capacity;
    private boolean closed;
    private OpenWatchException failure;

    DeliveryQueue(int capacity) {
        this.capacity = capacity;
    }

    synchronized void push(T item) {
        if (closed) return;
        if (items.size() == capacity) items.removeFirst();
        items.addLast(item);
        notifyAll();
    }

    synchronized void close(OpenWatchException error, List<T> finalItems) {
        if (closed) return;
        items.addAll(finalItems);
        failure = error;
        closed = true;
        notifyAll();
    }

    synchronized Optional<T> receive(long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        try {
            while (items.isEmpty() && !closed) {
                if (timeoutMs < 0) {
                    wait();
                } else {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        throw new OpenWatchException(OpenWatchException.ErrorCode.TIMEOUT, "receive timed out");
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OpenWatchException(OpenWatchException.ErrorCode.TRANSPORT, "receive interrupted", e);
        }
        if (!items.isEmpty()) return Optional.of(items.removeFirst());
        if (failure != null) throw failure;
        return Optional.empty();
    }
}
