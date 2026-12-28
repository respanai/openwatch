package dev.openwatch;

import ai.respan.span03.SpanException;
import java.io.IOException;

/** Read VP9 frames with Respan's managed capture process. */
public final class Vp9Source implements AutoCloseable {
    public enum Backend { AUTO, GSTREAMER, FFMPEG }

    private final ai.respan.span03.Vp9Source delegate;

    public Vp9Source(String source) throws IOException {
        this(source, Backend.AUTO, 5, 640, 10);
    }

    public Vp9Source(String source, Backend mode, int fps, int res, int keyint) throws IOException {
        var backend = mode == null ? null : ai.respan.span03.Vp9Source.Backend.valueOf(mode.name());
        try {
            delegate = new ai.respan.span03.Vp9Source(source, backend, fps, res, keyint);
        } catch (SpanException e) {
            throw OpenWatchException.wrap(e);
        }
    }

    public Backend backend() { return Backend.valueOf(delegate.backend().name()); }

    public byte[] nextFrame() throws IOException {
        try {
            return delegate.nextFrame();
        } catch (SpanException e) {
            throw OpenWatchException.wrap(e);
        }
    }

    @Override public synchronized void close() throws IOException { delegate.close(); }
}
