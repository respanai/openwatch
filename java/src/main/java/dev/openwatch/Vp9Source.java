package dev.openwatch;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Local VP9 frames from a file or RTSP. Use try-with-resources to stop capture on early exit.
 * AUTO switches to FFmpeg only if GStreamer cannot produce the first keyframe.
 */
public final class Vp9Source implements AutoCloseable {
    public enum Backend { AUTO, GSTREAMER, FFMPEG }

    private final Process process;
    private final DataInputStream input;
    private final Backend backend;
    private byte[] first;
    private boolean closed;

    public Vp9Source(String source) throws IOException {
        this(source, Backend.AUTO, 5, 640, 10);
    }

    public Vp9Source(String source, Backend mode, int fps, int res, int keyint) throws IOException {
        if (source == null || source.isEmpty() || source.indexOf(0) >= 0 || mode == null ||
                fps < 1 || fps > 240 || res < 64 || res > 8192 || keyint < 1 || keyint > 65535) {
            throw new IllegalArgumentException("Invalid VP9 source or capture settings");
        }
        Capture capture;
        if (mode == Backend.FFMPEG) {
            capture = ffmpeg(source, fps, res, keyint);
        } else {
            try {
                String worker = System.getenv("OPENWATCH_MEDIA_BIN");
                if (worker == null || worker.isEmpty()) worker = "openwatch-gst-vp9";
                capture = start(Backend.GSTREAMER, List.of(worker,
                        Integer.toString(fps), Integer.toString(res), Integer.toString(keyint), source));
            } catch (IOException error) {
                if (mode == Backend.GSTREAMER || Thread.currentThread().isInterrupted()) {
                    throw error;
                }
                try {
                    capture = ffmpeg(source, fps, res, keyint);
                } catch (IOException fallback) {
                    fallback.addSuppressed(error);
                    throw fallback;
                }
            }
        }
        backend = capture.backend();
        process = capture.process();
        input = capture.input();
        first = capture.first();
    }

    private record Capture(Backend backend, Process process, DataInputStream input, byte[] first) {}

    private static Capture ffmpeg(String source, int fps, int res, int keyint) throws IOException {
        var args = new ArrayList<>(List.of("ffmpeg", "-nostdin", "-v", "error"));
        if (source.startsWith("rtsp://") || source.startsWith("rtsps://")) {
            args.addAll(List.of("-rtsp_transport", "tcp", "-timeout", "15000000", "-i", source));
        } else {
            args.addAll(List.of("-i", "file:" + source));
        }
        String scale = "fps=" + fps + ",scale='min(" + res + ",iw)':'min(" + res + ",ih)'"
                + ":force_original_aspect_ratio=decrease:force_divisible_by=2";
        args.addAll(List.of("-an", "-vf", scale, "-pix_fmt", "yuv420p", "-c:v", "libvpx-vp9",
                "-g", Integer.toString(keyint), "-deadline", "realtime", "-cpu-used", "8",
                "-lag-in-frames", "0", "-auto-alt-ref", "0", "-flush_packets", "1", "-f", "ivf", "pipe:1"));
        return start(Backend.FFMPEG, args);
    }

    private static Capture start(Backend backend, List<String> args) throws IOException {
        Process proc = new ProcessBuilder(args).redirectError(ProcessBuilder.Redirect.DISCARD).start();
        DataInputStream data = new DataInputStream(proc.getInputStream());
        try {
            proc.getOutputStream().close();
            byte[] header = new byte[32];
            data.readFully(header);
            if (!new String(header, 0, 12, StandardCharsets.US_ASCII).equals("DKIF\0\0 \0VP90")) {
                throw new IOException("Invalid VP9 IVF header");
            }
            byte[] frame = readFrame(data, true);
            return new Capture(backend, proc, data, frame);
        } catch (IOException | RuntimeException error) {
            proc.destroyForcibly();
            data.close();
            throw new IOException(backend + " failed to produce an initial VP9 keyframe", error);
        }
    }

    private static byte[] readFrame(DataInputStream input, boolean first) throws IOException {
        int low = input.read();
        if (low < 0 && !first) {
            return null;
        }
        int size = low | (input.readUnsignedByte() << 8) | (input.readUnsignedByte() << 16)
                | (input.readUnsignedByte() << 24);
        if (size <= 0 || size > Vp9.MAX_VP9_FRAME_BYTES) {
            throw new IOException("Invalid IVF frame size");
        }
        input.readLong(); // timestamp
        byte[] frame = new byte[size];
        input.readFully(frame);
        if (!Vp9.parseHeader(frame).isKeyframe() && first) {
            throw new IOException("Expected initial VP9 keyframe");
        }
        return frame;
    }

    public Backend backend() {
        return backend;
    }

    /** Returns null at clean end of file. Encoder errors are never treated as EOF. */
    public byte[] nextFrame() throws IOException {
        if (closed) {
            return null;
        }
        if (first != null) {
            byte[] frame = first;
            first = null;
            return frame;
        }
        try {
            byte[] frame = readFrame(input, false);
            if (frame == null) {
                if (process.waitFor() != 0) {
                    throw new IOException(backend + " capture failed");
                }
                close();
            }
            return frame;
        } catch (InterruptedException error) {
            close();
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while finishing capture");
        } catch (IOException | RuntimeException error) {
            close();
            throw error;
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            if (process.isAlive()) {
                process.destroyForcibly();
            }
            input.close();
        }
    }
}
