package dev.openwatch;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Pure-Java VP9 uncompressed header inspection and Span-03 v3 binary frame framing ({@code seq:u64 | data}).
 */
public final class Vp9 {
    /** Size of the Span-03 v3 binary WebSocket frame header (8-byte big-endian sequence number). */
    public static final int FRAME_HEADER_BYTES = 8;

    /** Maximum single VP9 frame payload size (16 MiB). */
    public static final int MAX_VP9_FRAME_BYTES = 16 * 1024 * 1024;

    private Vp9() {}

    /**
     * Parsed metadata from a raw VP9 frame's uncompressed header.
     */
    public record Vp9FrameInfo(
            int profile,
            boolean isKeyframe,
            boolean showFrame,
            Integer width,
            Integer height
    ) {
        public String toJson() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("profile", profile);
            m.put("is_keyframe", isKeyframe);
            m.put("show_frame", showFrame);
            m.put("width", width);
            m.put("height", height);
            return Json.stringify(m);
        }
    }

    /**
     * Decoded Span-03 v3 binary WebSocket frame.
     */
    public record V3Frame(long seq, byte[] vp9) {}

    private static final class BitReader {
        private final byte[] data;
        private int bitPos;

        BitReader(byte[] data) {
            this.data = data;
            this.bitPos = 0;
        }

        Integer readBits(int count) {
            if (count == 0) {
                return 0;
            }
            if (bitPos + count > data.length * 8) {
                return null;
            }
            int out = 0;
            for (int i = 0; i < count; i++) {
                int b = data[bitPos >>> 3] & 0xFF;
                int shift = 7 - (bitPos & 7);
                out = (out << 1) | ((b >>> shift) & 1);
                bitPos++;
            }
            return out;
        }

        Integer readBit() {
            return readBits(1);
        }

        int requireBits(int count, String errMsg) {
            Integer v = readBits(count);
            if (v == null) {
                throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_VP9, errMsg);
            }
            return v;
        }

        int requireBit(String errMsg) {
            return requireBits(1, errMsg);
        }
    }

    /**
     * Inspect a raw VP9 frame (no WebM/IVF container) and extract keyframe, profile, and size metadata.
     */
    public static Vp9FrameInfo parseHeader(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_VP9, "empty VP9 frame");
        }
        if (bytes.length > MAX_VP9_FRAME_BYTES) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_VP9,
                    "VP9 frame exceeds " + MAX_VP9_FRAME_BYTES + " bytes (got " + bytes.length + ")");
        }

        BitReader r = new BitReader(bytes);
        int frameMarker = r.requireBits(2, "truncated frame_marker");
        if (frameMarker != 2) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_VP9,
                    "invalid VP9 frame_marker " + frameMarker + " (expected 2)");
        }
        int profileLow = r.requireBit("truncated profile");
        int profileHigh = r.requireBit("truncated profile");
        int profile = (profileHigh << 1) | profileLow;
        if (profile == 3) {
            int reserved = r.requireBit("truncated profile reserved bit");
            if (reserved != 0) {
                throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_VP9,
                        "invalid VP9 profile 3 reserved bit");
            }
        }

        int showExistingFrame = r.requireBit("truncated show_existing_frame");
        if (showExistingFrame == 1) {
            return new Vp9FrameInfo(profile, false, true, null, null);
        }

        int frameType = r.requireBit("truncated frame_type");
        boolean showFrame = r.requireBit("truncated show_frame") == 1;
        r.requireBit("truncated error_resilient");

        boolean isKeyframe = (frameType == 0);
        if (!isKeyframe) {
            return new Vp9FrameInfo(profile, false, showFrame, null, null);
        }

        int sync0 = r.requireBits(8, "truncated keyframe sync code");
        int sync1 = r.requireBits(8, "truncated keyframe sync code");
        int sync2 = r.requireBits(8, "truncated keyframe sync code");
        if (sync0 != 0x49 || sync1 != 0x83 || sync2 != 0x42) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_VP9,
                    String.format("invalid VP9 keyframe sync code: 0x%02x 0x%02x 0x%02x", sync0, sync1, sync2));
        }

        // Color config (VP9 spec section 6.2.2) before frame_size.
        if (profile >= 2) {
            r.requireBit("truncated bit_depth");
        }
        int colorSpace = r.requireBits(3, "truncated color_space");
        if (colorSpace != 7) {
            r.requireBit("truncated color_range");
            if (profile == 1 || profile == 3) {
                r.requireBit("truncated subsampling_x");
                r.requireBit("truncated subsampling_y");
                r.requireBit("truncated reserved_zero");
            }
        } else if (profile == 1 || profile == 3) {
            r.requireBit("truncated reserved_zero");
        }

        int rawW = r.requireBits(16, "truncated frame width");
        int rawH = r.requireBits(16, "truncated frame height");
        Integer width = rawW + 1;
        Integer height = rawH + 1;

        return new Vp9FrameInfo(profile, true, showFrame, width, height);
    }

    /**
     * Convenience helper returning {@code true} iff {@code vp9} is a valid VP9 keyframe.
     */
    public static boolean isKeyframe(byte[] vp9) {
        return parseHeader(vp9).isKeyframe();
    }

    /**
     * Encode a Span-03 v3 binary WebSocket frame: 8-byte big-endian {@code seq} followed by VP9 bytes.
     */
    public static byte[] encodeV3Frame(long seq, byte[] vp9) {
        parseHeader(vp9);
        byte[] out = new byte[FRAME_HEADER_BYTES + vp9.length];
        out[0] = (byte) (seq >>> 56);
        out[1] = (byte) (seq >>> 48);
        out[2] = (byte) (seq >>> 40);
        out[3] = (byte) (seq >>> 32);
        out[4] = (byte) (seq >>> 24);
        out[5] = (byte) (seq >>> 16);
        out[6] = (byte) (seq >>> 8);
        out[7] = (byte) seq;
        System.arraycopy(vp9, 0, out, FRAME_HEADER_BYTES, vp9.length);
        return out;
    }

    /**
     * Decode a Span-03 v3 binary WebSocket frame into {@code (seq, vp9)}.
     */
    public static V3Frame decodeV3Frame(byte[] payload) {
        if (payload == null || payload.length <= FRAME_HEADER_BYTES) {
            int len = payload == null ? 0 : payload.length;
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_VP9,
                    "binary frame too short (" + len + " bytes; expected > 8)");
        }
        long seq = ((long) (payload[0] & 0xFF) << 56)
                | ((long) (payload[1] & 0xFF) << 48)
                | ((long) (payload[2] & 0xFF) << 40)
                | ((long) (payload[3] & 0xFF) << 32)
                | ((long) (payload[4] & 0xFF) << 24)
                | ((long) (payload[5] & 0xFF) << 16)
                | ((long) (payload[6] & 0xFF) << 8)
                | ((long) (payload[7] & 0xFF));
        byte[] vp9 = Arrays.copyOfRange(payload, FRAME_HEADER_BYTES, payload.length);
        parseHeader(vp9);
        return new V3Frame(seq, vp9);
    }

    /**
     * Build a minimal valid VP9 profile 0 keyframe for tests and synthetic streams.
     */
    public static byte[] syntheticKeyframe(int width, int height, byte[] extra) {
        int wMinus1 = Math.max(0, width - 1) & 0xFFFF;
        int hMinus1 = Math.max(0, height - 1) & 0xFFFF;

        int[] bits = new int[68];
        int p = 0;
        p = putBits(bits, p, 0b10, 2);      // frame_marker = 2
        p = putBits(bits, p, 0, 2);         // profile = 0
        p = putBits(bits, p, 0, 1);         // show_existing_frame = 0
        p = putBits(bits, p, 0, 1);         // frame_type = 0 (keyframe)
        p = putBits(bits, p, 1, 1);         // show_frame = 1
        p = putBits(bits, p, 0, 1);         // error_resilient = 0
        p = putBits(bits, p, 0x49, 8);      // sync 0
        p = putBits(bits, p, 0x83, 8);      // sync 1
        p = putBits(bits, p, 0x42, 8);      // sync 2
        p = putBits(bits, p, 0, 3);         // color_space = 0
        p = putBits(bits, p, 0, 1);         // color_range = 0
        p = putBits(bits, p, wMinus1, 16);  // width - 1
        p = putBits(bits, p, hMinus1, 16);  // height - 1

        int headerBytes = (p + 7) / 8; // 9 bytes
        int extraLen = extra == null ? 0 : extra.length;
        byte[] out = new byte[headerBytes + extraLen];
        for (int i = 0; i < p; i++) {
            if (bits[i] != 0) {
                out[i >>> 3] |= (byte) (1 << (7 - (i & 7)));
            }
        }
        if (extraLen > 0) {
            System.arraycopy(extra, 0, out, headerBytes, extraLen);
        }
        return out;
    }

    public static byte[] syntheticKeyframe(int width, int height) {
        return syntheticKeyframe(width, height, null);
    }

    /**
     * Build a minimal valid VP9 profile 0 inter (delta) frame for tests.
     */
    public static byte[] syntheticDelta(byte[] extra) {
        int extraLen = extra == null ? 0 : extra.length;
        byte[] out = new byte[3 + extraLen];
        out[0] = (byte) 0x86;
        out[1] = 0x00;
        out[2] = 0x00;
        if (extraLen > 0) {
            System.arraycopy(extra, 0, out, 3, extraLen);
        }
        return out;
    }

    public static byte[] syntheticDelta() {
        return syntheticDelta(null);
    }

    private static int putBits(int[] buf, int pos, int val, int count) {
        for (int i = count - 1; i >= 0; i--) {
            buf[pos++] = (val >>> i) & 1;
        }
        return pos;
    }
}
