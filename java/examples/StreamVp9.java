// Pipe FFmpeg's VP9 IVF output to stdin. See docs/local-vp9.md.
import dev.openwatch.OpenWatchClient;
import dev.openwatch.OpenWatchStream;
import dev.openwatch.Protocol;
import dev.openwatch.Vp9;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

public final class StreamVp9 {
    public static void main(String[] args) throws IOException {
        String key = System.getenv("RESPAN_API_KEY");
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("Set RESPAN_API_KEY");
        }
        DataInputStream input = new DataInputStream(System.in);
        byte[] header = new byte[32];
        input.readFully(header);
        if (!new String(header, 0, 12, StandardCharsets.US_ASCII).equals("DKIF\0\0 \0VP90")) {
            throw new IOException("Expected VP9 in a standard IVF stream");
        }

        var config = Protocol.StreamConfig.of(
                Protocol.Question.yesNo("door", "Is the door open?")).withFps(5).withRes(640);
        try (var client = new OpenWatchClient(key, System.getenv("OPENWATCH_BASE_URL"))) {
            CompletableFuture<Void> results;
            try (OpenWatchStream stream = client.connect(config, Map.of())) {
                results = CompletableFuture.runAsync(() -> {
                    // Wait independently of the sender until the SDK drains the stream.
                    while (true) {
                        var result = stream.receiveResult(0);
                        if (result.isEmpty()) {
                            return;
                        }
                        System.out.println(result.get().toJson());
                    }
                });
                sendFrames(input, stream);
            }
            results.join();
        }
    }

    private static void sendFrames(DataInputStream input, OpenWatchStream stream) throws IOException {
        byte[] packet = new byte[12]; // little-endian length and timestamp
        ByteBuffer fields = ByteBuffer.wrap(packet).order(ByteOrder.LITTLE_ENDIAN);
        int first;
        while ((first = input.read()) != -1) {
            packet[0] = (byte) first;
            input.readFully(packet, 1, 11);
            int size = fields.getInt(0);
            if (size <= 0 || size > Vp9.MAX_VP9_FRAME_BYTES) {
                throw new IOException("Invalid IVF packet size " + size);
            }
            byte[] frame = new byte[size];
            input.readFully(frame);
            stream.sendVp9(frame);
        }
    }
}
