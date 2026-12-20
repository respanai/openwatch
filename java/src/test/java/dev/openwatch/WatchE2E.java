package dev.openwatch;

/** Local integration harness. Always uses a dummy API key. */
public final class WatchE2E {
    private WatchE2E() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !args[0].matches("https?://(localhost|127\\.0\\.0\\.1|\\[::1\\])(:[0-9]+)?(/.*)?"))
            throw new IllegalArgumentException("usage: WatchE2E http://127.0.0.1:PORT INPUT");
        try (var client = new OpenWatchClient("test", args[0])) {
            var cfg = Protocol.StreamConfig.of(Protocol.Question.yesNo("door", "door open?"))
                    .withModel("span-03").withRes(640);
            int[] count = {0};
            client.watch(args[1], cfg, frame -> {
                System.out.println("{\"seq\":" + frame.seq() + ",\"t\":" + frame.t() + "}");
                count[0]++;
                return true;
            });
            System.out.println("{\"count\":" + count[0] + "}");
            if (count[0] == 0) throw new IllegalStateException("no results");
        }
    }
}
