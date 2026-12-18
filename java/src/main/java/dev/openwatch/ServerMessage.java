package dev.openwatch;

import java.util.Map;

/** Validate the envelope once, before dispatching in any connection phase. */
record ServerMessage(String type, Map<String, Object> fields, Long ack) {
    static ServerMessage parse(String text) {
        Map<String, Object> fields = Json.parseObject(text);
        String type = Json.asString(fields.get("type"));
        if (type == null || type.isEmpty()) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.PROTOCOL,
                    "server message missing string 'type'");
        }
        Long ack = null;
        if ("ack".equals(type)) {
            ack = Json.asLong(fields.get("seq"));
            if (ack == null || ack < 0L) {
                throw new OpenWatchException(OpenWatchException.ErrorCode.PROTOCOL,
                        "server ack message missing valid seq");
            }
        }
        return new ServerMessage(type, fields, ack);
    }

    long requireAck() {
        if (ack == null) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.PROTOCOL,
                    "expected initial server ack, got message type '" + type + "'");
        }
        return ack;
    }
}
