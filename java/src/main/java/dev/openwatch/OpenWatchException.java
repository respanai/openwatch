package dev.openwatch;

import ai.respan.span03.SpanException;
import java.util.function.Supplier;

/**
 * Typed unchecked exception thrown by OpenWatch SDK operations.
 */
public class OpenWatchException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public enum ErrorCode {
        INVALID_CONFIG("invalid_config"),
        INVALID_REQUEST("invalid_request"),
        INVALID_VP9("invalid_vp9"),
        AUTH("auth"),
        NOT_FOUND("not_found"),
        CONFLICT("conflict"),
        PROTOCOL("protocol_error"),
        OUT_OF_CREDITS("out_of_credits"),
        RATE_LIMITED("rate_limited"),
        SERVER_ERROR("server_error"),
        TIMEOUT("timeout"),
        TRANSPORT("transport"),
        RESULT_OVERFLOW("result_overflow"),
        CLOSED("closed");

        private final String wireName;

        ErrorCode(String wireName) {
            this.wireName = wireName;
        }

        public String wireName() {
            return wireName;
        }
    }

    private final ErrorCode code;
    private final Integer httpStatus;
    private final Integer wsCloseCode;
    private final boolean retryable;

    public OpenWatchException(ErrorCode code, String message) {
        this(code, null, null, defaultRetryable(code), message, null);
    }

    public OpenWatchException(ErrorCode code, String message, Throwable cause) {
        this(code, null, null, defaultRetryable(code), message, cause);
    }

    public OpenWatchException(ErrorCode code, Integer httpStatus, Integer wsCloseCode, String message, Throwable cause) {
        this(code, httpStatus, wsCloseCode, defaultRetryable(code), message, cause);
    }

    public OpenWatchException(
            ErrorCode code,
            Integer httpStatus,
            Integer wsCloseCode,
            boolean retryable,
            String message,
            Throwable cause
    ) {
        super(message, cause);
        this.code = code != null ? code : ErrorCode.PROTOCOL;
        this.httpStatus = httpStatus;
        this.wsCloseCode = wsCloseCode;
        this.retryable = retryable;
    }

    public ErrorCode code() {
        return code;
    }

    public Integer httpStatus() {
        return httpStatus;
    }

    public Integer wsCloseCode() {
        return wsCloseCode;
    }

    public boolean isRetryable() {
        return retryable;
    }

    public static boolean isRetryableHttpStatus(int status) {
        return SpanException.isRetryableHttpStatus(status);
    }

    private static boolean defaultRetryable(ErrorCode code) {
        return code == ErrorCode.TIMEOUT || code == ErrorCode.TRANSPORT
                || code == ErrorCode.RATE_LIMITED
                || code == ErrorCode.SERVER_ERROR;
    }

    public static OpenWatchException fromHttp(int status, String body) {
        return wrap(SpanException.fromHttp(status, body));
    }

    public static OpenWatchException fromWsClose(int closeCode, String reason) {
        return wrap(SpanException.fromWsClose(closeCode, reason));
    }

    static OpenWatchException wrap(SpanException error) {
        Throwable cause = error.getCause();
        var mapped = new OpenWatchException(ErrorCode.valueOf(error.code().name()), error.httpStatus(),
                error.wsCloseCode(), error.isRetryable(), error.getMessage(),
                cause instanceof SpanException nested ? wrap(nested) : cause);
        mapped.setStackTrace(error.getStackTrace());
        for (var suppressed : error.getSuppressed()) {
            mapped.addSuppressed(suppressed instanceof SpanException nested ? wrap(nested) : suppressed);
        }
        return mapped;
    }

    static <T> T call(Supplier<T> operation) {
        try {
            return operation.get();
        } catch (SpanException e) {
            throw wrap(e);
        }
    }

    static void run(Runnable operation) {
        try {
            operation.run();
        } catch (SpanException e) {
            throw wrap(e);
        }
    }
}
