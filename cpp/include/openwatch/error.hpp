#pragma once

#include "openwatch/close_codes.hpp"

#include <nlohmann/json.hpp>

#include <optional>
#include <stdexcept>
#include <string>

namespace openwatch {

enum class ErrorCode {
    Unauthorized,
    NotFound,
    NoRoom,
    UnknownModel,
    OutOfCredits,
    AlreadyAttached,
    BadFrame,
    BadRequest,
    InvalidInput,
    InvalidVp9,
    InvalidConfig,
    Protocol,
    Transport,
    Server,
    Closed,
    Other,
};

inline bool is_retryable_http_status(int status) noexcept {
    switch (status) {
        case 429:
        case 500:
        case 502:
        case 503:
        case 504:
            return true;
        default:
            return false;
    }
}

inline std::string error_type_name(ErrorCode code) {
    switch (code) {
        case ErrorCode::Unauthorized:    return "auth";
        case ErrorCode::NotFound:        return "not_found";
        case ErrorCode::NoRoom:          return "rate_limited";
        case ErrorCode::UnknownModel:    return "invalid_request";
        case ErrorCode::OutOfCredits:    return "out_of_credits";
        case ErrorCode::AlreadyAttached: return "conflict";
        case ErrorCode::BadFrame:        return "protocol";
        case ErrorCode::BadRequest:      return "invalid_request";
        case ErrorCode::InvalidInput:    return "invalid_request";
        case ErrorCode::InvalidVp9:      return "invalid_request";
        case ErrorCode::InvalidConfig:   return "invalid_request";
        case ErrorCode::Protocol:        return "protocol";
        case ErrorCode::Transport:       return "transport";
        case ErrorCode::Server:          return "server_error";
        case ErrorCode::Closed:          return "closed";
        case ErrorCode::Other:           return "other";
    }
    return "other";
}

inline ErrorCode error_code_from_api(const std::string& code, std::optional<int> status = std::nullopt) {
    if (code == "unauthorized" || code == "forbidden") return ErrorCode::Unauthorized;
    if (code == "not_found" || code == "no_such_stream" || code == "unknown_stream") return ErrorCode::NotFound;
    if (code == "no_room" || code == "too_many_streams" || code == "capacity_exceeded" || code == "rate_limited") {
        return ErrorCode::NoRoom;
    }
    if (code == "unknown_model") return ErrorCode::UnknownModel;
    if (code == "out_of_credits") return ErrorCode::OutOfCredits;
    if (code == "already_attached" || code == "conflict") return ErrorCode::AlreadyAttached;
    if (code == "bad_frame" || code == "seq_gap") return ErrorCode::BadFrame;
    if (code == "bad_request" || code == "invalid_request" || code == "validation_error") {
        return ErrorCode::BadRequest;
    }
    if (code == "internal_error" || code == "bad_gateway" || code == "service_unavailable"
        || code == "gateway_timeout" || code == "server_error") {
        return ErrorCode::Server;
    }
    if (status.has_value()) {
        int s = *status;
        if (s == 401 || s == 403) return ErrorCode::Unauthorized;
        if (s == 402) return ErrorCode::OutOfCredits;
        if (s == 404) return ErrorCode::NotFound;
        if (s == 409) return ErrorCode::AlreadyAttached;
        if (s == 429) return ErrorCode::NoRoom;
        if (s == 400 || s == 422) return ErrorCode::BadRequest;
        if (s >= 500) return ErrorCode::Server;
    }
    return ErrorCode::Other;
}

inline ErrorCode error_code_from_ws_close(int code) {
    switch (code) {
        case 4001: return ErrorCode::Unauthorized;
        case 4004: return ErrorCode::NotFound;
        case 4009: return ErrorCode::AlreadyAttached;
        case 4400: return ErrorCode::BadFrame;
        case 4402: return ErrorCode::OutOfCredits;
        case 1001:
        case 1005:
        case 1006:
        case 1011:
        case 1012:
        case 1013:
            return ErrorCode::Transport;
        default:
            return ErrorCode::Other;
    }
}

class OpenWatchError : public std::runtime_error {
public:
    OpenWatchError(
        ErrorCode code,
        const std::string& message,
        std::optional<int> http_status = std::nullopt,
        std::optional<int> ws_close_code = std::nullopt,
        std::string raw_code = {},
        std::optional<bool> retryable_override = std::nullopt
    )
        : std::runtime_error(message),
          code_(code),
          http_status_(http_status),
          ws_close_code_(ws_close_code),
          raw_code_(std::move(raw_code)),
          message_(message),
          retryable_(compute_retryable(code, http_status, ws_close_code, retryable_override)) {}

    explicit OpenWatchError(const std::string& message)
        : OpenWatchError(ErrorCode::Other, message) {}

    ErrorCode code() const noexcept { return code_; }
    std::string error_type() const { return error_type_name(code_); }
    std::optional<int> http_status() const noexcept { return http_status_; }
    std::optional<int> ws_close_code() const noexcept { return ws_close_code_; }
    const std::string& raw_code() const noexcept { return raw_code_; }
    const std::string& message() const noexcept { return message_; }
    bool retryable() const noexcept { return retryable_; }

private:
    static bool compute_retryable(
        ErrorCode code,
        std::optional<int> http_status,
        std::optional<int> ws_close_code,
        std::optional<bool> override_val
    ) noexcept {
        if (override_val.has_value()) {
            return *override_val;
        }
        if (http_status.has_value()) {
            return is_retryable_http_status(*http_status);
        }
        if (ws_close_code.has_value()) {
            return is_retryable_close_code(*ws_close_code);
        }
        return code == ErrorCode::Transport || code == ErrorCode::NoRoom || code == ErrorCode::Server;
    }

    ErrorCode code_;
    std::optional<int> http_status_;
    std::optional<int> ws_close_code_;
    std::string raw_code_;
    std::string message_;
    bool retryable_ = false;
};

using Error = OpenWatchError;

inline OpenWatchError error_from_http(int status, const std::string& body) {
    try {
        auto parsed = nlohmann::json::parse(body);
        if (parsed.is_object() && parsed.contains("error")) {
            const auto& err_val = parsed["error"];
            if (err_val.is_string()) {
                std::string code_str = err_val.get<std::string>();
                std::string msg = parsed.contains("message") && parsed["message"].is_string()
                    ? parsed["message"].get<std::string>()
                    : code_str;
                return OpenWatchError(
                    error_code_from_api(code_str, status),
                    "HTTP " + std::to_string(status) + " (" + code_str + "): " + msg,
                    status,
                    std::nullopt,
                    code_str,
                    is_retryable_http_status(status)
                );
            }
            if (err_val.is_object()) {
                std::string code_str = err_val.contains("code") && err_val["code"].is_string()
                    ? err_val["code"].get<std::string>()
                    : "";
                std::string msg = err_val.contains("message") && err_val["message"].is_string()
                    ? err_val["message"].get<std::string>()
                    : body;
                return OpenWatchError(
                    error_code_from_api(code_str, status),
                    "HTTP " + std::to_string(status) + ": " + msg,
                    status,
                    std::nullopt,
                    code_str,
                    is_retryable_http_status(status)
                );
            }
        }
    } catch (...) {
        // Fall through to plain text formatting.
    }

    std::string trimmed = body;
    while (!trimmed.empty() && (trimmed.back() == '\n' || trimmed.back() == '\r' || trimmed.back() == ' ')) {
        trimmed.pop_back();
    }
    if (trimmed.size() > 300) {
        trimmed.resize(300);
    }
    std::string msg = trimmed.empty()
        ? ("HTTP " + std::to_string(status))
        : ("HTTP " + std::to_string(status) + ": " + trimmed);
    return OpenWatchError(
        error_code_from_api("", status),
        msg,
        status,
        std::nullopt,
        {},
        is_retryable_http_status(status)
    );
}

} // namespace openwatch
