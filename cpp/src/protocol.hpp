#pragma once

#include "openwatch/client.hpp"
#include <nlohmann/json.hpp>
#include <string>

namespace openwatch {

OpenWatchError error_from_http(int status, const std::string& body);

inline ErrorCode error_code_from_api(const std::string& code, std::optional<int> status = std::nullopt) {
    if (code == "unauthorized" || code == "forbidden") return ErrorCode::Unauthorized;
    if (code == "not_found" || code == "no_such_stream" || code == "unknown_stream") return ErrorCode::NotFound;
    if (code == "no_room" || code == "too_many_streams" || code == "capacity_exceeded" || code == "rate_limited") {
        return ErrorCode::NoRoom;
    }
    if (code == "unknown_model") return ErrorCode::UnknownModel;
    if (code == "out_of_credits") return ErrorCode::OutOfCredits;
    if (code == "already_attached" || code == "conflict") return ErrorCode::AlreadyAttached;
    if (code == "protocol_error") return ErrorCode::Protocol;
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

} // namespace openwatch

namespace openwatch::detail {

std::string url_encode_param(const std::string& value);
std::vector<uint8_t> pack_frame(uint64_t seq, const uint8_t* data, size_t len, uint64_t t_ms);

struct ServerMessage {
    std::string type;
    nlohmann::json fields;
};

CreateStreamResponse parse_created(const nlohmann::json& fields);
StreamStatus parse_status(const nlohmann::json& fields);
nlohmann::json parse_config(const std::string& raw);
// Preserve extension fields for the raw JSON reader without reparsing typed answers.
struct ReceivedFrame {
    FrameResult result;
    nlohmann::json fields;
};
Values typed_values(const nlohmann::json& fields);
ServerMessage parse_message(const std::string& text);
bool is_finite_number(const nlohmann::json& value);
ReceivedFrame parse_result(nlohmann::json fields);

} // namespace openwatch::detail
