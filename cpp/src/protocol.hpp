#pragma once

#include "openwatch/client.hpp"
#include <nlohmann/json.hpp>
#include <string>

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
