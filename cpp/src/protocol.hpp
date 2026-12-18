#pragma once

#include "openwatch/client.hpp"
#include <nlohmann/json.hpp>
#include <string>

namespace openwatch::detail {

struct ServerMessage {
    std::string type;
    nlohmann::json fields;
};

CreateStreamResponse parse_created(const nlohmann::json& fields);
StreamStatus parse_status(const nlohmann::json& fields);
nlohmann::json parse_config(const std::string& raw);
FrameResult typed_result(const nlohmann::json& fields);
Values typed_values(const nlohmann::json& fields);
ServerMessage parse_message(const std::string& text);
bool is_finite_number(const nlohmann::json& value);
bool validate_result_answers(const nlohmann::json& answers, std::string& error);

} // namespace openwatch::detail
