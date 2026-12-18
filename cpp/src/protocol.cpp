#include "protocol.hpp"
#include "openwatch/client.hpp"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <set>

namespace openwatch {
namespace detail {

std::string url_encode_param(const std::string& value) {
    static const char* hex = "0123456789ABCDEF";
    std::string out;
    out.reserve(value.size());
    for (unsigned char c : value) {
        if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
            || c == '-' || c == '_' || c == '.' || c == '~') {
            out.push_back(static_cast<char>(c));
        } else {
            out.push_back('%');
            out.push_back(hex[(c >> 4) & 0x0F]);
            out.push_back(hex[c & 0x0F]);
        }
    }
    return out;
}

ServerMessage parse_message(const std::string& text) {
    auto fields = nlohmann::json::parse(text);
    if (!fields.is_object() || !fields.contains("type") || !fields["type"].is_string()) {
        throw OpenWatchError(ErrorCode::Protocol, "expected server message with string 'type'");
    }
    auto type = fields["type"].get<std::string>();
    if (type.empty()) {
        throw OpenWatchError(ErrorCode::Protocol, "empty server message type");
    }
    if (type == "ack" && (!fields.contains("seq") || !fields["seq"].is_number_unsigned())) {
        throw OpenWatchError(ErrorCode::Protocol, "malformed server ack: missing non-negative integer 'seq'");
    }
    if (type == "ended" &&
        ((fields.contains("reason") && !fields["reason"].is_null() && !fields["reason"].is_string()) ||
         (fields.contains("duration_s") && !fields["duration_s"].is_null() && !is_finite_number(fields["duration_s"])))) {
        throw OpenWatchError(ErrorCode::Protocol, "malformed server ended message");
    }
    return {std::move(type), std::move(fields)};
}

bool is_finite_number(const nlohmann::json& v) {
    if (!v.is_number()) {
        return false;
    }
    double d = v.get<double>();
    return std::isfinite(d);
}

/// Strict validation of a Span-03 v2 FrameResult `answers` array.
static bool validate_result_answers(const nlohmann::json& answers, std::string& err_out) {
    if (!answers.is_array()) {
        err_out = "result.answers must be an array";
        return false;
    }
    for (size_t i = 0; i < answers.size(); ++i) {
        const auto& a = answers[i];
        if (!a.is_object()) {
            err_out = "answer[" + std::to_string(i) + "] must be an object";
            return false;
        }
        if (!a.contains("question") || !a["question"].is_string() || a["question"].get<std::string>().empty()) {
            err_out = "answer[" + std::to_string(i) + "] missing valid string 'question'";
            return false;
        }
        if (a.contains("confidence") && !a["confidence"].is_null() && !is_finite_number(a["confidence"])) {
            err_out = "answer[" + std::to_string(i) + "].confidence must be a number";
            return false;
        }
        if (!a.contains("value") || !a["value"].is_object()) {
            err_out = "answer[" + std::to_string(i) + "].value must be a JSON object";
            return false;
        }
        const auto& val = a["value"];
        if (val.contains("yes_no")) {
            if (!val["yes_no"].is_boolean()) {
                err_out = "answer[" + std::to_string(i) + "].value.yes_no must be a boolean";
                return false;
            }
        } else if (val.contains("count")) {
            if (!is_finite_number(val["count"])) {
                err_out = "answer[" + std::to_string(i) + "].value.count must be a number";
                return false;
            }
        } else if (val.contains("moment")) {
            if (!val["moment"].is_boolean()) {
                err_out = "answer[" + std::to_string(i) + "].value.moment must be a boolean";
                return false;
            }
        } else if (val.contains("choice")) {
            if (!val["choice"].is_string()) {
                err_out = "answer[" + std::to_string(i) + "].value.choice must be a string";
                return false;
            }
        } else if (val.contains("points")) {
            if (!val["points"].is_array()) {
                err_out = "answer[" + std::to_string(i) + "].value.points must be an array";
                return false;
            }
            for (const auto& pt : val["points"]) {
                if (!pt.is_object()
                    || !pt.contains("x") || !is_finite_number(pt["x"])
                    || !pt.contains("y") || !is_finite_number(pt["y"])) {
                    err_out = "answer[" + std::to_string(i) + "].value.points contains invalid point";
                    return false;
                }
            }
        } else if (val.contains("boxes")) {
            if (!val["boxes"].is_array()) {
                err_out = "answer[" + std::to_string(i) + "].value.boxes must be an array";
                return false;
            }
            for (const auto& bx : val["boxes"]) {
                if (!bx.is_object()
                    || !bx.contains("x0") || !is_finite_number(bx["x0"])
                    || !bx.contains("y0") || !is_finite_number(bx["y0"])
                    || !bx.contains("x1") || !is_finite_number(bx["x1"])
                    || !bx.contains("y1") || !is_finite_number(bx["y1"])) {
                    err_out = "answer[" + std::to_string(i) + "].value.boxes contains invalid box";
                    return false;
                }
            }
        } else {
            err_out = "answer[" + std::to_string(i) + "].value has no recognized answer variant";
            return false;
        }
    }
    return true;
}

nlohmann::json parse_result(nlohmann::json fields) {
    if (!fields.contains("seq") || !fields["seq"].is_number_unsigned()) {
        throw OpenWatchError(ErrorCode::Protocol, "expected non-negative result seq");
    }
    auto& latency = fields["latency_ms"];
    if (latency.is_null()) latency = 0.0;
    if (!is_finite_number(latency)) {
        throw OpenWatchError(ErrorCode::Protocol, "latency_ms must be a number");
    }
    auto& error = fields["error"];
    if (!error.is_null() && !error.is_string()) error = error.dump();
    if (!fields.contains("answers") && !error.is_null()) fields["answers"] = nlohmann::json::array();
    std::string reason;
    if (!validate_result_answers(fields["answers"], reason)) {
        throw OpenWatchError(ErrorCode::Protocol, reason);
    }
    nlohmann::json result{
        {"seq", fields["seq"]}, {"latency_ms", latency},
        {"answers", std::move(fields["answers"])}, {"error", std::move(error)},
    };
    if (fields.contains("client_seq")) {
        if (!fields["client_seq"].is_number_unsigned()) {
            throw OpenWatchError(ErrorCode::Protocol, "invalid client_seq");
        }
        result["client_seq"] = fields["client_seq"];
    }
    return result;
}


} // namespace detail

namespace {
bool is_blank(const std::string& s) {
    for (unsigned char c : s) {
        if (c > ' ') {
            return false;
        }
    }
    return true;
}

} // namespace

// ============================================================================
// CreateStreamResponse & StreamStatus
// ============================================================================

CreateStreamResponse detail::parse_created(const nlohmann::json& j) {
    if (!j.is_object() || !j.contains("id") || !j.contains("ws_url") || !j.contains("token")
        || !j["id"].is_string() || !j["ws_url"].is_string() || !j["token"].is_string()) {
        throw OpenWatchError(ErrorCode::Transport, "invalid create_stream response JSON");
    }
    CreateStreamResponse out;
    out.id = j.at("id").get<std::string>();
    out.ws_url = j.at("ws_url").get<std::string>();
    out.token = j.at("token").get<std::string>();
    if (j.contains("hold_seconds") && j["hold_seconds"].is_number_unsigned()) {
        out.hold_seconds = j["hold_seconds"].get<uint64_t>();
    } else if (j.contains("hold_seconds") && j["hold_seconds"].is_number_integer()) {
        int64_t v = j["hold_seconds"].get<int64_t>();
        out.hold_seconds = v > 0 ? static_cast<uint64_t>(v) : DEFAULT_HOLD_SECONDS;
    } else {
        out.hold_seconds = DEFAULT_HOLD_SECONDS;
    }
    return out;
}

std::string CreateStreamResponse::to_json() const {
    return nlohmann::json{
        {"id", id},
        {"ws_url", ws_url},
        {"token", token},
        {"hold_seconds", hold_seconds},
    }.dump();
}

StreamStatus detail::parse_status(const nlohmann::json& j) {
    if (!j.is_object() || !j.contains("id") || !j["id"].is_string()) {
        throw OpenWatchError(ErrorCode::Transport, "invalid get_stream response JSON");
    }
    StreamStatus out;
    out.id = j.at("id").get<std::string>();
    if (j.contains("status") && j["status"].is_string()) {
        out.status = j["status"].get<std::string>();
    }
    if (j.contains("last_seq_in") && j["last_seq_in"].is_number_unsigned()) {
        out.last_seq_in = j["last_seq_in"].get<uint64_t>();
    }
    if (j.contains("last_result_out") && j["last_result_out"].is_number_unsigned()) {
        out.last_result_out = j["last_result_out"].get<uint64_t>();
    }
    if (j.contains("delay_ms") && j["delay_ms"].is_number()) {
        out.delay_ms = j["delay_ms"].get<double>();
    }
    if (j.contains("elapsed_s") && j["elapsed_s"].is_number()) {
        out.elapsed_s = j["elapsed_s"].get<double>();
    }
    return out;
}

std::string StreamStatus::to_json() const {
    nlohmann::json j = nlohmann::json::object();
    j["id"] = id;
    j["status"] = status ? nlohmann::json(*status) : nlohmann::json(nullptr);
    j["last_seq_in"] = last_seq_in ? nlohmann::json(*last_seq_in) : nlohmann::json(nullptr);
    j["last_result_out"] = last_result_out ? nlohmann::json(*last_result_out) : nlohmann::json(nullptr);
    j["delay_ms"] = delay_ms ? nlohmann::json(*delay_ms) : nlohmann::json(nullptr);
    j["elapsed_s"] = elapsed_s ? nlohmann::json(*elapsed_s) : nlohmann::json(nullptr);
    return j.dump();
}

static void validate_fields(const nlohmann::json& config) {
    if (!config.is_object()) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "stream config must be a JSON object");
    }
    if (config.contains("model") && !config["model"].is_string()) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "model must be a string");
    }
    std::string model = config.contains("model")
        ? config["model"].get<std::string>()
        : std::string(DEFAULT_MODEL);
    if (is_blank(model)) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "model must not be empty");
    }
    if (config.contains("answers_per_s")) {
        const auto& rates = config["answers_per_s"];
        static const std::set<std::string> kinds{"yes_no", "count", "choice", "points", "boxes", "moment"};
        if (!rates.is_object()) throw OpenWatchError(ErrorCode::InvalidConfig, "invalid rates");
        for (const auto& [kind, rate] : rates.items()) {
            if (!kinds.count(kind) || !rate.is_number_integer() || rate < 0 || rate > 255) {
                throw OpenWatchError(ErrorCode::InvalidConfig, "invalid per-kind rate");
            }
        }
    }
    if (config.contains("res") && !config["res"].is_number_integer()) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "res must be an integer > 0");
    }
    int res = config.contains("res") ? config["res"].get<int>() : 640;
    if (res <= 0 || res > 65535) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "res must be > 0");
    }
    if (!config.contains("questions") || !config["questions"].is_array() || config["questions"].empty()) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "at least one question is required");
    }

    std::set<std::string> seen;
    for (const auto& q : config["questions"]) {
        if (!q.is_object()) {
            throw OpenWatchError(ErrorCode::InvalidConfig, "each question must be an object");
        }
        if (!q.contains("id") || !q["id"].is_string() || is_blank(q["id"].get<std::string>())) {
            throw OpenWatchError(ErrorCode::InvalidConfig, "question id must not be empty");
        }
        std::string id = q["id"].get<std::string>();
        if (!seen.insert(id).second) {
            throw OpenWatchError(ErrorCode::InvalidConfig, "duplicate question id '" + id + "'");
        }
        if (!q.contains("text") || !q["text"].is_string() || is_blank(q["text"].get<std::string>())) {
            throw OpenWatchError(
                ErrorCode::InvalidConfig,
                "question '" + id + "' text must not be empty"
            );
        }
        if (!q.contains("type")) {
            throw OpenWatchError(
                ErrorCode::InvalidConfig,
                "question '" + id + "' missing type"
            );
        }
        // Reject unknown question types and duplicate choices.
        const auto& kind = q["type"];
        if (kind.is_string()) {
            std::string ks = kind.get<std::string>();
            if (ks != "yes_no" && ks != "count" && ks != "moment" && ks != "points" && ks != "boxes") {
                throw OpenWatchError(
                    ErrorCode::InvalidConfig,
                    "question '" + id + "' has unknown type '" + ks + "'"
                );
            }
        } else if (kind.is_object()) {
            if (kind.size() != 1) {
                throw OpenWatchError(
                    ErrorCode::InvalidConfig,
                    "question '" + id + "' tagged type object must have exactly one key"
                );
            }
            if (kind.contains("choice")) {
                const auto& opts = kind["choice"];
                if (!opts.is_array() || opts.size() < MIN_CHOICE_OPTIONS || opts.size() > MAX_CHOICE_OPTIONS) {
                    throw OpenWatchError(
                        ErrorCode::InvalidConfig,
                        "choice question '" + id + "' requires 2..32 non-empty options"
                    );
                }
                std::set<std::string> seen_opts;
                for (const auto& o : opts) {
                    if (!o.is_string() || is_blank(o.get<std::string>())) {
                        throw OpenWatchError(
                            ErrorCode::InvalidConfig,
                            "choice question '" + id + "' requires non-empty string options"
                        );
                    }
                    std::string opt_str = o.get<std::string>();
                    if (!seen_opts.insert(opt_str).second) {
                        throw OpenWatchError(
                            ErrorCode::InvalidConfig,
                            "choice question '" + id + "' contains duplicate option '" + opt_str + "'"
                        );
                    }
                }
            } else if (kind.contains("points")) {
                if (!kind["points"].is_object() && !kind["points"].is_null()) {
                    throw OpenWatchError(
                        ErrorCode::InvalidConfig,
                        "points question '" + id + "' options must be an object"
                    );
                }
            } else if (kind.contains("boxes")) {
                if (!kind["boxes"].is_object() && !kind["boxes"].is_null()) {
                    throw OpenWatchError(
                        ErrorCode::InvalidConfig,
                        "boxes question '" + id + "' options must be an object"
                    );
                }
            } else {
                throw OpenWatchError(
                    ErrorCode::InvalidConfig,
                    "question '" + id + "' has unknown tagged type"
                );
            }
        } else {
            throw OpenWatchError(
                ErrorCode::InvalidConfig,
                "question '" + id + "' has invalid type"
            );
        }
    }
}

OpenWatchError error_from_http(int status, const std::string& body) {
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


nlohmann::json detail::parse_config(const std::string& raw) {
    try {
        auto config = nlohmann::json::parse(raw);
        validate_fields(config);
        config.erase("fps");
        return config;
    } catch (const nlohmann::json::exception& e) {
        throw OpenWatchError(ErrorCode::InvalidConfig, std::string("invalid config JSON: ") + e.what());
    }
}

void OpenWatchClient::validate_config(const std::string& raw) {
    detail::parse_config(raw);
}

static Value typed_value(const nlohmann::json& value) {
    if (value.is_boolean()) return value.get<bool>();
    if (value.is_string()) return value.get<std::string>();
    if (value.is_number()) return value.get<double>();
    if (!value.is_array()) return nullptr;
    std::vector<Location> locations;
    for (const auto& item : value) {
        if (item.contains("x")) {
            locations.emplace_back(Point{item.at("x"), item.at("y")});
        } else {
            locations.emplace_back(Box{item.at("x0"), item.at("y0"), item.at("x1"), item.at("y1")});
        }
    }
    return locations;
}

Values detail::typed_values(const nlohmann::json& fields) {
    Values out;
    for (const auto& item : fields.items()) out.emplace(item.key(), typed_value(item.value()));
    return out;
}

FrameResult detail::typed_result(const nlohmann::json& fields) {
    FrameResult out{};
    out.seq = fields.at("seq");
    out.t = fields.at("t");
    out.latency_ms = fields.at("latency_ms");
    if (fields.contains("client_seq")) out.client_seq = fields.at("client_seq").get<uint64_t>();
    if (fields.at("error").is_string()) out.error = fields.at("error").get<std::string>();
    for (const auto& item : fields.at("answers")) {
        const auto& wrapped = item.at("value");
        for (const char* kind : {"yes_no", "count", "moment", "choice", "points", "boxes"}) {
            if (!wrapped.contains(kind)) continue;
            Answer answer{item.at("question"), kind, typed_value(wrapped.at(kind)), std::nullopt};
            if (item.contains("confidence") && item.at("confidence").is_number()) {
                answer.confidence = item.at("confidence").get<double>();
            }
            out.answers.push_back(std::move(answer));
            break;
        }
    }
    return out;
}

} // namespace openwatch
