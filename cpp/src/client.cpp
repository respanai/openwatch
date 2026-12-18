#include "openwatch/client.hpp"
#include "openwatch/close_codes.hpp"
#include "openwatch/replay_buffer.hpp"
#include "openwatch/vp9.hpp"

#include <ixwebsocket/IXHttpClient.h>
#include <ixwebsocket/IXNetSystem.h>
#include <ixwebsocket/IXWebSocket.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <mutex>
#include <random>
#include <set>
#include <thread>
#include <variant>

namespace openwatch {

namespace {

constexpr int MAX_HTTP_ATTEMPTS = 4;

void ensure_net_system() {
    static std::once_flag flag;
    std::call_once(flag, []() { ix::initNetSystem(); });
}

std::string resolve_base_url(const std::string& explicit_url) {
    const auto trim = [](const std::string& value) {
        const char* whitespace = " \t\r\n\f\v";
        const auto start = value.find_first_not_of(whitespace);
        if (start == std::string::npos) {
            return std::string{};
        }
        return value.substr(start, value.find_last_not_of(whitespace) - start + 1);
    };
    auto url = trim(explicit_url);
    if (url.empty()) {
        if (const char* value = std::getenv("OPENWATCH_BASE_URL")) {
            url = trim(value);
        }
    }
    if (url.empty()) {
        return DEFAULT_BASE_URL;
    }
    while (!url.empty() && url.back() == '/') {
        url.pop_back();
    }
    return url;
}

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

std::string build_ws_attach_url(const std::string& ws_url, const std::string& token, uint64_t ack) {
    if (ws_url.rfind("ws://", 0) != 0 && ws_url.rfind("wss://", 0) != 0) {
        throw OpenWatchError(
            ErrorCode::InvalidConfig,
            "invalid ws_url '" + ws_url + "': must start with ws:// or wss://"
        );
    }
    char sep = (ws_url.find('?') == std::string::npos) ? '?' : '&';
    return ws_url + sep + "token=" + url_encode_param(token) + "&ack=" + std::to_string(ack);
}

bool is_blank(const std::string& s) {
    for (unsigned char c : s) {
        if (c > ' ') {
            return false;
        }
    }
    return true;
}

ix::SocketTLSOptions default_tls_options() {
    ix::SocketTLSOptions tls;
    tls.caFile = "SYSTEM";
    return tls;
}

std::string generate_idempotency_key() {
    static constexpr char hex[] = "0123456789abcdef";
    std::random_device rd;
    uint64_t seed_hi = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    uint64_t seed_lo = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    std::mt19937_64 gen(seed_hi ^ (seed_lo * 0x9e3779b97f4a7c15ULL));
    std::uniform_int_distribution<uint64_t> dist;
    uint64_t hi = dist(gen);
    uint64_t lo = dist(gen);
    std::string out(32, '0');
    for (int i = 0; i < 16; ++i) {
        out[i] = hex[(hi >> ((15 - i) * 4)) & 0x0F];
        out[16 + i] = hex[(lo >> ((15 - i) * 4)) & 0x0F];
    }
    return out;
}

bool is_tls_error_message(const std::string& msg) {
    std::string lower;
    lower.reserve(msg.size());
    for (unsigned char c : msg) {
        lower.push_back(static_cast<char>(std::tolower(c)));
    }
    return lower.find("ssl") != std::string::npos
        || lower.find("tls") != std::string::npos
        || lower.find("certificate") != std::string::npos
        || lower.find("x509") != std::string::npos
        || lower.find("verify") != std::string::npos
        || lower.find("handshake") != std::string::npos;
}

std::optional<int64_t> parse_retry_after_ms(const ix::WebSocketHttpHeaders& headers) {
    for (const auto& kv : headers) {
        std::string lower = kv.first;
        for (char& ch : lower) {
            ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
        }
        if (lower == "retry-after") {
            try {
                double secs = std::stod(kv.second);
                if (std::isfinite(secs) && secs >= 0.0) {
                    int64_t ms = static_cast<int64_t>(secs * 1000.0);
                    return std::clamp<int64_t>(ms, 100, 5000);
                }
            } catch (...) {
            }
        }
    }
    return std::nullopt;
}

bool is_finite_number(const nlohmann::json& v) {
    if (!v.is_number()) {
        return false;
    }
    double d = v.get<double>();
    return std::isfinite(d);
}

/// Strict validation of a Span-03 v2 FrameResult `answers` array (P2).
bool validate_result_answers(const nlohmann::json& answers, std::string& err_out) {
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

} // namespace

// ============================================================================
// CreateStreamResponse & StreamStatus
// ============================================================================

CreateStreamResponse CreateStreamResponse::from_json(const nlohmann::json& j) {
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

nlohmann::json CreateStreamResponse::to_json() const {
    return nlohmann::json{
        {"id", id},
        {"ws_url", ws_url},
        {"token", token},
        {"hold_seconds", hold_seconds},
    };
}

StreamStatus StreamStatus::from_json(const nlohmann::json& j) {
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

nlohmann::json StreamStatus::to_json() const {
    nlohmann::json j = nlohmann::json::object();
    j["id"] = id;
    j["status"] = status ? nlohmann::json(*status) : nlohmann::json(nullptr);
    j["last_seq_in"] = last_seq_in ? nlohmann::json(*last_seq_in) : nlohmann::json(nullptr);
    j["last_result_out"] = last_result_out ? nlohmann::json(*last_result_out) : nlohmann::json(nullptr);
    j["delay_ms"] = delay_ms ? nlohmann::json(*delay_ms) : nlohmann::json(nullptr);
    j["elapsed_s"] = elapsed_s ? nlohmann::json(*elapsed_s) : nlohmann::json(nullptr);
    return j;
}

// ============================================================================
// LiveStream::Impl
// ============================================================================
// Strict lock hierarchy: close_mu -> shared_mu -> loop_mu -> (result_mu | event_mu)

struct LiveStream::Impl {
    enum class WsEventKind {
        Open,
        Text,
        Close,
        Error,
    };

    struct WsEvent {
        uint64_t gen = 0;
        WsEventKind kind = WsEventKind::Error;
        std::string text;
        int close_code = 1000;
        std::string reason;
    };

    struct OutboundFrame {
        std::optional<uint64_t> seq;
        std::vector<uint8_t> encoded;
    };

    using ResultItem = std::variant<nlohmann::json, OpenWatchError>;

    OpenWatchClient client;
    CreateStreamResponse created;
    uint8_t fps = 5;

    // Serializes close() and ~Impl() (CP2)
    std::mutex close_mu;
    bool delete_sent = false;

    // Protected by shared_mu: replay buffer, filter engine, pacing, stream state & error
    mutable std::mutex shared_mu;
    std::map<std::string, uint64_t> dropped_frames;
    ReplayBuffer replay;
    FilterEngine engine;
    uint64_t next_image_seq = 0;
    const std::chrono::steady_clock::time_point started = std::chrono::steady_clock::now();
    uint64_t last_ms = 0;
    std::map<uint64_t, uint64_t> timestamps;

    uint64_t elapsed_ms() const {
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - started).count());
    }

    void record_time(uint64_t seq, uint64_t t_ms) {
        last_ms = t_ms;
        timestamps[seq] = t_ms;
        if (timestamps.size() > DEFAULT_MAX_BUFFER_FRAMES) timestamps.erase(timestamps.begin());
    }
    std::optional<double> max_fps;
    std::optional<std::chrono::steady_clock::time_point> last_paced;
    StreamState stream_state = StreamState::Connecting;
    std::optional<OpenWatchError> last_err;
    bool closed = false;

    // Protected by loop_mu: WS inbox, outbound frames, shutdown flags
    std::mutex loop_mu;
    std::condition_variable loop_cv;
    std::deque<WsEvent> inbox;
    std::deque<OutboundFrame> outbound;
    bool end_requested = false;
    bool force_stop = false;
    bool worker_done = false;
    std::condition_variable done_cv;

    // Protected by result_mu: incoming FrameResults or fatal errors + closed flag (P13)
    std::mutex result_mu;
    std::condition_variable result_cv;
    std::deque<ResultItem> result_queue;
    bool result_closed = false;

    // Protected by event_mu: emitted semantic StreamEvents + closed flag (P13)
    std::mutex event_mu;
    std::condition_variable event_cv;
    std::deque<StreamEvent> event_queue;
    bool event_closed = false;

    // Owned exclusively by initial attach (before worker starts) and then by worker_thread
    std::unique_ptr<ix::WebSocket> ws;
    uint64_t current_gen = 0;
    std::thread worker_thread;

    Impl(OpenWatchClient c, CreateStreamResponse cr, uint8_t f, FilterEngine eng)
        : client(std::move(c)),
          created(std::move(cr)),
          fps(f),
          replay(),
          engine(std::move(eng)) {}

    ~Impl() {
        try {
            close_stream();
        } catch (...) {
        }
    }

    std::unique_ptr<ix::WebSocket> start_ws_socket(const std::string& url, uint64_t gen) {
        auto sock = std::make_unique<ix::WebSocket>();
        sock->setUrl(url);
        sock->disableAutomaticReconnection();
        sock->disablePerMessageDeflate();
        sock->setHandshakeTimeout(WS_CONNECT_TIMEOUT_S);
        sock->setPingInterval(20);
        if (url.rfind("wss://", 0) == 0) {
            sock->setTLSOptions(default_tls_options());
        }
        sock->setOnMessageCallback([this, gen](const ix::WebSocketMessagePtr& msg) {
            if (!msg) {
                return;
            }
            WsEvent ev;
            ev.gen = gen;
            switch (msg->type) {
                case ix::WebSocketMessageType::Open:
                    ev.kind = WsEventKind::Open;
                    break;
                case ix::WebSocketMessageType::Message:
                    if (!msg->binary) {
                        ev.kind = WsEventKind::Text;
                        ev.text = msg->str;
                    } else {
                        return;
                    }
                    break;
                case ix::WebSocketMessageType::Close:
                    ev.kind = WsEventKind::Close;
                    ev.close_code = static_cast<int>(msg->closeInfo.code);
                    ev.reason = msg->closeInfo.reason;
                    break;
                case ix::WebSocketMessageType::Error:
                    ev.kind = WsEventKind::Error;
                    ev.reason = msg->errorInfo.reason;
                    break;
                default:
                    return;
            }
            {
                std::lock_guard<std::mutex> lk(loop_mu);
                inbox.push_back(std::move(ev));
            }
            loop_cv.notify_all();
        });
        sock->start();
        return sock;
    }

    void set_state(StreamState st) {
        std::lock_guard<std::mutex> slk(shared_mu);
        if (stream_state == StreamState::Failed || stream_state == StreamState::Closed) {
            return;
        }
        stream_state = st;
    }

    void mark_terminal(StreamState st, std::optional<OpenWatchError> err = std::nullopt) {
        std::scoped_lock lk(shared_mu, loop_mu);
        if (stream_state != StreamState::Failed) {
            stream_state = st;
        }
        if (err.has_value() && !last_err.has_value()) {
            last_err = *err;
        }
        closed = true;
    }

    void push_result(ResultItem item) {
        {
            std::lock_guard<std::mutex> lk(result_mu);
            const bool is_err = std::holds_alternative<OpenWatchError>(item);
            if (is_err) {
                // Never drop a terminal error; evict oldest non-error result if at cap.
                while (result_queue.size() >= MAX_RESULT_QUEUE) {
                    auto it = std::find_if(
                        result_queue.begin(),
                        result_queue.end(),
                        [](const ResultItem& r) { return !std::holds_alternative<OpenWatchError>(r); }
                    );
                    if (it != result_queue.end()) {
                        result_queue.erase(it);
                    } else {
                        break;
                    }
                }
                result_queue.push_back(std::move(item));
            } else {
                while (result_queue.size() >= MAX_RESULT_QUEUE) {
                    auto it = std::find_if(
                        result_queue.begin(),
                        result_queue.end(),
                        [](const ResultItem& r) { return !std::holds_alternative<OpenWatchError>(r); }
                    );
                    if (it != result_queue.end()) {
                        result_queue.erase(it);
                    } else {
                        break;
                    }
                }
                result_queue.push_back(std::move(item));
            }
        }
        result_cv.notify_all();
    }

    void push_events(const std::vector<StreamEvent>& evs, bool preserve_terminal = false) {
        if (evs.empty()) {
            return;
        }
        {
            std::lock_guard<std::mutex> lk(event_mu);
            for (const auto& ev : evs) {
                if (event_queue.size() >= MAX_EVENT_QUEUE) {
                    if (preserve_terminal) {
                        auto it = std::find_if(
                            event_queue.begin(),
                            event_queue.end(),
                            [](const StreamEvent& existing) {
                                return existing.type != StreamEventType::StateEnded;
                            }
                        );
                        if (it != event_queue.end()) {
                            event_queue.erase(it);
                        } else {
                            event_queue.pop_front();
                        }
                    } else {
                        event_queue.pop_front();
                    }
                }
                event_queue.push_back(ev);
            }
        }
        event_cv.notify_all();
    }

    OpenWatchError make_ws_close_error(int code, const std::string& reason) const {
        std::string msg = reason.empty()
            ? ("WebSocket closed with code " + std::to_string(code))
            : ("WebSocket closed with code " + std::to_string(code) + ": " + reason);
        return OpenWatchError(
            error_code_from_ws_close(code),
            msg,
            std::nullopt,
            code,
            close_action_to_string(classify_close_code(code))
        );
    }

    /// P5: Wait for BOTH WebSocket Open AND initial server `{"type":"ack","seq":N}` before returning.
    void attach_initial() {
        ensure_net_system();
        std::string url = build_ws_attach_url(created.ws_url, created.token, 0);
        current_gen = 1;
        ws = start_ws_socket(url, current_gen);

        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(WS_CONNECT_TIMEOUT_S);
        bool opened = false;
        std::unique_lock<std::mutex> lk(loop_mu);
        while (true) {
            bool predicate = loop_cv.wait_until(lk, deadline, [&]() {
                return !inbox.empty();
            });
            if (!predicate) {
                lk.unlock();
                ws->stop();
                ws.reset();
                OpenWatchError err(
                    ErrorCode::Transport,
                    opened ? "WebSocket timed out waiting for initial server ack"
                           : "WebSocket initial connect timed out"
                );
                mark_terminal(StreamState::Failed, err);
                throw err;
            }

            WsEvent ev = std::move(inbox.front());
            inbox.pop_front();
            if (ev.gen != current_gen) {
                continue;
            }
            if (ev.kind == WsEventKind::Open) {
                opened = true;
                continue;
            }
            if (ev.kind == WsEventKind::Close) {
                lk.unlock();
                ws->stop();
                ws.reset();
                OpenWatchError err = make_ws_close_error(ev.close_code, ev.reason);
                mark_terminal(StreamState::Failed, err);
                throw err;
            }
            if (ev.kind == WsEventKind::Error) {
                lk.unlock();
                ws->stop();
                ws.reset();
                OpenWatchError err(ErrorCode::Transport, "WebSocket connect failed: " + ev.reason);
                mark_terminal(StreamState::Failed, err);
                throw err;
            }
            if (ev.kind == WsEventKind::Text) {
                lk.unlock();
                nlohmann::json msg;
                try {
                    msg = nlohmann::json::parse(ev.text);
                } catch (const std::exception& e) {
                    ws->stop();
                    ws.reset();
                    OpenWatchError err(
                        ErrorCode::Protocol,
                        std::string("malformed initial server JSON: ") + e.what(),
                        std::nullopt,
                        std::nullopt,
                        "protocol_error",
                        false
                    );
                    mark_terminal(StreamState::Failed, err);
                    throw err;
                }
                if (!msg.is_object() || !msg.contains("type") || !msg["type"].is_string()) {
                    ws->stop();
                    ws.reset();
                    OpenWatchError err(
                        ErrorCode::Protocol,
                        "malformed initial server message: missing string 'type'",
                        std::nullopt,
                        std::nullopt,
                        "protocol_error",
                        false
                    );
                    mark_terminal(StreamState::Failed, err);
                    throw err;
                }
                std::string mtype = msg["type"].get<std::string>();
                if (mtype == "ack") {
                    if (msg.contains("seq") && msg["seq"].is_number_unsigned()) {
                        uint64_t initial_ack_seq = msg["seq"].get<uint64_t>();
                        {
                            std::lock_guard<std::mutex> slk(shared_mu);
                            replay.apply_server_ack(initial_ack_seq);
                            stream_state = StreamState::Open;
                        }
                        break;
                    }
                    ws->stop();
                    ws.reset();
                    OpenWatchError err(
                        ErrorCode::Protocol,
                        "malformed initial server ack: missing non-negative integer 'seq'",
                        std::nullopt,
                        std::nullopt,
                        "protocol_error",
                        false
                    );
                    mark_terminal(StreamState::Failed, err);
                    throw err;
                }
                if (mtype != "result" && mtype != "ended") {
                    // N7: Ignore unrecognized forward-compatible server message types.
                    lk.lock();
                    continue;
                }
                ws->stop();
                ws.reset();
                OpenWatchError err(
                    ErrorCode::Protocol,
                    "expected initial server ack, got message type '" + mtype + "'",
                    std::nullopt,
                    std::nullopt,
                    "protocol_error",
                    false
                );
                mark_terminal(StreamState::Failed, err);
                throw err;
            }
        }

        worker_thread = std::thread([this]() { run_ws_loop(); });
    }

    void run_ws_loop() {
        using clock = std::chrono::steady_clock;
        uint64_t last_sent_ack = 0;
        uint64_t image_base = 0;
        bool ending = false;
        clock::time_point end_deadline = clock::now();
        bool reconnecting = false;
        std::optional<clock::time_point> reconnect_deadline;
        uint64_t pre_drop_client_ack = 0;
        uint64_t pre_drop_server_ack = 0;
        std::optional<uint64_t> replayed_up_to;
        const uint64_t hold_secs = std::max<uint64_t>(created.hold_seconds, 1);
        auto last_attached_at = clock::now();
        auto next_ack_at = clock::now() + std::chrono::seconds(ACK_INTERVAL_S);

        auto fail_stream = [&](const OpenWatchError& err) {
            mark_terminal(StreamState::Failed, err);
            push_result(err);
        };

        auto finish_clean = [&]() {
            mark_terminal(StreamState::Closed);
        };

        auto enter_reconnect = [&]() -> bool {
            // N4: Reset stale deadline if the stream stayed attached and healthy
            // for at least hold_seconds, so an idle stream gets a fresh budget.
            if (reconnect_deadline.has_value()
                && (clock::now() - last_attached_at) >= std::chrono::seconds(hold_secs)) {
                reconnect_deadline.reset();
            }
            // P3: Establish persistent deadline once; do NOT reset until forward progress
            // or a full healthy hold_seconds window has elapsed.
            if (!reconnect_deadline.has_value()) {
                reconnect_deadline = clock::now() + std::chrono::seconds(hold_secs);
                std::lock_guard<std::mutex> slk(shared_mu);
                pre_drop_client_ack = replay.client_ack();
                pre_drop_server_ack = replay.server_ack();
            } else if (clock::now() >= *reconnect_deadline) {
                fail_stream(OpenWatchError(
                    ErrorCode::Transport,
                    "failed to reconnect within hold_seconds"
                ));
                return false;
            }
            set_state(StreamState::Reconnecting);
            reconnecting = true;
            return true;
        };

        while (true) {
            if (reconnecting) {
                if (!reconnect_deadline.has_value()) {
                    reconnect_deadline = clock::now() + std::chrono::seconds(hold_secs);
                    std::lock_guard<std::mutex> slk(shared_mu);
                    pre_drop_client_ack = replay.client_ack();
                    pre_drop_server_ack = replay.server_ack();
                }
                uint32_t attempt = 0;
                bool reconnected = false;
                bool clean_ended = false;
                std::optional<OpenWatchError> fatal_err;

                while (clock::now() < *reconnect_deadline) {
                    {
                        std::lock_guard<std::mutex> lk(loop_mu);
                        if (end_requested || force_stop) {
                            clean_ended = true;
                            break;
                        }
                    }

                    ++attempt;
                    uint64_t backoff_ms = std::min<uint64_t>(
                        3000,
                        150ULL * (1ULL << std::min<uint32_t>(attempt - 1, 5))
                    );
                    auto now = clock::now();
                    if (now >= *reconnect_deadline) {
                        break;
                    }
                    auto sleep_until = std::min(
                        now + std::chrono::milliseconds(backoff_ms),
                        *reconnect_deadline
                    );

                    {
                        std::unique_lock<std::mutex> lk(loop_mu);
                        loop_cv.wait_until(lk, sleep_until, [&]() {
                            return end_requested || force_stop;
                        });
                        if (end_requested || force_stop) {
                            clean_ended = true;
                            break;
                        }
                    }

                    if (clock::now() >= *reconnect_deadline) {
                        break;
                    }

                    if (ws) {
                        ws->stop();
                        ws.reset();
                    }

                    uint64_t c_ack = 0;
                    {
                        std::lock_guard<std::mutex> lk(shared_mu);
                        c_ack = replay.client_ack();
                    }

                    std::string url;
                    try {
                        url = build_ws_attach_url(created.ws_url, created.token, c_ack);
                        if (image_base > 0) {
                            url += "&image_base=" + std::to_string(image_base)
                                + "&image_elapsed_ms=" + std::to_string(elapsed_ms());
                        }
                    } catch (const OpenWatchError& e) {
                        fatal_err = e;
                        break;
                    }

                    ++current_gen;
                    const uint64_t gen = current_gen;
                    {
                        std::lock_guard<std::mutex> lk(loop_mu);
                        inbox.clear();
                    }
                    ws = start_ws_socket(url, gen);

                    // Phase 1: wait for Open (or Close/Error) up to min(WS_CONNECT_TIMEOUT_S, remaining).
                    auto attempt_deadline = std::min(
                        clock::now() + std::chrono::seconds(WS_CONNECT_TIMEOUT_S),
                        *reconnect_deadline
                    );
                    bool opened = false;
                    bool abort_attempt = false;

                    while (!opened && !abort_attempt && clock::now() < attempt_deadline) {
                        std::unique_lock<std::mutex> lk(loop_mu);
                        bool got = loop_cv.wait_until(lk, attempt_deadline, [&]() {
                            return end_requested || force_stop || !inbox.empty();
                        });
                        if (end_requested || force_stop) {
                            clean_ended = true;
                            abort_attempt = true;
                            break;
                        }
                        if (!got) {
                            abort_attempt = true;
                            break;
                        }
                        while (!inbox.empty()) {
                            WsEvent ev = std::move(inbox.front());
                            inbox.pop_front();
                            if (ev.gen != gen) {
                                continue;
                            }
                            if (ev.kind == WsEventKind::Open) {
                                opened = true;
                                break;
                            }
                            if (ev.kind == WsEventKind::Close) {
                                if (ev.close_code == 1000) {
                                    clean_ended = true;
                                } else if (!is_retryable_close_code(ev.close_code)) {
                                    fatal_err = make_ws_close_error(ev.close_code, ev.reason);
                                }
                                abort_attempt = true;
                                break;
                            }
                            if (ev.kind == WsEventKind::Error) {
                                abort_attempt = true;
                                break;
                            }
                        }
                    }

                    if (clean_ended || fatal_err.has_value()) {
                        break;
                    }
                    if (!opened) {
                        continue;
                    }

                    // Phase 2: wait for server's reattach Ack (or Ended / permanent Close).
                    auto ack_deadline = std::min(
                        clock::now() + std::chrono::seconds(WS_CONNECT_TIMEOUT_S),
                        *reconnect_deadline
                    );
                    while (clock::now() < ack_deadline) {
                        std::unique_lock<std::mutex> lk(loop_mu);
                        bool got = loop_cv.wait_until(lk, ack_deadline, [&]() {
                            return end_requested || force_stop || !inbox.empty();
                        });
                        if (end_requested || force_stop) {
                            clean_ended = true;
                            break;
                        }
                        if (!got) {
                            break;
                        }
                        WsEvent ev = std::move(inbox.front());
                        inbox.pop_front();
                        lk.unlock();

                        if (ev.gen != gen) {
                            continue;
                        }
                        if (ev.kind == WsEventKind::Close) {
                            if (ev.close_code == 1000) {
                                clean_ended = true;
                            } else if (!is_retryable_close_code(ev.close_code)) {
                                fatal_err = make_ws_close_error(ev.close_code, ev.reason);
                            }
                            break;
                        }
                        if (ev.kind == WsEventKind::Error) {
                            break;
                        }
                        if (ev.kind == WsEventKind::Text) {
                            nlohmann::json msg;
                            try {
                                msg = nlohmann::json::parse(ev.text);
                            } catch (const std::exception& e) {
                                fatal_err = OpenWatchError(
                                    ErrorCode::Protocol,
                                    std::string("malformed JSON on reattach: ") + e.what(),
                                    std::nullopt,
                                    std::nullopt,
                                    "protocol_error",
                                    false
                                );
                                break;
                            }
                            if (!msg.is_object() || !msg.contains("type") || !msg["type"].is_string()) {
                                fatal_err = OpenWatchError(
                                    ErrorCode::Protocol,
                                    "malformed server message on reattach: missing string 'type'",
                                    std::nullopt,
                                    std::nullopt,
                                    "protocol_error",
                                    false
                                );
                                break;
                            }
                            std::string mtype = msg["type"].get<std::string>();
                            if (mtype == "ack") {
                                if (!msg.contains("seq") || !msg["seq"].is_number_unsigned()) {
                                    fatal_err = OpenWatchError(
                                        ErrorCode::Protocol,
                                        "malformed server ack on reattach: missing non-negative integer 'seq'",
                                        std::nullopt,
                                        std::nullopt,
                                        "protocol_error",
                                        false
                                    );
                                    break;
                                }
                                uint64_t server_ack_seq = msg["seq"].get<uint64_t>();
                                std::vector<std::vector<uint8_t>> to_replay;
                                std::optional<uint64_t> max_seq;
                                {
                                    std::lock_guard<std::mutex> slk(shared_mu);
                                    replay.apply_server_ack(server_ack_seq);
                                    auto frames = replay.frames_from(server_ack_seq);
                                    if (!frames.empty()) {
                                        max_seq = frames.back().seq;
                                    }
                                    to_replay.reserve(frames.size());
                                    for (const auto& f : frames) {
                                        try {
                                            to_replay.push_back(encode_v2_frame(f.seq, f.vp9, f.t_ms));
                                        } catch (const std::exception& error) {
                                            fatal_err = OpenWatchError(
                                                ErrorCode::Protocol, "cannot replay VP9 frame " +
                                                std::to_string(f.seq) + ": " + error.what());
                                            break;
                                        }
                                    }
                                }
                                if (fatal_err) break;
                                bool send_ok = true;
                                for (const auto& enc : to_replay) {
                                    std::string bin(
                                        reinterpret_cast<const char*>(enc.data()),
                                        enc.size()
                                    );
                                    auto info = ws->sendBinary(bin);
                                    if (!info.success) {
                                        send_ok = false;
                                        break;
                                    }
                                }
                                if (send_ok) {
                                    if (max_seq.has_value()) {
                                        replayed_up_to = replayed_up_to.has_value()
                                            ? std::max(*replayed_up_to, *max_seq)
                                            : *max_seq;
                                    }
                                    // P3: Only reset persistent deadline if server_ack made forward progress!
                                    if (server_ack_seq > pre_drop_server_ack) {
                                        reconnect_deadline.reset();
                                    }
                                    reconnected = true;
                                }
                                break;
                            } else if (mtype == "ended") {
                                if ((msg.contains("reason") && !msg["reason"].is_null() && !msg["reason"].is_string())
                                    || (msg.contains("duration_s") && !msg["duration_s"].is_null()
                                        && !is_finite_number(msg["duration_s"]))) {
                                    fatal_err = OpenWatchError(
                                        ErrorCode::Protocol,
                                        "malformed server ended message on reattach",
                                        std::nullopt,
                                        std::nullopt,
                                        "protocol_error",
                                        false
                                    );
                                    break;
                                }
                                clean_ended = true;
                                break;
                            } else if (mtype == "result") {
                                fatal_err = OpenWatchError(
                                    ErrorCode::Protocol,
                                    "unexpected server message on reattach: '" + mtype + "'",
                                    std::nullopt,
                                    std::nullopt,
                                    "protocol_error",
                                    false
                                );
                                break;
                            } else {
                                // N7: Ignore unrecognized forward-compatible server message types.
                                continue;
                            }
                        }
                    }

                    if (reconnected || clean_ended || fatal_err.has_value()) {
                        break;
                    }
                }

                if (fatal_err.has_value()) {
                    fail_stream(*fatal_err);
                    break;
                }
                if (clean_ended) {
                    finish_clean();
                    break;
                }
                if (!reconnected) {
                    fail_stream(OpenWatchError(
                        ErrorCode::Transport,
                        "failed to reconnect within hold_seconds"
                    ));
                    break;
                }
                reconnecting = false;
                last_attached_at = clock::now();
                set_state(StreamState::Open);
                next_ack_at = clock::now() + std::chrono::seconds(ACK_INTERVAL_S);
            }

            // Wait for work: incoming WS messages, outbound frames, periodic ack, or end signal.
            std::deque<WsEvent> local_inbox;
            std::deque<OutboundFrame> local_outbound;
            bool trigger_end = false;
            bool should_exit = false;
            bool tx_backpressured = (ws && ws->bufferedAmount() > MAX_WS_TX_BUFFER_BYTES);

            {
                std::unique_lock<std::mutex> lk(loop_mu);
                auto wake_at = ending ? std::min(next_ack_at, end_deadline) : next_ack_at;
                if (tx_backpressured && !outbound.empty()) {
                    wake_at = std::min(wake_at, clock::now() + std::chrono::milliseconds(20));
                }
                loop_cv.wait_until(lk, wake_at, [&]() {
                    if (force_stop) return true;
                    if (!inbox.empty()) return true;
                    if (!ending && end_requested) return true;
                    if (!ending && !tx_backpressured && !outbound.empty()) return true;
                    return false;
                });

                if (force_stop) {
                    should_exit = true;
                } else {
                    local_inbox.swap(inbox);
                    if (!ending && end_requested) {
                        // P11: Flush ALL accepted outbound frames BEFORE sending {"type":"end"}!
                        local_outbound.swap(outbound);
                        trigger_end = true;
                        ending = true;
                        end_deadline = clock::now() + std::chrono::seconds(END_DRAIN_TIMEOUT_S);
                    } else if (!ending && !tx_backpressured) {
                        local_outbound.swap(outbound);
                    }
                }
            }

            if (should_exit) {
                finish_clean();
                break;
            }

            // 1. Process incoming WebSocket events.
            bool clean_done = false;
            bool fatal_done = false;
            for (auto& ev : local_inbox) {
                if (ev.gen != current_gen) {
                    continue;
                }
                if (ev.kind == WsEventKind::Text) {
                    try {
                        nlohmann::json msg = nlohmann::json::parse(ev.text);
                        if (!msg.is_object() || !msg.contains("type") || !msg["type"].is_string()) {
                            fail_stream(OpenWatchError(
                                ErrorCode::Protocol,
                                "malformed server message: expected JSON object with string 'type'",
                                std::nullopt,
                                std::nullopt,
                                "protocol_error",
                                false
                            ));
                            fatal_done = true;
                            break;
                        }
                        std::string mtype = msg["type"].get<std::string>();
                        if (mtype == "ack") {
                            if (!msg.contains("seq") || !msg["seq"].is_number_unsigned()) {
                                fail_stream(OpenWatchError(
                                    ErrorCode::Protocol,
                                    "malformed server ack: missing non-negative integer 'seq'",
                                    std::nullopt,
                                    std::nullopt,
                                    "protocol_error",
                                    false
                                ));
                                fatal_done = true;
                                break;
                            }
                            uint64_t seq = msg["seq"].get<uint64_t>();
                            {
                                std::lock_guard<std::mutex> slk(shared_mu);
                                replay.apply_server_ack(seq);
                            }
                            if (reconnect_deadline.has_value() && seq > pre_drop_server_ack) {
                                reconnect_deadline.reset();
                            }
                        } else if (mtype == "dropped") {
                            if (!msg.contains("count") || !msg["count"].is_number_unsigned()
                                || msg["count"] == 0 || !msg.contains("reason") || !msg["reason"].is_string()) {
                                fail_stream(OpenWatchError(ErrorCode::Protocol, "invalid dropped notification"));
                                fatal_done = true;
                                break;
                            }
                            std::lock_guard<std::mutex> slk(shared_mu);
                            dropped_frames[msg["reason"].get<std::string>()] += msg["count"].get<uint64_t>();
                        } else if (mtype == "result") {
                            if (!msg.contains("seq") || !msg["seq"].is_number_unsigned()) {
                                fail_stream(OpenWatchError(
                                    ErrorCode::Protocol,
                                    "malformed server result: missing non-negative integer 'seq'",
                                    std::nullopt,
                                    std::nullopt,
                                    "protocol_error",
                                    false
                                ));
                                fatal_done = true;
                                break;
                            }
                            if (msg.contains("latency_ms") && !msg["latency_ms"].is_null()
                                && !is_finite_number(msg["latency_ms"])) {
                                fail_stream(OpenWatchError(
                                    ErrorCode::Protocol,
                                    "malformed server result: latency_ms must be a number",
                                    std::nullopt,
                                    std::nullopt,
                                    "protocol_error",
                                    false
                                ));
                                fatal_done = true;
                                break;
                            }
                            nlohmann::json err_val = nullptr;
                            if (msg.contains("error") && !msg["error"].is_null()) {
                                err_val = msg["error"].is_string()
                                    ? msg["error"]
                                    : nlohmann::json(msg["error"].dump());
                            }
                            nlohmann::json answers = nlohmann::json::array();
                            if (msg.contains("answers")) {
                                std::string ans_err;
                                if (!validate_result_answers(msg["answers"], ans_err)) {
                                    fail_stream(OpenWatchError(
                                        ErrorCode::Protocol,
                                        "malformed server result: " + ans_err,
                                        std::nullopt,
                                        std::nullopt,
                                        "protocol_error",
                                        false
                                    ));
                                    fatal_done = true;
                                    break;
                                }
                                answers = msg["answers"];
                            } else if (err_val.is_null()) {
                                fail_stream(OpenWatchError(
                                    ErrorCode::Protocol,
                                    "malformed server result: missing 'answers'",
                                    std::nullopt,
                                    std::nullopt,
                                    "protocol_error",
                                    false
                                ));
                                fatal_done = true;
                                break;
                            }

                            uint64_t seq = msg["seq"].get<uint64_t>();
                            double latency_ms = (msg.contains("latency_ms") && msg["latency_ms"].is_number())
                                ? msg["latency_ms"].get<double>()
                                : 0.0;

                            nlohmann::json fr{
                                {"seq", seq},
                                {"answers", std::move(answers)},
                                {"error", std::move(err_val)},
                                {"latency_ms", latency_ms},
                            };

                            if (msg.contains("client_seq")) {
                                if (!msg["client_seq"].is_number_unsigned()) {
                                    fail_stream(OpenWatchError(ErrorCode::Protocol, "invalid client_seq"));
                                    fatal_done = true;
                                    break;
                                }
                                fr["client_seq"] = msg["client_seq"];
                            }

                            // P4: Drop any result with seq < client_ack BEFORE delivery and BEFORE filter evaluation!
                            bool is_duplicate = false;
                            std::vector<StreamEvent> emitted;
                            {
                                std::lock_guard<std::mutex> slk(shared_mu);
                                if (seq < replay.client_ack()) {
                                    is_duplicate = true;
                                } else {
                                    const auto input = fr.value("client_seq", seq);
                                    const auto it = timestamps.find(input);
                                    fr["t"] = static_cast<double>(it == timestamps.end() ? elapsed_ms() : it->second) / 1000.0;
                                    replay.record_result_received(seq);
                                    emitted = engine.process_frame(fr);
                                }
                            }
                            if (is_duplicate) {
                                continue;
                            }
                            // P3: Genuine new frame result advances client_ack -> forward progress made.
                            if (reconnect_deadline.has_value() && (seq + 1) > pre_drop_client_ack) {
                                reconnect_deadline.reset();
                            }
                            push_events(emitted);
                            push_result(std::move(fr));
                        } else if (mtype == "ended") {
                            if ((msg.contains("reason") && !msg["reason"].is_null() && !msg["reason"].is_string())
                                || (msg.contains("duration_s") && !msg["duration_s"].is_null()
                                    && !is_finite_number(msg["duration_s"]))) {
                                fail_stream(OpenWatchError(
                                    ErrorCode::Protocol,
                                    "malformed server ended message",
                                    std::nullopt,
                                    std::nullopt,
                                    "protocol_error",
                                    false
                                ));
                                fatal_done = true;
                                break;
                            }
                            finish_clean();
                            clean_done = true;
                            break;
                        } else {
                            // N7: Ignore unrecognized server message types (e.g. "stats") for forward compatibility.
                            continue;
                        }
                    } catch (const std::exception& e) {
                        // P2: Never let nlohmann::json::exception or any exception terminate the worker!
                        fail_stream(OpenWatchError(
                            ErrorCode::Protocol,
                            std::string("malformed server message: ") + e.what(),
                            std::nullopt,
                            std::nullopt,
                            "protocol_error",
                            false
                        ));
                        fatal_done = true;
                        break;
                    }
                } else if (ev.kind == WsEventKind::Close) {
                    if (ending && ev.close_code != 1000) {
                        fail_stream(OpenWatchError(ErrorCode::Transport,
                            "WebSocket closed during drain (" + std::to_string(ev.close_code) + ")"));
                        fatal_done = true;
                        break;
                    }
                    if (ev.close_code == 1000) {
                        finish_clean();
                        clean_done = true;
                        break;
                    }
                    if (is_retryable_close_code(ev.close_code)) {
                        if (!enter_reconnect()) {
                            fatal_done = true;
                        }
                        break;
                    }
                    fail_stream(make_ws_close_error(ev.close_code, ev.reason));
                    fatal_done = true;
                    break;
                } else if (ev.kind == WsEventKind::Error) {
                    if (ending) {
                        fail_stream(OpenWatchError(ErrorCode::Transport, "connection lost during drain"));
                        fatal_done = true;
                        break;
                    }
                    if (!enter_reconnect()) {
                        fatal_done = true;
                    }
                    break;
                }
            }

            if (clean_done || fatal_done) {
                break;
            }
            if (reconnecting) {
                // Re-queue unsent frames at front of outbound so they aren't lost on reconnect.
                if (!local_outbound.empty()) {
                    std::lock_guard<std::mutex> lk(loop_mu);
                    while (!local_outbound.empty()) {
                        outbound.push_front(std::move(local_outbound.back()));
                        local_outbound.pop_back();
                    }
                }
                continue;
            }

            // 2. Send outbound frames (with H4 reconnect deduplication, P8 tx buffer guard, P11 flush before end).
            if (ws && !local_outbound.empty()) {
                bool send_failed = false;
                while (!local_outbound.empty()) {
                    // P8: Guard IXWebSocket tx buffer growth during normal operation.
                    if (!trigger_end && ws->bufferedAmount() > MAX_WS_TX_BUFFER_BYTES) {
                        std::lock_guard<std::mutex> lk(loop_mu);
                        while (!local_outbound.empty()) {
                            outbound.push_front(std::move(local_outbound.back()));
                            local_outbound.pop_back();
                        }
                        break;
                    }
                    auto cmd = std::move(local_outbound.front());
                    local_outbound.pop_front();
                    if (cmd.seq.has_value() && replayed_up_to.has_value() && *cmd.seq <= *replayed_up_to) {
                        continue;
                    }
                    std::string bin(
                        reinterpret_cast<const char*>(cmd.encoded.data()),
                        cmd.encoded.size()
                    );
                    if (!cmd.seq.has_value()) ++image_base;
                    auto info = ws->sendBinary(bin);
                    if (!info.success) {
                        send_failed = true;
                        break;
                    }
                }
                if (send_failed) {
                    if (ending) {
                        fail_stream(OpenWatchError(ErrorCode::Transport, "failed to flush frames"));
                        break;
                    }
                    {
                        std::lock_guard<std::mutex> lk(loop_mu);
                        while (!local_outbound.empty()) {
                            outbound.push_front(std::move(local_outbound.back()));
                            local_outbound.pop_back();
                        }
                    }
                    if (!enter_reconnect()) {
                        break;
                    }
                    continue;
                }
            }

            // P11: Send {"type":"end"} AFTER flushing all accepted outbound frames.
            if (trigger_end && ws && !ws->sendText(R"({"type":"end"})").success) {
                fail_stream(OpenWatchError(ErrorCode::Transport, "failed to send end"));
                break;
            }

            if (ending && clock::now() >= end_deadline) {
                finish_clean();
                break;
            }

            // 3. Periodic 1s client ack.
            if (!ending && ws && clock::now() >= next_ack_at) {
                next_ack_at = clock::now() + std::chrono::seconds(ACK_INTERVAL_S);
                uint64_t cur_ack = 0;
                {
                    std::lock_guard<std::mutex> slk(shared_mu);
                    cur_ack = replay.client_ack();
                }
                if (cur_ack > last_sent_ack) {
                    std::string ack_txt = nlohmann::json{
                        {"type", "ack"},
                        {"seq", cur_ack},
                    }.dump();
                    auto info = ws->sendText(ack_txt);
                    if (info.success) {
                        last_sent_ack = cur_ack;
                    } else {
                        if (!enter_reconnect()) {
                            break;
                        }
                    }
                }
            }
        }

        if (ws) {
            ws->stop();
            ws.reset();
        }

        std::vector<StreamEvent> final_events;
        {
            std::lock_guard<std::mutex> slk(shared_mu);
            if (stream_state != StreamState::Failed) {
                stream_state = StreamState::Closed;
            }
            closed = true;
            final_events = engine.finish("stream_ended");
        }
        // P8: Preserve terminal state_ended events even if event_queue was full!
        push_events(final_events, /*preserve_terminal=*/true);

        // P13: Update closed flags UNDER result_mu and event_mu before notifying condvars!
        {
            std::lock_guard<std::mutex> lk(loop_mu);
            worker_done = true;
        }
        done_cv.notify_all();

        {
            std::lock_guard<std::mutex> lk(result_mu);
            result_closed = true;
        }
        result_cv.notify_all();

        {
            std::lock_guard<std::mutex> lk(event_mu);
            event_closed = true;
        }
        event_cv.notify_all();
    }

    void close_stream() {
        // CP2: Serialize concurrent close() and ~Impl() calls so worker_thread is always joined safely.
        std::lock_guard<std::mutex> close_lk(close_mu);

        bool already_deleted = false;
        {
            std::scoped_lock lk(shared_mu, loop_mu);
            if (closed && !worker_thread.joinable() && worker_done) {
                already_deleted = true;
            } else {
                if (stream_state != StreamState::Failed && stream_state != StreamState::Closed) {
                    stream_state = StreamState::Closing;
                }
                closed = true;
                end_requested = true;
            }
        }
        if (already_deleted) {
            return;
        }
        loop_cv.notify_all();

        if (worker_thread.joinable()) {
            {
                std::unique_lock<std::mutex> lk(loop_mu);
                bool finished = done_cv.wait_for(
                    lk,
                    std::chrono::seconds(END_DRAIN_TIMEOUT_S + 1),
                    [&]() { return worker_done; }
                );
                if (!finished) {
                    force_stop = true;
                    loop_cv.notify_all();
                }
            }
            worker_thread.join();
        } else {
            // Worker was never started; stop any open socket and ensure waiters wake up cleanly.
            if (ws) {
                ws->stop();
                ws.reset();
            }
            {
                std::lock_guard<std::mutex> lk(loop_mu);
                worker_done = true;
            }
            {
                std::lock_guard<std::mutex> lk(result_mu);
                result_closed = true;
            }
            result_cv.notify_all();
            {
                std::lock_guard<std::mutex> lk(event_mu);
                event_closed = true;
            }
            event_cv.notify_all();
        }

        if (!delete_sent) {
            delete_sent = true;
            try {
                // N12/N15: Single best-effort DELETE with short timeout (<= 5s, no retry loop).
                client.delete_stream_with_timeout(created.id, END_DRAIN_TIMEOUT_S, false);
            } catch (...) {
                // Best-effort cleanup on close.
            }
        }
    }
};

// ============================================================================
// LiveStream public methods
// ============================================================================

LiveStream::LiveStream(std::shared_ptr<Impl> impl) : impl_(std::move(impl)) {}
LiveStream::LiveStream(LiveStream&& other) noexcept = default;
LiveStream& LiveStream::operator=(LiveStream&& other) noexcept {
    if (this != &other) {
        if (impl_) {
            try {
                impl_->close_stream();
            } catch (...) {
            }
        }
        impl_ = std::move(other.impl_);
    }
    return *this;
}

LiveStream::~LiveStream() {
    if (impl_) {
        try {
            impl_->close_stream();
        } catch (...) {
        }
    }
}

std::string LiveStream::stream_id() const {
    auto impl = impl_;
    if (!impl) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    return impl->created.id;
}

uint8_t LiveStream::fps() const {
    auto impl = impl_;
    if (!impl) {
        return 0;
    }
    return impl->fps;
}

void LiveStream::set_max_fps(std::optional<double> max_fps) {
    auto impl = impl_;
    if (!impl) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    if (max_fps.has_value() && (!std::isfinite(*max_fps) || *max_fps <= 0.0)) {
        throw OpenWatchError(
            ErrorCode::InvalidConfig,
            "max_fps must be finite and > 0"
        );
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    impl->max_fps = max_fps;
}

bool LiveStream::should_send() const {
    auto impl = impl_;
    if (!impl) {
        return false;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    if (!impl->max_fps.has_value() || !impl->last_paced.has_value()) {
        return true;
    }
    double elapsed = std::chrono::duration<double>(
        std::chrono::steady_clock::now() - *impl->last_paced
    ).count();
    return elapsed >= (1.0 / *impl->max_fps) - 1e-6;
}

std::optional<uint64_t> LiveStream::send_vp9(const uint8_t* data, size_t len, std::optional<uint64_t> timestamp) {
    if (!impl_) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    std::vector<uint8_t> vp9(data, data + len);
    return send_vp9(vp9, timestamp);
}

std::optional<uint64_t> LiveStream::send_vp9(const std::vector<uint8_t>& vp9_bytes, std::optional<uint64_t> timestamp) {
    auto impl = impl_;
    if (!impl) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    uint64_t seq = 0;
    {
        // P10: Assign seq AND enqueue outbound frame atomically under the same lock pair!
        std::scoped_lock lk(impl->shared_mu, impl->loop_mu);
        // P1: Reject immediately once closing/closed/failed/worker_done.
        if (impl->closed || impl->worker_done
            || impl->stream_state == StreamState::Closing
            || impl->stream_state == StreamState::Closed
            || impl->stream_state == StreamState::Failed) {
            if (impl->stream_state == StreamState::Failed && impl->last_err.has_value()) {
                throw OpenWatchError(
                    ErrorCode::Closed,
                    "stream failed: " + impl->last_err->message(),
                    impl->last_err->http_status(),
                    impl->last_err->ws_close_code(),
                    impl->last_err->raw_code(),
                    false
                );
            }
            throw OpenWatchError(ErrorCode::Closed, "stream closed");
        }
        // P8: Bounded outbound queue (1024).
        if (impl->outbound.size() >= MAX_OUTBOUND_QUEUE) {
            throw OpenWatchError(ErrorCode::Transport, "outbound frame queue full (max 1024)");
        }
        // P6: NEVER silently drop already-encoded VP9 frames due to max_fps!
        const bool first = impl->timestamps.empty();
        const auto t_ms = timestamp.value_or(first ? impl->elapsed_ms()
                                                  : std::max(impl->elapsed_ms(), impl->last_ms + 1));
        if (!first && t_ms <= impl->last_ms) {
            throw OpenWatchError(ErrorCode::InvalidConfig, "t_ms must strictly increase");
        }
        seq = impl->replay.push(vp9_bytes, t_ms);
        impl->record_time(seq, t_ms);
        std::vector<uint8_t> encoded = encode_v2_frame(seq, vp9_bytes, t_ms);
        impl->last_paced = std::chrono::steady_clock::now();
        impl->outbound.push_back(Impl::OutboundFrame{seq, std::move(encoded)});
    }
    impl->loop_cv.notify_all();
    return seq;
}

std::optional<uint64_t> LiveStream::send_image(const uint8_t* data, size_t len) {
    if (!impl_) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    if (!data || len == 0) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "image payload must not be empty");
    }
    std::vector<uint8_t> image_bytes(data, data + len);
    return send_image(image_bytes);
}

std::optional<uint64_t> LiveStream::send_image(const std::vector<uint8_t>& image_bytes) {
    auto impl = impl_;
    if (!impl) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    if (image_bytes.empty()) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "image payload must not be empty");
    }
    uint64_t seq = 0;
    {
        // P10: Assign seq AND enqueue outbound frame atomically under the same lock pair!
        std::scoped_lock lk(impl->shared_mu, impl->loop_mu);
        // P1: Reject immediately once closing/closed/failed/worker_done.
        if (impl->closed || impl->worker_done
            || impl->stream_state == StreamState::Closing
            || impl->stream_state == StreamState::Closed
            || impl->stream_state == StreamState::Failed) {
            if (impl->stream_state == StreamState::Failed && impl->last_err.has_value()) {
                throw OpenWatchError(
                    ErrorCode::Closed,
                    "stream failed: " + impl->last_err->message(),
                    impl->last_err->http_status(),
                    impl->last_err->ws_close_code(),
                    impl->last_err->raw_code(),
                    false
                );
            }
            throw OpenWatchError(ErrorCode::Closed, "stream closed");
        }
        if (impl->max_fps.has_value() && impl->last_paced.has_value()) {
            double elapsed = std::chrono::duration<double>(
                std::chrono::steady_clock::now() - *impl->last_paced
            ).count();
            if (elapsed < (1.0 / *impl->max_fps) - 1e-6) {
                return std::nullopt;
            }
        }
        // P8: Bounded outbound queue (1024).
        if (impl->outbound.size() >= MAX_OUTBOUND_QUEUE) {
            throw OpenWatchError(ErrorCode::Transport, "outbound frame queue full (max 1024)");
        }
        seq = impl->next_image_seq;
        ++impl->next_image_seq;
        impl->record_time(seq, impl->elapsed_ms());
        impl->last_paced = std::chrono::steady_clock::now();
        impl->outbound.push_back(Impl::OutboundFrame{std::nullopt, image_bytes});
    }
    impl->loop_cv.notify_all();
    return seq;
}

std::optional<nlohmann::json> LiveStream::receive_result(int64_t timeout_ms) {
    auto impl = impl_;
    if (!impl) {
        return std::nullopt;
    }
    std::unique_lock<std::mutex> lk(impl->result_mu);
    auto is_ready = [&]() {
        return !impl->result_queue.empty() || impl->result_closed;
    };
    if (timeout_ms < 0) {
        impl->result_cv.wait(lk, is_ready);
    } else {
        impl->result_cv.wait_for(lk, std::chrono::milliseconds(timeout_ms), is_ready);
    }
    if (impl->result_queue.empty()) {
        return std::nullopt;
    }
    auto item = std::move(impl->result_queue.front());
    impl->result_queue.pop_front();
    lk.unlock();

    if (auto* err = std::get_if<OpenWatchError>(&item)) {
        throw *err;
    }
    return std::get<nlohmann::json>(std::move(item));
}

std::optional<std::string> LiveStream::receive_result_json(int64_t timeout_ms) {
    auto res = receive_result(timeout_ms);
    if (!res.has_value()) {
        return std::nullopt;
    }
    return res->dump();
}

std::optional<StreamEvent> LiveStream::receive_event(int64_t timeout_ms) {
    auto impl = impl_;
    if (!impl) {
        return std::nullopt;
    }
    std::unique_lock<std::mutex> lk(impl->event_mu);
    auto is_ready = [&]() {
        return !impl->event_queue.empty() || impl->event_closed;
    };
    if (timeout_ms < 0) {
        impl->event_cv.wait(lk, is_ready);
    } else {
        impl->event_cv.wait_for(lk, std::chrono::milliseconds(timeout_ms), is_ready);
    }
    if (impl->event_queue.empty()) {
        return std::nullopt;
    }
    auto ev = std::move(impl->event_queue.front());
    impl->event_queue.pop_front();
    return ev;
}

std::optional<std::string> LiveStream::receive_event_json(int64_t timeout_ms) {
    auto ev = receive_event(timeout_ms);
    if (!ev.has_value()) {
        return std::nullopt;
    }
    return ev->to_json().dump();
}

nlohmann::json LiveStream::values() const {
    auto impl = impl_;
    if (!impl) {
        return nlohmann::json::object();
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->engine.values();
}

std::string LiveStream::values_json() const {
    return values().dump();
}

std::string LiveStream::events_json() const {
    auto impl = impl_;
    if (!impl) {
        return "[]";
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->engine.events_json();
}

std::string LiveStream::timeline_text() const {
    auto impl = impl_;
    if (!impl) {
        return {};
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->engine.timeline_text();
}

uint64_t LiveStream::server_ack() const {
    auto impl = impl_;
    if (!impl) {
        return 0;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->replay.server_ack();
}

std::map<std::string, uint64_t> LiveStream::dropped_frames() const {
    auto impl = impl_;
    if (!impl) return {};
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->dropped_frames;
}

uint64_t LiveStream::client_ack() const {
    auto impl = impl_;
    if (!impl) {
        return 0;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->replay.client_ack();
}

StreamState LiveStream::state() const {
    auto impl = impl_;
    if (!impl) {
        return StreamState::Closed;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->stream_state;
}

std::optional<OpenWatchError> LiveStream::last_error() const {
    auto impl = impl_;
    if (!impl) {
        return std::nullopt;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->last_err;
}

void LiveStream::close() {
    auto impl = impl_;
    if (impl) {
        impl->close_stream();
    }
}

// ============================================================================
// OpenWatchClient
// ============================================================================

OpenWatchClient::OpenWatchClient(const std::string& api_key, const std::string& base_url)
    : api_key_(api_key),
      base_url_(resolve_base_url(base_url)) {
    ensure_net_system();
    if (base_url_.rfind("http://", 0) != 0 && base_url_.rfind("https://", 0) != 0) {
        throw OpenWatchError(
            ErrorCode::InvalidConfig,
            "base_url must start with http:// or https://, got '" + base_url_ + "'"
        );
    }
}

void OpenWatchClient::validate_config(const nlohmann::json& config) {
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
    if (config.contains("fps") && !config["fps"].is_number_integer()) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "fps must be an integer in 1..255");
    }
    int fps = config.contains("fps") ? config["fps"].get<int>() : 5;
    if (fps <= 0 || fps > 255) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "fps must be in 1..255");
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
        // CP3: Reject unknown question types and duplicate choices.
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

CreateStreamResponse OpenWatchClient::create_stream(const nlohmann::json& config) const {
    validate_config(config);

    std::string url = base_url_ + "/v1/streams";
    auto body = config;
    body.erase("fps");
    std::string payload = body.dump();
    std::string idempotency_key = generate_idempotency_key();

    for (int attempt = 0; attempt < MAX_HTTP_ATTEMPTS; ++attempt) {
        ix::HttpClient http(false);
        if (base_url_.rfind("https://", 0) == 0) {
            http.setTLSOptions(default_tls_options());
        }
        auto args = http.createRequest();
        args->connectTimeout = WS_CONNECT_TIMEOUT_S;
        args->transferTimeout = HTTP_REQUEST_TIMEOUT_S;
        args->compress = false;
        args->extraHeaders["Content-Type"] = "application/json";
        args->extraHeaders["Idempotency-Key"] = idempotency_key;
        if (!api_key_.empty()) {
            args->extraHeaders["Authorization"] = "Bearer " + api_key_;
        }

        auto resp = http.post(url, payload, args);
        if (!resp) {
            // N3: Never retry POST /v1/streams on ambiguous transport failures.
            throw OpenWatchError(ErrorCode::Transport, "HTTP POST /v1/streams returned null response");
        }
        if (resp->errorCode != ix::HttpErrorCode::Ok) {
            // N3: Never retry POST /v1/streams on transport timeouts or TLS errors.
            throw OpenWatchError(
                ErrorCode::Transport,
                "HTTP POST /v1/streams transport error: " + resp->errorMsg
            );
        }
        if (resp->statusCode >= 400) {
            // N3: Only retry explicit non-creation responses (429 / 503); never retry 500/502/504.
            if ((resp->statusCode == 429 || resp->statusCode == 503) && attempt + 1 < MAX_HTTP_ATTEMPTS) {
                int64_t delay_ms = parse_retry_after_ms(resp->headers).value_or(200LL << attempt);
                std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                continue;
            }
            throw error_from_http(resp->statusCode, resp->body);
        }
        try {
            return CreateStreamResponse::from_json(nlohmann::json::parse(resp->body));
        } catch (const OpenWatchError&) {
            throw;
        } catch (const std::exception& e) {
            throw OpenWatchError(
                ErrorCode::Transport,
                std::string("invalid create_stream JSON: ") + e.what()
            );
        }
    }
    throw OpenWatchError(ErrorCode::Transport, "HTTP POST /v1/streams exhausted retries");
}

CreateStreamResponse OpenWatchClient::create_stream(const std::string& config_json) const {
    nlohmann::json cfg;
    try {
        cfg = nlohmann::json::parse(config_json);
    } catch (const std::exception& e) {
        throw OpenWatchError(
            ErrorCode::InvalidConfig,
            std::string("invalid config JSON: ") + e.what()
        );
    }
    return create_stream(cfg);
}

StreamStatus OpenWatchClient::get_stream(const std::string& stream_id) const {
    std::string url = base_url_ + "/v1/streams/" + stream_id;

    for (int attempt = 0; attempt < MAX_HTTP_ATTEMPTS; ++attempt) {
        ix::HttpClient http(false);
        if (base_url_.rfind("https://", 0) == 0) {
            http.setTLSOptions(default_tls_options());
        }
        auto args = http.createRequest();
        args->connectTimeout = WS_CONNECT_TIMEOUT_S;
        args->transferTimeout = HTTP_REQUEST_TIMEOUT_S;
        args->compress = false;
        if (!api_key_.empty()) {
            args->extraHeaders["Authorization"] = "Bearer " + api_key_;
        }

        auto resp = http.get(url, args);
        if (!resp) {
            if (attempt + 1 < MAX_HTTP_ATTEMPTS) {
                std::this_thread::sleep_for(std::chrono::milliseconds(200LL << attempt));
                continue;
            }
            throw OpenWatchError(ErrorCode::Transport, "HTTP GET /v1/streams returned null response");
        }
        if (resp->errorCode != ix::HttpErrorCode::Ok) {
            if (!is_tls_error_message(resp->errorMsg) && attempt + 1 < MAX_HTTP_ATTEMPTS) {
                std::this_thread::sleep_for(std::chrono::milliseconds(200LL << attempt));
                continue;
            }
            throw OpenWatchError(
                ErrorCode::Transport,
                "HTTP GET /v1/streams transport error: " + resp->errorMsg
            );
        }
        if (resp->statusCode >= 400) {
            if (is_retryable_http_status(resp->statusCode) && attempt + 1 < MAX_HTTP_ATTEMPTS) {
                int64_t delay_ms = parse_retry_after_ms(resp->headers).value_or(200LL << attempt);
                std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                continue;
            }
            throw error_from_http(resp->statusCode, resp->body);
        }
        try {
            return StreamStatus::from_json(nlohmann::json::parse(resp->body));
        } catch (const OpenWatchError&) {
            throw;
        } catch (const std::exception& e) {
            throw OpenWatchError(
                ErrorCode::Transport,
                std::string("invalid get_stream JSON: ") + e.what()
            );
        }
    }
    throw OpenWatchError(ErrorCode::Transport, "HTTP GET /v1/streams exhausted retries");
}

void OpenWatchClient::delete_stream_with_timeout(
    const std::string& stream_id,
    int timeout_secs,
    bool retry
) const {
    std::string url = base_url_ + "/v1/streams/" + stream_id;
    const int effective_timeout = retry
        ? std::max(timeout_secs, 1)
        : std::clamp(timeout_secs, 1, END_DRAIN_TIMEOUT_S);
    const int max_attempts = retry ? MAX_HTTP_ATTEMPTS : 1;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(effective_timeout);

    for (int attempt = 0; attempt < max_attempts; ++attempt) {
        ix::HttpClient http(false);
        if (base_url_.rfind("https://", 0) == 0) {
            http.setTLSOptions(default_tls_options());
        }
        auto args = http.createRequest();
        args->connectTimeout = std::min(effective_timeout, END_DRAIN_TIMEOUT_S);
        args->transferTimeout = effective_timeout;
        args->compress = false;
        if (!api_key_.empty()) {
            args->extraHeaders["Authorization"] = "Bearer " + api_key_;
        }

        auto resp = http.Delete(url, args);
        if (!resp) {
            if (attempt + 1 < max_attempts && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(150LL << attempt));
                continue;
            }
            throw OpenWatchError(ErrorCode::Transport, "HTTP DELETE /v1/streams returned null response");
        }
        if (resp->errorCode != ix::HttpErrorCode::Ok) {
            if (!is_tls_error_message(resp->errorMsg)
                && attempt + 1 < max_attempts
                && std::chrono::steady_clock::now() < deadline) {
                std::this_thread::sleep_for(std::chrono::milliseconds(150LL << attempt));
                continue;
            }
            throw OpenWatchError(
                ErrorCode::Transport,
                "HTTP DELETE /v1/streams transport error: " + resp->errorMsg
            );
        }
        if (resp->statusCode >= 400 && resp->statusCode != 404) {
            if (is_retryable_http_status(resp->statusCode)
                && attempt + 1 < max_attempts
                && std::chrono::steady_clock::now() < deadline) {
                int64_t delay_ms = parse_retry_after_ms(resp->headers).value_or(150LL << attempt);
                std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                continue;
            }
            throw error_from_http(resp->statusCode, resp->body);
        }
        return;
    }
}

void OpenWatchClient::delete_stream(const std::string& stream_id) const {
    delete_stream_with_timeout(stream_id, HTTP_REQUEST_TIMEOUT_S, true);
}

LiveStream OpenWatchClient::connect(
    const nlohmann::json& config,
    const nlohmann::json& filters
) const {
    validate_config(config);
    FilterEngine engine(config.at("questions"), filters);

    uint8_t fps = static_cast<uint8_t>(
        config.contains("fps") && config["fps"].is_number_integer()
            ? config["fps"].get<int>()
            : 5
    );

    CreateStreamResponse created = create_stream(config);
    auto impl = std::make_shared<LiveStream::Impl>(*this, created, fps, std::move(engine));
    try {
        impl->attach_initial();
    } catch (...) {
        // N15: Cleanup through close_stream() so DELETE is sent at most once (even when ~Impl() runs).
        try {
            impl->close_stream();
        } catch (...) {
        }
        throw;
    }
    return LiveStream(std::move(impl));
}

LiveStream OpenWatchClient::connect(
    const std::string& config_json,
    const std::string& filters_json
) const {
    nlohmann::json cfg;
    try {
        cfg = nlohmann::json::parse(config_json);
    } catch (const std::exception& e) {
        throw OpenWatchError(
            ErrorCode::InvalidConfig,
            std::string("invalid config JSON: ") + e.what()
        );
    }
    nlohmann::json flt = nlohmann::json::object();
    if (!filters_json.empty()) {
        try {
            flt = nlohmann::json::parse(filters_json);
        } catch (const std::exception& e) {
            throw OpenWatchError(
                ErrorCode::InvalidConfig,
                std::string("invalid filters JSON: ") + e.what()
            );
        }
    }
    return connect(cfg, flt);
}

} // namespace openwatch
