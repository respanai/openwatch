#include "openwatch/client.hpp"
#include "close_codes.hpp"
#include "replay_buffer.hpp"
#include "openwatch/vp9.hpp"

#include "protocol.hpp"
#include "filter_core.hpp"
#include "transport.hpp"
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

std::string build_ws_attach_url(const std::string& ws_url, const std::string& token, uint64_t ack) {
    if (ws_url.rfind("ws://", 0) != 0 && ws_url.rfind("wss://", 0) != 0) {
        throw OpenWatchError(
            ErrorCode::InvalidConfig,
            "invalid ws_url '" + ws_url + "': must start with ws:// or wss://"
        );
    }
    char sep = (ws_url.find('?') == std::string::npos) ? '?' : '&';
    return ws_url + sep + "token=" + detail::url_encode_param(token) + "&ack=" + std::to_string(ack);
}

} // namespace

using detail::ensure_net_system;
using detail::default_tls_options;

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

    using ResultItem = std::variant<detail::ReceivedFrame, OpenWatchError>;

    OpenWatchClient client;
    CreateStreamResponse created;

    // Serializes close() and ~Impl()
    std::mutex close_mu;
    bool delete_sent = false;

    // Protected by shared_mu: replay buffer, filter engine, pacing, stream state & error
    mutable std::mutex shared_mu;
    std::map<std::string, uint64_t> dropped_frames;
    ReplayBuffer replay;
    std::mutex engine_mu;
    FilterCore engine;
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

    // Protected by result_mu: incoming FrameResults or fatal errors + closed flag
    std::mutex result_mu;
    std::condition_variable result_cv;
    std::deque<ResultItem> result_queue;
    bool result_closed = false;

    // Protected by event_mu: emitted semantic StreamEvents + closed flag
    std::mutex event_mu;
    std::condition_variable event_cv;
    std::deque<StreamEvent> event_queue;
    bool event_closed = false;

    // Owned exclusively by initial attach (before worker starts) and then by worker_thread
    std::unique_ptr<ix::WebSocket> ws;
    uint64_t current_gen = 0;
    std::thread worker_thread;

    Impl(OpenWatchClient c, CreateStreamResponse cr, FilterCore eng)
        : client(std::move(c)),
          created(std::move(cr)),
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
        if (stream_state == StreamState::Failed || stream_state == StreamState::Closed || stream_state == StreamState::Closing) {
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

    std::optional<detail::ReceivedFrame> pop_result(int64_t timeout_ms) {
        std::unique_lock<std::mutex> lk(result_mu);
        auto is_ready = [&]() {
            return !result_queue.empty() || result_closed;
        };
        if (timeout_ms < 0) {
            result_cv.wait(lk, is_ready);
        } else {
            result_cv.wait_for(lk, std::chrono::milliseconds(timeout_ms), is_ready);
        }
        if (result_queue.empty()) {
            return std::nullopt;
        }
        auto item = std::move(result_queue.front());
        result_queue.pop_front();
        lk.unlock();

        if (auto* err = std::get_if<OpenWatchError>(&item)) {
            throw *err;
        }
        return std::get<detail::ReceivedFrame>(std::move(item));
    }

    void push_result(ResultItem item) {
        {
            std::lock_guard<std::mutex> lk(result_mu);
            while (result_queue.size() >= MAX_RESULT_QUEUE) {
                auto it = std::find_if(result_queue.begin(), result_queue.end(), [](const ResultItem& r) {
                    return !std::holds_alternative<OpenWatchError>(r);
                });
                if (it == result_queue.end()) break;
                result_queue.erase(it);
            }
            result_queue.push_back(std::move(item));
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
                                return !std::holds_alternative<StateEnded>(existing);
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

    /// Wait for BOTH WebSocket Open AND initial server `{"type":"ack","seq":N}` before returning.

    using Clock = std::chrono::steady_clock;

    // Only consume through the ack. Later messages in the same batch stay in
    // the inbox for normal dispatch. Ignore late callbacks from older sockets.
    std::optional<uint64_t> connect_and_await_ack(
        const std::string& url, Clock::time_point deadline, bool resume
    ) {
        if (ws) {
            ws->stop();
            ws.reset();
        }
        {
            std::lock_guard<std::mutex> lock(loop_mu);
            inbox.clear();
        }
        ws = start_ws_socket(url, ++current_gen);
        while (Clock::now() < deadline) {
            std::unique_lock<std::mutex> lock(loop_mu);
            if (!loop_cv.wait_until(lock, deadline, [&] {
                return !inbox.empty() || (resume && (force_stop || end_requested));
            })) break;
            if (resume && (force_stop || end_requested)) return std::nullopt;
            WsEvent ev = std::move(inbox.front());
            inbox.pop_front();
            lock.unlock();

            if (ev.gen != current_gen || ev.kind == WsEventKind::Open) continue;
            if (ev.kind == WsEventKind::Close) {
                if (resume && ev.close_code == 1000) return std::nullopt;
                throw make_ws_close_error(ev.close_code, ev.reason);
            }
            if (ev.kind == WsEventKind::Error) {
                throw OpenWatchError(ErrorCode::Transport, "WebSocket connect failed: " + ev.reason);
            }
            try {
                auto [type, msg] = detail::parse_message(ev.text);
                if (type == "ack") return msg.at("seq").get<uint64_t>();
                if (type == "ended" && resume) return std::nullopt;
                if (type == "ended" || type == "result" || type == "error") {
                    throw OpenWatchError(ErrorCode::Protocol, "unexpected message before ack: " + type);
                }
            } catch (const nlohmann::json::exception& e) {
                throw OpenWatchError(ErrorCode::Protocol, std::string("invalid attach JSON: ") + e.what());
            }
        }
        throw OpenWatchError(ErrorCode::Transport, "WebSocket timed out waiting for initial server ack");
    }

    void attach_initial() {
        ensure_net_system();
        try {
            const auto url = build_ws_attach_url(created.ws_url, created.token, 0);
            const auto deadline = Clock::now() + std::chrono::seconds(WS_CONNECT_TIMEOUT_S);
            const auto ack = connect_and_await_ack(url, deadline, false);
            std::lock_guard<std::mutex> lock(shared_mu);
            replay.apply_server_ack(ack.value());
            stream_state = StreamState::Open;
        } catch (const OpenWatchError& err) {
            if (ws) ws->stop();
            ws.reset();
            mark_terminal(StreamState::Failed, err);
            throw;
        }
        worker_thread = std::thread([this]() { run_ws_loop(); });
    }

    bool resume(Clock::time_point deadline, uint64_t image_base,
                std::optional<uint64_t>& replayed_up_to, uint64_t& ack) {
        auto delay = std::chrono::milliseconds(200);
        while (Clock::now() < deadline) {
            {
                std::unique_lock<std::mutex> lock(loop_mu);
                const auto wake = std::min(Clock::now() + delay, deadline);
                if (loop_cv.wait_until(lock, wake, [&] { return end_requested || force_stop; })) {
                    return false;
                }
            }
            if (Clock::now() >= deadline) break;
            delay = std::min(delay * 2, std::chrono::milliseconds(3000));
            uint64_t client_ack;
            {
                std::lock_guard<std::mutex> lock(shared_mu);
                client_ack = replay.client_ack();
            }
            auto url = build_ws_attach_url(created.ws_url, created.token, client_ack);
            if (image_base > 0) {
                url += "&image_base=" + std::to_string(image_base)
                    + "&image_elapsed_ms=" + std::to_string(elapsed_ms());
            }
            try {
                const auto limit = Clock::now() + std::chrono::seconds(WS_CONNECT_TIMEOUT_S);
                const auto result = connect_and_await_ack(url, std::min(limit, deadline), true);
                if (!result) return false;
                ack = *result;
            } catch (const OpenWatchError& err) {
                if (err.retryable()) continue;
                throw;
            }

            std::vector<BufferedFrame> frames;
            {
                std::lock_guard<std::mutex> lock(shared_mu);
                replay.apply_server_ack(ack);
                frames = replay.frames_from(ack);
            }
            bool sent = true;
            for (const auto& frame : frames) {
                auto encoded = detail::pack_frame(frame.seq, frame.vp9.data(), frame.vp9.size(), frame.t_ms);
                const std::string bytes(reinterpret_cast<const char*>(encoded.data()), encoded.size());
                if (!ws->sendBinary(bytes).success) {
                    sent = false;
                    break;
                }
            }
            if (!sent) continue;
            if (!frames.empty() && (!replayed_up_to || frames.back().seq > *replayed_up_to)) {
                replayed_up_to = frames.back().seq;
            }
            return true;
        }
        throw OpenWatchError(ErrorCode::Transport, "failed to reconnect within hold_seconds");
    }

    struct WsSession {
        Impl& owner;
        explicit WsSession(Impl& stream) : owner(stream) {}
        uint64_t last_sent_ack = 0;
        uint64_t image_base = 0;
        bool ending = false;
        Clock::time_point end_deadline{};
        bool reconnecting = false;
        std::optional<Clock::time_point> reconnect_deadline;
        uint64_t pre_drop_client_ack = 0;
        uint64_t pre_drop_server_ack = 0;
        std::optional<uint64_t> replayed_up_to;
        const uint64_t hold_secs = std::max<uint64_t>(owner.created.hold_seconds, 1);
        Clock::time_point last_attached_at = Clock::now();
        Clock::time_point next_ack_at = Clock::now() + std::chrono::seconds(ACK_INTERVAL_S);

        void retry() {
            if (ending) throw OpenWatchError(ErrorCode::Transport, "connection lost during drain");
            if (!reconnect_deadline || Clock::now() - last_attached_at >= std::chrono::seconds(hold_secs)) {
                reconnect_deadline = Clock::now() + std::chrono::seconds(hold_secs);
                std::lock_guard<std::mutex> lock(owner.shared_mu);
                pre_drop_client_ack = owner.replay.client_ack();
                pre_drop_server_ack = owner.replay.server_ack();
            }
            owner.set_state(StreamState::Reconnecting);
            reconnecting = true;
        }

        bool reattach() {
            uint64_t ack = 0;
            if (!owner.resume(*reconnect_deadline, image_base, replayed_up_to, ack)) return false;
            if (ack > pre_drop_server_ack) reconnect_deadline.reset();
            reconnecting = false;
            last_attached_at = Clock::now();
            next_ack_at = last_attached_at + std::chrono::seconds(ACK_INTERVAL_S);
            owner.set_state(StreamState::Open);
            return true;
        }

        bool wait(std::deque<WsEvent>& local_inbox, std::deque<OutboundFrame>& local_outbound,
                  bool& trigger_end) {
            bool tx_backpressured = (owner.ws && owner.ws->bufferedAmount() > MAX_WS_TX_BUFFER_BYTES);

            {
                std::unique_lock<std::mutex> lk(owner.loop_mu);
                auto wake_at = ending ? end_deadline : next_ack_at;
                if (tx_backpressured && !owner.outbound.empty()) {
                    wake_at = std::min(wake_at, Clock::now() + std::chrono::milliseconds(20));
                }
                owner.loop_cv.wait_until(lk, wake_at, [&]() {
                    if (owner.force_stop) return true;
                    if (!owner.inbox.empty()) return true;
                    if (!ending && owner.end_requested) return true;
                    if (!ending && !tx_backpressured && !owner.outbound.empty()) return true;
                    return false;
                });

                if (owner.force_stop) {
                    return false;
                } else {
                    local_inbox.swap(owner.inbox);
                    if (!ending && owner.end_requested) {
                        local_outbound.swap(owner.outbound);
                        trigger_end = true;
                        ending = true;
                        end_deadline = Clock::now() + std::chrono::seconds(END_DRAIN_TIMEOUT_S);
                    } else if (!ending && !tx_backpressured) {
                        local_outbound.swap(owner.outbound);
                    }
                }
            }

            return true;
        }

        void deliver(detail::ReceivedFrame frame) {
            auto& result = frame.result;
            {
                std::lock_guard<std::mutex> lock(owner.shared_mu);
                if (result.seq < owner.replay.client_ack()) return;
                const auto it = owner.timestamps.find(result.client_seq.value_or(result.seq));
                const auto ms = it == owner.timestamps.end() ? owner.elapsed_ms() : it->second;
                result.t = static_cast<double>(ms) / 1000.0;
                frame.fields["t"] = result.t;
                owner.replay.record_result_received(result.seq);
                if (owner.replay.client_ack() > pre_drop_client_ack) reconnect_deadline.reset();
            }
            std::vector<StreamEvent> emitted;
            {
                std::lock_guard<std::mutex> lock(owner.engine_mu);
                emitted = owner.engine.process_frame(frame.fields);
            }
            owner.push_events(emitted);
            owner.push_result(std::move(frame));
        }

        bool dispatch(const WsEvent& ev) {
            if (ev.gen != owner.current_gen || ev.kind == WsEventKind::Open) return true;
            if (ev.kind == WsEventKind::Close) {
                if (ev.close_code == 1000) return false;
                if (ending) throw OpenWatchError(ErrorCode::Transport, "WebSocket closed during drain");
                if (!is_retryable_close_code(ev.close_code)) throw owner.make_ws_close_error(ev.close_code, ev.reason);
                retry();
                return true;
            }
            if (ev.kind == WsEventKind::Error) {
                retry();
                return true;
            }
            auto [type, msg] = detail::parse_message(ev.text);
            if (type == "ack") {
                const auto seq = msg.at("seq").get<uint64_t>();
                std::lock_guard<std::mutex> lock(owner.shared_mu);
                owner.replay.apply_server_ack(seq);
                if (seq > pre_drop_server_ack) reconnect_deadline.reset();
            } else if (type == "dropped") {
                if (!msg["count"].is_number_unsigned() || msg["count"] == 0 || !msg["reason"].is_string())
                    throw OpenWatchError(ErrorCode::Protocol, "invalid dropped notification");
                std::lock_guard<std::mutex> lock(owner.shared_mu);
                owner.dropped_frames[msg["reason"].get<std::string>()] += msg["count"].get<uint64_t>();
            } else if (type == "result") {
                deliver(detail::parse_result(std::move(msg)));
            } else if (type == "error") {
                const auto code = msg.value("code", std::string("protocol_error"));
                throw OpenWatchError(error_code_from_api(code), msg.value("message", code),
                                     std::nullopt, std::nullopt, code, false);
            } else if (type == "ended") {
                return false;
            }
            return true;
        }

        void flush(std::deque<OutboundFrame>& frames) {
            while (!frames.empty() && !reconnecting) {
                if (!ending && owner.ws->bufferedAmount() > MAX_WS_TX_BUFFER_BYTES) break;
                auto cmd = std::move(frames.front());
                frames.pop_front();
                if (cmd.seq && replayed_up_to && *cmd.seq <= *replayed_up_to) continue;
                std::string data(reinterpret_cast<const char*>(cmd.encoded.data()), cmd.encoded.size());
                if (!cmd.seq) ++image_base;
                if (!owner.ws->sendBinary(data).success) retry();
            }
            if (frames.empty()) return;
            std::lock_guard<std::mutex> lock(owner.loop_mu);
            while (!frames.empty()) {
                owner.outbound.push_front(std::move(frames.back()));
                frames.pop_back();
            }
        }

        void acknowledge() {
            if (!ending && owner.ws && Clock::now() >= next_ack_at) {
                next_ack_at = Clock::now() + std::chrono::seconds(ACK_INTERVAL_S);
                uint64_t cur_ack = 0;
                {
                    std::lock_guard<std::mutex> slk(owner.shared_mu);
                    cur_ack = owner.replay.client_ack();
                }
                if (cur_ack > last_sent_ack) {
                    std::string ack_txt = nlohmann::json{
                        {"type", "ack"},
                        {"seq", cur_ack},
                    }.dump();
                    auto info = owner.ws->sendText(ack_txt);
                    if (info.success) {
                        last_sent_ack = cur_ack;
                    } else {
                        retry();
                    }
                }
            }
        }

        void run() {
            for (;;) {
                if (reconnecting && !reattach()) return;
                std::deque<WsEvent> incoming;
                std::deque<OutboundFrame> frames;
                bool trigger_end = false;
                if (!wait(incoming, frames, trigger_end)) return;
                for (const auto& ev : incoming) {
                    if (!dispatch(ev)) return;
                    if (reconnecting) break;
                }
                flush(frames);
                if (reconnecting) continue;
                if (trigger_end && !owner.ws->sendText(R"({"type":"end"})").success)
                    throw OpenWatchError(ErrorCode::Transport, "failed to send end");
                if (ending && Clock::now() >= end_deadline) return;
                acknowledge();
            }
        }
    };

    void run_ws_loop() {
        try {
            WsSession(*this).run();
            mark_terminal(StreamState::Closed);
        } catch (const OpenWatchError& err) {
            mark_terminal(StreamState::Failed, err);
            push_result(err);
        } catch (const std::exception& e) {
            OpenWatchError err(ErrorCode::Protocol, std::string("malformed server message: ") + e.what(),
                               std::nullopt, std::nullopt, "protocol_error", false);
            mark_terminal(StreamState::Failed, err);
            push_result(err);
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
        }
        {
            std::lock_guard<std::mutex> lock(engine_mu);
            final_events = engine.finish("stream_ended");
        }
        // Preserve terminal state_ended events even if event_queue was full!
        push_events(final_events, /*preserve_terminal=*/true);

        // Update closed flags UNDER result_mu and event_mu before notifying condvars!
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
        // Serialize concurrent close() and ~Impl() calls so worker_thread is always joined safely.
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
                // Single best-effort DELETE with short timeout (<= 5s, no retry loop).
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

LiveStream::LiveStream(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
LiveStream::LiveStream(LiveStream&& other) noexcept = default;
LiveStream& LiveStream::operator=(LiveStream&& other) noexcept = default;
LiveStream::~LiveStream() = default;

std::string LiveStream::stream_id() const {
    auto* impl = impl_.get();
    if (!impl) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    return impl->created.id;
}

void LiveStream::set_max_fps(std::optional<double> max_fps) {
    auto* impl = impl_.get();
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
    auto* impl = impl_.get();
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

uint64_t LiveStream::send_vp9(const uint8_t* data, size_t len, std::optional<uint64_t> timestamp) {
    if (!impl_) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    if (!data || len == 0) {
        throw OpenWatchError(ErrorCode::InvalidVp9, "VP9 payload must not be empty");
    }
    std::vector<uint8_t> vp9(data, data + len);
    return send_vp9(vp9, timestamp);
}

uint64_t LiveStream::send_vp9(const std::vector<uint8_t>& vp9_bytes, std::optional<uint64_t> timestamp) {
    auto* impl = impl_.get();
    if (!impl) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    uint64_t seq = 0;
    {
        // Assign seq AND enqueue outbound frame atomically under the same lock pair!
        std::scoped_lock lk(impl->shared_mu, impl->loop_mu);
        // Reject immediately once closing/closed/failed/worker_done.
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
        // Bounded outbound queue (1024).
        if (impl->outbound.size() >= MAX_OUTBOUND_QUEUE) {
            throw OpenWatchError(ErrorCode::Transport, "outbound frame queue full (max 1024)");
        }
        // NEVER silently drop already-encoded VP9 frames due to max_fps!
        const bool first = impl->timestamps.empty();
        const auto t_ms = timestamp.value_or(first ? impl->elapsed_ms()
                                                  : std::max(impl->elapsed_ms(), impl->last_ms + 1));
        if (!first && t_ms <= impl->last_ms) {
            throw OpenWatchError(ErrorCode::InvalidConfig, "t_ms must strictly increase");
        }
        seq = impl->replay.push(vp9_bytes, t_ms);
        impl->record_time(seq, t_ms);
        std::vector<uint8_t> encoded = detail::pack_frame(seq, vp9_bytes.data(), vp9_bytes.size(), t_ms);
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
    auto* impl = impl_.get();
    if (!impl) {
        throw OpenWatchError(ErrorCode::Closed, "stream is closed");
    }
    if (image_bytes.empty()) {
        throw OpenWatchError(ErrorCode::InvalidConfig, "image payload must not be empty");
    }
    uint64_t seq = 0;
    {
        // Assign seq AND enqueue outbound frame atomically under the same lock pair!
        std::scoped_lock lk(impl->shared_mu, impl->loop_mu);
        // Reject immediately once closing/closed/failed/worker_done.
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
        // Bounded outbound queue (1024).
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

std::optional<FrameResult> LiveStream::receive_result(int64_t timeout_ms) {
    auto* impl = impl_.get();
    if (!impl) return std::nullopt;
    auto raw = impl->pop_result(timeout_ms);
    if (!raw) return std::nullopt;
    return std::move(raw->result);
}

std::optional<std::string> LiveStream::receive_result_json(int64_t timeout_ms) {
    auto* impl = impl_.get();
    if (!impl) return std::nullopt;
    auto res = impl->pop_result(timeout_ms);
    if (!res.has_value()) {
        return std::nullopt;
    }
    return res->fields.dump();
}

std::optional<StreamEvent> LiveStream::receive_event(int64_t timeout_ms) {
    auto* impl = impl_.get();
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
    return event_to_json(*ev);
}

Values LiveStream::values() const {
    auto* impl = impl_.get();
    if (!impl) {
        return {};
    }
    std::lock_guard<std::mutex> lk(impl->engine_mu);
    return detail::typed_values(impl->engine.values());
}

std::string LiveStream::values_json() const {
    auto* impl = impl_.get();
    if (!impl) return "{}";
    std::lock_guard<std::mutex> lock(impl->engine_mu);
    return impl->engine.values_json();
}

std::string LiveStream::events_json() const {
    auto* impl = impl_.get();
    if (!impl) {
        return "[]";
    }
    std::lock_guard<std::mutex> lk(impl->engine_mu);
    return impl->engine.events_json();
}

std::string LiveStream::timeline_text() const {
    auto* impl = impl_.get();
    if (!impl) {
        return {};
    }
    std::lock_guard<std::mutex> lk(impl->engine_mu);
    return impl->engine.timeline_text();
}

uint64_t LiveStream::server_ack() const {
    auto* impl = impl_.get();
    if (!impl) {
        return 0;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->replay.server_ack();
}

std::map<std::string, uint64_t> LiveStream::dropped_frames() const {
    auto* impl = impl_.get();
    if (!impl) return {};
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->dropped_frames;
}

uint64_t LiveStream::client_ack() const {
    auto* impl = impl_.get();
    if (!impl) {
        return 0;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->replay.client_ack();
}

StreamState LiveStream::state() const {
    auto* impl = impl_.get();
    if (!impl) {
        return StreamState::Closed;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->stream_state;
}

std::optional<OpenWatchError> LiveStream::last_error() const {
    auto* impl = impl_.get();
    if (!impl) {
        return std::nullopt;
    }
    std::lock_guard<std::mutex> lk(impl->shared_mu);
    return impl->last_err;
}

void LiveStream::close() {
    auto* impl = impl_.get();
    if (impl) {
        impl->close_stream();
    }
}

LiveStream OpenWatchClient::connect(
    const std::string& config_json,
    const std::string& filters_json
) const {
    auto cfg = detail::parse_config(config_json);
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
    FilterCore engine(cfg.at("questions"), flt);
    auto created = post_stream(cfg.dump());
    auto impl = std::make_unique<LiveStream::Impl>(*this, created, std::move(engine));
    impl->attach_initial();
    return LiveStream(std::move(impl));
}

} // namespace openwatch
