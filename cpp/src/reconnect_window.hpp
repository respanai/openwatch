#pragma once

#include "replay_buffer.hpp"

#include <algorithm>
#include <chrono>
#include <optional>

namespace openwatch {

class ReconnectWindow {
    using Clock = std::chrono::steady_clock;
    std::chrono::seconds hold_;
    std::chrono::milliseconds delay_{};
    std::optional<Clock::time_point> attached_ = Clock::now();
    std::optional<Clock::time_point> deadline_;
    uint64_t client_ = 0;
    uint64_t server_ = 0;

public:
    explicit ReconnectWindow(uint64_t seconds) {
        const auto max_seconds = std::chrono::duration_cast<std::chrono::seconds>(Clock::duration::max());
        hold_ = std::chrono::seconds(std::clamp<uint64_t>(seconds, 1, max_seconds.count()));
    }

    void begin(const ReplayBuffer& replay) {
        const auto now = Clock::now();
        if (!deadline_ || (attached_ && now - *attached_ >= hold_)) {
            const auto latest = Clock::time_point::max();
            deadline_ = now > latest - hold_ ? latest : now + hold_;
            delay_ = std::chrono::milliseconds(200);
            client_ = replay.client_ack();
            server_ = replay.server_ack();
        }
        attached_.reset();
    }

    Clock::time_point deadline() const { return deadline_.value(); }

    std::chrono::milliseconds next_delay() {
        const auto delay = delay_;
        delay_ = std::min(delay * 2, std::chrono::milliseconds(3000));
        return delay;
    }

    void attached(uint64_t ack) {
        attached_ = Clock::now();
        progress(0, ack);
    }

    void progress(uint64_t client, uint64_t server) {
        if (client > client_ || server > server_) deadline_.reset();
    }
};

} // namespace openwatch
