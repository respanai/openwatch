#pragma once

#include "replay_buffer.hpp"

#include <algorithm>
#include <chrono>
#include <optional>

namespace openwatch {

class ReconnectWindow {
    using Clock = std::chrono::steady_clock;
    std::chrono::seconds hold_;
    Clock::time_point attached_ = Clock::now();
    std::optional<Clock::time_point> deadline_;
    uint64_t client_ = 0;
    uint64_t server_ = 0;

public:
    explicit ReconnectWindow(uint64_t seconds) : hold_(std::max<uint64_t>(1, seconds)) {}

    void begin(const ReplayBuffer& replay) {
        const auto now = Clock::now();
        if (!deadline_ || now - attached_ >= hold_) {
            deadline_ = now + hold_;
            client_ = replay.client_ack();
            server_ = replay.server_ack();
        }
    }

    Clock::time_point deadline() const { return deadline_.value(); }

    void attached(uint64_t ack) {
        attached_ = Clock::now();
        progress(0, ack);
    }

    void progress(uint64_t client, uint64_t server) {
        if (client > client_ || server > server_) deadline_.reset();
    }
};

} // namespace openwatch
