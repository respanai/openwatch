#pragma once

#include "openwatch/error.hpp"
#include "replay_buffer.hpp"

#include <algorithm>
#include <chrono>
#include <map>
#include <optional>
#include <utility>

namespace openwatch {

class SendLog {
    using Clock = std::chrono::steady_clock;
    const Clock::time_point started_ = Clock::now();
    std::map<uint64_t, uint64_t> times_;
    uint64_t next_image_ = 0;

    void record(uint64_t seq, uint64_t ms) {
        times_[seq] = ms;
        if (times_.size() > DEFAULT_MAX_BUFFER_FRAMES) times_.erase(times_.begin());
    }

    [[noreturn]] static void mixed_input() {
        throw OpenWatchError(ErrorCode::InvalidConfig, "cannot mix images and VP9 on one stream");
    }

public:
    ReplayBuffer replay;

    uint64_t elapsed_ms() const {
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
            Clock::now() - started_).count());
    }

    std::pair<uint64_t, uint64_t> vp9(const std::vector<uint8_t>& bytes, std::optional<uint64_t> timestamp) {
        if (next_image_) mixed_input();
        const auto last = times_.empty() ? 0 : times_.rbegin()->second;
        const auto ms = timestamp.value_or(times_.empty() ? elapsed_ms() : std::max(elapsed_ms(), last + 1));
        if (!times_.empty() && ms <= last) {
            throw OpenWatchError(ErrorCode::InvalidConfig, "t_ms must strictly increase");
        }
        const auto seq = replay.push(bytes, ms);
        record(seq, ms);
        return {seq, ms};
    }

    uint64_t image() {
        if (replay.next_seq()) mixed_input();
        record(next_image_, elapsed_ms());
        return next_image_++;
    }

    double result_time(uint64_t input) const {
        const auto it = times_.find(input);
        return static_cast<double>(it == times_.end() ? elapsed_ms() : it->second) / 1000.0;
    }
};

} // namespace openwatch
