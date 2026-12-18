#pragma once

#include "openwatch/error.hpp"

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

namespace openwatch::detail {

template <class T>
class DeliveryQueue {
public:
    explicit DeliveryQueue(std::size_t capacity) : capacity_(capacity) {}

    void push(T value) {
        {
            std::lock_guard lock(mu_);
            if (closed_) return;
            if (items_.size() == capacity_) items_.pop_front();
            items_.push_back(std::move(value));
        }
        ready_.notify_one();
    }

    void close(std::optional<OpenWatchError> failure = {}, std::vector<T> final_items = {}) {
        {
            std::lock_guard lock(mu_);
            if (closed_) return;
            // Each active signal contributes at most one final event beyond the live limit.
            for (auto& item : final_items) items_.push_back(std::move(item));
            failure_ = std::move(failure);
            closed_ = true;
        }
        ready_.notify_all();
    }

    std::optional<T> receive(int64_t timeout_ms) {
        std::unique_lock lock(mu_);
        auto available = [&] { return closed_ || !items_.empty(); };
        if (timeout_ms < 0) {
            ready_.wait(lock, available);
        } else if (!available() &&
                   (timeout_ms == 0 || !ready_.wait_for(lock, std::chrono::milliseconds(timeout_ms), available))) {
            throw OpenWatchError(ErrorCode::Timeout, "receive timed out");
        }
        if (items_.empty()) {
            if (failure_) throw *failure_;
            return std::nullopt;
        }
        T item = std::move(items_.front());
        items_.pop_front();
        return item;
    }

private:
    const std::size_t capacity_;
    std::mutex mu_;
    std::condition_variable ready_;
    std::deque<T> items_;
    std::optional<OpenWatchError> failure_;
    bool closed_ = false;
};

} // namespace openwatch::detail
