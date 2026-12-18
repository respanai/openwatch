#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace openwatch {

constexpr size_t MAX_TIMELINE_EVENTS = 10000;

/// Spatial location attached to an observation or fired event.
struct WhereLoc {
    std::optional<std::array<double, 2>> point;
    std::optional<std::array<double, 4>> box_coords;
};

struct Point { double x, y; };
struct Box { double x0, y0, x1, y1; };
using Location = std::variant<Point, Box>;
using Value = std::variant<std::nullptr_t, bool, double, std::string, std::vector<Location>>;
using Values = std::map<std::string, Value>;
using StateValue = std::variant<std::nullptr_t, bool, std::string>;

enum class StreamEventType {
    StateStarted,
    StateEnded,
    EventFired,
    CountChanged,
};

/// Typed semantic event emitted by FilterEngine and individual signal state machines.
struct StreamEvent {
    StreamEventType type = StreamEventType::EventFired;
    std::string id;
    std::string name;
    std::string source;
    double t = 0.0;

    // StateStarted fields
    double confirmed_t = 0.0;
    StateValue value = nullptr;
    StateValue previous = nullptr;
    double conf = 0.0;

    // StateEnded fields
    double start_t = 0.0;
    double duration = 0.0;
    double peak_conf = 0.0;
    std::string reason;

    // EventFired fields
    std::optional<WhereLoc> where_loc;

    // CountChanged fields
    double count_value = 0.0;
    std::optional<double> count_previous;

    std::string to_json() const;
    std::string type_name() const;
};

/// Round half to even (Python `round()` / IEEE-754 banker's rounding pinned by `spec/signals/`).
double round_half_to_even(double x) noexcept;


class FilterCore;

/// Standalone filters for offline processing of v2 frame results.
class FilterEngine {
public:
    explicit FilterEngine(const std::string& questions_json, const std::string& filters_json = "");
    ~FilterEngine();
    FilterEngine(FilterEngine&&) noexcept;
    FilterEngine& operator=(FilterEngine&&) noexcept;

    std::vector<StreamEvent> process_frame(const std::string& frame_result_json);
    std::string process_result_json(const std::string& frame_result_json);
    std::vector<StreamEvent> finish(const std::string& reason = "stream_ended");
    std::string finish_json(const std::string& reason = "stream_ended");
    Values values() const;
    std::string values_json() const;
    std::string watch_state_json(const std::string& id) const;
    const std::deque<StreamEvent>& events() const noexcept;
    std::string events_json() const;
    std::string timeline_text() const;

private:
    FilterCore& core() const;
    std::unique_ptr<FilterCore> core_;
};

} // namespace openwatch
