#include "filter_core.hpp"
#include "protocol.hpp"
#include "openwatch/error.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <set>
#include <sstream>

namespace openwatch {

namespace {

constexpr double EPSILON = 1e-6;

[[noreturn]] void throw_invalid_config(const std::string& msg) {
    throw OpenWatchError(ErrorCode::InvalidConfig, "invalid configuration: " + msg);
}

std::optional<double> parse_strict_double(const std::string& s) {
    if (s.empty()) {
        return std::nullopt;
    }
    try {
        size_t idx = 0;
        double val = std::stod(s, &idx);
        if (idx != s.size() || !std::isfinite(val)) {
            return std::nullopt;
        }
        return val;
    } catch (...) {
        return std::nullopt;
    }
}

std::string format_number(double v) {
    std::ostringstream oss;
    oss << v;
    return oss.str();
}

} // namespace

double round_half_to_even(double x) noexcept {
    // Only exact ties use parity. Avoid integer conversion and ambient rounding modes.
    const double lower = std::floor(x);
    const double rounded = x - lower != 0.5 ? std::round(x)
        : std::fmod(lower, 2.0) == 0.0      ? lower
                                            : lower + 1.0;
    return rounded == 0.0 ? 0.0 : rounded; // never -0, which would print as "-0"
}

FilterOptions FilterOptions::from_json(const nlohmann::json& j) {
    FilterOptions out;
    if (j.is_null()) {
        return out;
    }
    if (!j.is_object()) {
        throw_invalid_config("filter options must be a JSON object");
    }

    if (j.contains("debounce") && !j["debounce"].is_null()) {
        const auto& v = j["debounce"];
        if (v.is_number()) {
            double d = v.get<double>();
            out.debounce = DebounceSpec::scalar(d);
        } else if (v.is_array()) {
            if (v.size() != 2 || !v[0].is_number() || !v[1].is_number()) {
                throw_invalid_config("debounce needs 1 or 2 numeric values");
            }
            out.debounce = DebounceSpec::pair(v[0].get<double>(), v[1].get<double>());
        } else {
            throw_invalid_config("invalid debounce specification");
        }
    }

    if (j.contains("hysteresis") && !j["hysteresis"].is_null()) {
        const auto& v = j["hysteresis"];
        if (!v.is_array() || v.size() != 2 || !v[0].is_number() || !v[1].is_number()) {
            throw_invalid_config("hysteresis needs 2 numeric values [upper, lower]");
        }
        out.hysteresis = std::make_pair(v[0].get<double>(), v[1].get<double>());
    }

    if (j.contains("throttle") && !j["throttle"].is_null()) {
        if (!j["throttle"].is_number()) {
            throw_invalid_config("throttle must be a number");
        }
        out.throttle = j["throttle"].get<double>();
    }
    if (j.contains("timeout") && !j["timeout"].is_null()) {
        if (!j["timeout"].is_number()) {
            throw_invalid_config("timeout must be a number");
        }
        out.timeout = j["timeout"].get<double>();
    }
    if (j.contains("window") && !j["window"].is_null()) {
        if (!j["window"].is_number()) {
            throw_invalid_config("window must be a number");
        }
        out.window = j["window"].get<double>();
    }
    if (j.contains("deadband") && !j["deadband"].is_null()) {
        if (!j["deadband"].is_number()) {
            throw_invalid_config("deadband must be a number");
        }
        out.deadband = j["deadband"].get<double>();
    }
    if (j.contains("integer") && !j["integer"].is_null()) {
        if (!j["integer"].is_boolean()) {
            throw_invalid_config("integer must be a boolean");
        }
        out.integer = j["integer"].get<bool>();
    }
    if (j.contains("min_conf") && !j["min_conf"].is_null()) {
        if (!j["min_conf"].is_number()) {
            throw_invalid_config("min_conf must be a number");
        }
        out.min_conf = j["min_conf"].get<double>();
    } else if (j.contains("minConf") && !j["minConf"].is_null()) {
        if (!j["minConf"].is_number()) {
            throw_invalid_config("minConf must be a number");
        }
        out.min_conf = j["minConf"].get<double>();
    }
    if (j.contains("signal") && !j["signal"].is_null()) {
        if (!j["signal"].is_string()) {
            throw_invalid_config("signal must be a string");
        }
        out.signal = j["signal"].get<std::string>();
    }
    if (j.contains("gate") && !j["gate"].is_null()) {
        if (!j["gate"].is_boolean()) {
            throw_invalid_config("gate must be a boolean");
        }
        out.gate = j["gate"].get<bool>();
    }

    return out;
}

static nlohmann::json location_json(const WhereLoc& loc) {
    const auto& point = loc.point;
    const auto& box_coords = loc.box_coords;
    nlohmann::json obj = nlohmann::json::object();
    if (point) {
        obj["point"] = nlohmann::json::array({(*point)[0], (*point)[1]});
    } else {
        obj["point"] = nullptr;
    }
    if (box_coords) {
        obj["box"] = nlohmann::json::array({
            (*box_coords)[0], (*box_coords)[1], (*box_coords)[2], (*box_coords)[3]
        });
    } else {
        obj["box"] = nullptr;
    }
    return obj;
}

std::optional<WhereLoc> parse_where(const nlohmann::json& j) {
    if (!j.is_object()) {
        return std::nullopt;
    }
    WhereLoc out;
    if (j.contains("point") && j["point"].is_array() && j["point"].size() == 2
        && j["point"][0].is_number() && j["point"][1].is_number()) {
        out.point = std::array<double, 2>{
            j["point"][0].get<double>(),
            j["point"][1].get<double>()
        };
    }
    if (j.contains("box") && j["box"].is_array() && j["box"].size() == 4
        && j["box"][0].is_number() && j["box"][1].is_number()
        && j["box"][2].is_number() && j["box"][3].is_number()) {
        out.box_coords = std::array<double, 4>{
            j["box"][0].get<double>(),
            j["box"][1].get<double>(),
            j["box"][2].get<double>(),
            j["box"][3].get<double>()
        };
    }
    return out;
}

std::string StreamEvent::type_name() const {
    switch (type) {
        case StreamEventType::StateStarted: return "state_started";
        case StreamEventType::StateEnded:   return "state_ended";
        case StreamEventType::EventFired:   return "event_fired";
        case StreamEventType::CountChanged: return "count_changed";
    }
    return "unknown";
}

static StateValue state_value(const nlohmann::json& v) {
    if (v.is_boolean()) return v.get<bool>();
    if (v.is_string()) return v.get<std::string>();
    return nullptr;
}

static nlohmann::json state_json(const StateValue& value) {
    return std::visit([](const auto& v) -> nlohmann::json { return v; }, value);
}

static nlohmann::json event_json(const StreamEvent& ev) {
    switch (ev.type) {
        case StreamEventType::StateStarted:
            return nlohmann::json{
                {"type", "state_started"},
                {"id", ev.id},
                {"name", ev.name},
                {"source", ev.source},
                {"t", ev.t},
                {"confirmed_t", ev.confirmed_t},
                {"value", state_json(ev.value)},
                {"previous", state_json(ev.previous)},
                {"conf", ev.conf},
            };
        case StreamEventType::StateEnded:
            return nlohmann::json{
                {"type", "state_ended"},
                {"id", ev.id},
                {"name", ev.name},
                {"source", ev.source},
                {"t", ev.t},
                {"start_t", ev.start_t},
                {"duration", ev.duration},
                {"value", state_json(ev.value)},
                {"peak_conf", ev.peak_conf},
                {"reason", ev.reason},
            };
        case StreamEventType::EventFired: {
            nlohmann::json where_val = ev.where_loc ? location_json(*ev.where_loc) : nlohmann::json(nullptr);
            return nlohmann::json{
                {"type", "event_fired"},
                {"name", ev.name},
                {"source", ev.source},
                {"t", ev.t},
                {"conf", ev.conf},
                {"where", where_val},
            };
        }
        case StreamEventType::CountChanged: {
            nlohmann::json prev_val = ev.count_previous ? nlohmann::json(*ev.count_previous) : nlohmann::json(nullptr);
            return nlohmann::json{
                {"type", "count_changed"},
                {"name", ev.name},
                {"source", ev.source},
                {"t", ev.t},
                {"value", ev.count_value},
                {"previous", prev_val},
            };
        }
    }
    return nlohmann::json::object();
}

// ============================================================================
// StateMachine
// ============================================================================

StateMachine::StateMachine(std::string name, bool is_yes_no, const FilterOptions& opts)
    : name_(std::move(name)),
      is_yes_no_(is_yes_no),
      debounce_on_(opts.debounce ? opts.debounce->on : 0.6),
      debounce_off_(opts.debounce ? opts.debounce->off : 1.0),
      hysteresis_(opts.hysteresis),
      timeout_(opts.timeout.value_or(3.0)),
      min_conf_(opts.min_conf) {
    if (debounce_on_ < 0.0 || debounce_off_ < 0.0) {
        throw_invalid_config("debounce times must be >= 0");
    }
    if (hysteresis_.has_value()) {
        if (!is_yes_no_) {
            throw_invalid_config("hysteresis applies to yes_no watches only");
        }
        double upper = hysteresis_->first;
        double lower = hysteresis_->second;
        if (!(0.0 <= lower && lower <= upper && upper <= 1.0)) {
            throw_invalid_config("hysteresis needs (upper, lower) with 0 <= lower <= upper <= 1");
        }
    }
}

bool StateMachine::tracked(const std::optional<nlohmann::json>& val) const noexcept {
    if (!val.has_value()) {
        return false;
    }
    if (is_yes_no_) {
        return val->is_boolean() && val->get<bool>();
    }
    return true;
}

bool StateMachine::active() const noexcept {
    return tracked(current_);
}

std::optional<double> StateMachine::since() const noexcept {
    if (active()) {
        return start_t_;
    }
    return std::nullopt;
}

nlohmann::json StateMachine::current_value() const {
    return current_.value_or(nlohmann::json(nullptr));
}

double StateMachine::delay_for(const std::optional<nlohmann::json>& val) const noexcept {
    if (tracked(val)) {
        return debounce_on_;
    }
    if (active()) {
        return debounce_off_;
    }
    return 0.0;
}

std::optional<nlohmann::json> StateMachine::classify(const SpecObservation& obs) const {
    double conf = obs.conf.value_or(0.0);
    if (min_conf_.has_value() && conf < *min_conf_) {
        return std::nullopt;
    }
    if (!is_yes_no_) {
        return obs.value;
    }
    bool raw_truthy = false;
    if (obs.value.has_value()) {
        const auto& v = *obs.value;
        if (v.is_boolean()) {
            raw_truthy = v.get<bool>();
        } else if (v.is_number()) {
            raw_truthy = (v.get<double>() != 0.0);
        } else if (v.is_string()) {
            raw_truthy = !v.get<std::string>().empty();
        } else if (v.is_null()) {
            raw_truthy = false;
        } else {
            raw_truthy = true;
        }
    }
    if (!hysteresis_.has_value()) {
        return nlohmann::json(raw_truthy);
    }
    double upper = hysteresis_->first;
    double lower = hysteresis_->second;
    double p_yes = raw_truthy ? conf : (1.0 - conf);
    auto it = obs.probs.find("yes");
    if (it != obs.probs.end()) {
        p_yes = it->second;
    }
    if (current_.has_value() && current_->is_boolean() && current_->get<bool>()) {
        return nlohmann::json(!(p_yes <= lower));
    }
    return nlohmann::json(p_yes >= upper);
}

std::vector<StreamEvent> StateMachine::end_state(
    double t,
    const std::string& reason,
    const std::string& source
) {
    if (!active() || !state_id_.has_value()) {
        return {};
    }
    StreamEvent ev;
    ev.type = StreamEventType::StateEnded;
    ev.id = std::move(*state_id_);
    state_id_.reset();
    ev.name = name_;
    ev.source = source;
    ev.t = t;
    ev.start_t = start_t_;
    ev.duration = std::max(0.0, t - start_t_);
    ev.value = state_value(current_.value_or(nlohmann::json(nullptr)));
    ev.peak_conf = peak_conf_;
    ev.reason = reason;
    return {std::move(ev)};
}

std::vector<StreamEvent> StateMachine::update_obs(const SpecObservation& obs) {
    std::vector<StreamEvent> events;
    double t = obs.t;
    if (last_t_.has_value() && (t - *last_t_ > timeout_)) {
        auto ended = end_state(*last_t_, "stale", obs.source);
        events.insert(events.end(), ended.begin(), ended.end());
        current_.reset();
        candidate_.reset();
    }
    last_t_ = t;
    last_source_ = obs.source;

    auto value = classify(obs);
    if (!value.has_value()) {
        return events;
    }
    double conf = obs.conf.value_or(0.0);
    if (value == current_) {
        candidate_.reset();
        if (active() && conf > peak_conf_) {
            peak_conf_ = conf;
        }
        return events;
    }
    if (value != candidate_) {
        candidate_ = value;
        candidate_since_ = t;
        candidate_conf_ = conf;
    } else if (conf > candidate_conf_) {
        candidate_conf_ = conf;
    }

    if (t - candidate_since_ < delay_for(value) - EPSILON) {
        return events;
    }

    double begin = candidate_since_;
    auto ended = end_state(begin, "changed", obs.source);
    events.insert(events.end(), ended.begin(), ended.end());
    nlohmann::json previous = current_.value_or(nlohmann::json(nullptr));
    current_ = value;
    candidate_.reset();

    if (tracked(value)) {
        ++count_;
        std::string id = name_ + "-" + std::to_string(count_);
        state_id_ = id;
        start_t_ = begin;
        peak_conf_ = candidate_conf_;

        StreamEvent ev;
        ev.type = StreamEventType::StateStarted;
        ev.id = std::move(id);
        ev.name = name_;
        ev.source = obs.source;
        ev.t = begin;
        ev.confirmed_t = t;
        ev.value = state_value(value.value_or(nlohmann::json(nullptr)));
        ev.previous = state_value(previous);
        ev.conf = candidate_conf_;
        events.push_back(std::move(ev));
    }

    return events;
}

std::vector<StreamEvent> StateMachine::finish(const std::string& reason) {
    double end_t = last_t_.value_or(start_t_);
    return end_state(end_t, reason, last_source_);
}

// ============================================================================
// EventMachine
// ============================================================================

EventMachine::EventMachine(std::string name, const FilterOptions& opts)
    : name_(std::move(name)),
      throttle_(opts.throttle.value_or(0.0)),
      min_conf_(opts.min_conf),
      gate_(opts.gate) {
    if (throttle_ < 0.0) {
        throw_invalid_config("throttle must be >= 0");
    }
}

std::vector<StreamEvent> EventMachine::update_obs(const SpecObservation& obs, bool apply_throttle) {
    if (!obs.fired.has_value() || !*obs.fired) {
        return {};
    }
    double conf = obs.conf.value_or(0.0);
    if (min_conf_.has_value() && conf < *min_conf_) {
        return {};
    }
    double onset = obs.onset.value_or(obs.t);
    last_fired_ = onset;
    ++count_;
    if (apply_throttle && !admit(onset)) {
        return {};
    }
    StreamEvent ev;
    ev.type = StreamEventType::EventFired;
    ev.name = name_;
    ev.source = obs.source;
    ev.t = onset;
    ev.conf = conf;
    ev.where_loc = obs.where_loc;
    return {std::move(ev)};
}

bool EventMachine::admit(double t) noexcept {
    if (throttle_ <= 0.0) {
        return true;
    }
    if (last_delivered_.has_value() && (t - *last_delivered_ < throttle_)) {
        return false;
    }
    last_delivered_ = t;
    return true;
}

// ============================================================================
// CountMachine
// ============================================================================

CountMachine::CountMachine(std::string name, const FilterOptions& opts)
    : name_(std::move(name)),
      window_(opts.window.value_or(1.0)),
      deadband_(opts.deadband.value_or(0.6)),
      integer_(opts.integer.value_or(true)),
      min_conf_(opts.min_conf) {
    if (window_ < 0.0 || deadband_ < 0.0) {
        throw_invalid_config("window and deadband must be >= 0");
    }
}

std::vector<StreamEvent> CountMachine::update_obs(const SpecObservation& obs) {
    double conf = obs.conf.value_or(0.0);
    if (min_conf_.has_value() && conf < *min_conf_) {
        return {};
    }
    if (!obs.value.has_value()) {
        return {};
    }

    double val = 0.0;
    const auto& v = *obs.value;
    if (v.is_boolean()) {
        val = v.get<bool>() ? 1.0 : 0.0;
    } else if (v.is_number()) {
        val = v.get<double>();
        if (!std::isfinite(val)) {
            return {};
        }
    } else if (v.is_string()) {
        auto parsed = parse_strict_double(v.get<std::string>());
        if (!parsed.has_value()) {
            return {};
        }
        val = *parsed;
    } else {
        return {};
    }

    samples_.emplace_back(obs.t, val);
    while (!samples_.empty() && (obs.t - samples_.front().first > window_)) {
        samples_.pop_front();
    }

    std::vector<double> vals;
    vals.reserve(samples_.size());
    for (const auto& s : samples_) {
        vals.push_back(s.second);
    }
    std::sort(vals.begin(), vals.end());

    size_t mid = vals.size() / 2;
    double smoothed = (vals.size() % 2 == 1)
        ? vals[mid]
        : ((vals[mid - 1] + vals[mid]) / 2.0);

    if (level_.has_value() && std::abs(smoothed - *level_) < deadband_) {
        return {};
    }

    double new_level = integer_ ? round_half_to_even(smoothed) : smoothed;
    if (level_.has_value() && *level_ == new_level) {
        return {};
    }

    std::optional<double> previous = level_;
    level_ = new_level;

    StreamEvent ev;
    ev.type = StreamEventType::CountChanged;
    ev.name = name_;
    ev.source = obs.source;
    ev.t = obs.t;
    ev.count_value = new_level;
    ev.count_previous = previous;
    return {std::move(ev)};
}

// ============================================================================
// LocationMachine
// ============================================================================

LocationMachine::LocationMachine(bool is_points, const FilterOptions& opts)
    : is_points_(is_points),
      min_conf_(opts.min_conf) {}

void LocationMachine::update_obs(const SpecObservation& obs) {
    double conf = obs.conf.value_or(0.0);
    if (min_conf_.has_value() && conf < *min_conf_) {
        return;
    }
    if (obs.where_loc.has_value()) {
        last_box_ = obs.where_loc->box_coords;
        last_point_ = obs.where_loc->point;
    } else {
        last_box_.reset();
        last_point_.reset();
    }
}

void LocationMachine::update_v2(
    const nlohmann::json& value,
    double conf,
    const std::optional<WhereLoc>& where_loc
) {
    if (min_conf_.has_value() && conf < *min_conf_) {
        return;
    }
    if (where_loc.has_value()) {
        last_box_ = where_loc->box_coords;
        last_point_ = where_loc->point;
        return;
    }
    if (value.is_object()) {
        if (value.contains("points") && value["points"].is_array()) {
            points_ = value["points"];
            if (!points_.empty() && points_[0].is_object()
                && points_[0].contains("x") && points_[0]["x"].is_number()
                && points_[0].contains("y") && points_[0]["y"].is_number()) {
                last_point_ = std::array<double, 2>{
                    points_[0]["x"].get<double>(),
                    points_[0]["y"].get<double>()
                };
            } else {
                last_point_.reset();
            }
            return;
        }
        if (value.contains("boxes") && value["boxes"].is_array()) {
            boxes_ = value["boxes"];
            if (!boxes_.empty() && boxes_[0].is_object()
                && boxes_[0].contains("x0") && boxes_[0]["x0"].is_number()
                && boxes_[0].contains("y0") && boxes_[0]["y0"].is_number()
                && boxes_[0].contains("x1") && boxes_[0]["x1"].is_number()
                && boxes_[0].contains("y1") && boxes_[0]["y1"].is_number()) {
                last_box_ = std::array<double, 4>{
                    boxes_[0]["x0"].get<double>(),
                    boxes_[0]["y0"].get<double>(),
                    boxes_[0]["x1"].get<double>(),
                    boxes_[0]["y1"].get<double>()
                };
            } else {
                last_box_.reset();
            }
            return;
        }
    }
    // Missing or null location clears last known location.
    last_box_.reset();
    last_point_.reset();
}

nlohmann::json LocationMachine::current_value() const {
    return is_points_ ? points_ : boxes_;
}

// ============================================================================
// FilterCore
// ============================================================================

FilterCore::FilterCore(const nlohmann::json& questions, const nlohmann::json& filters) {
    init_from_json(questions, filters);
}

FilterCore::FilterCore(const std::string& questions_json, const std::string& filters_json) {
    nlohmann::json q;
    try {
        q = nlohmann::json::parse(questions_json);
    } catch (const std::exception& e) {
        throw_invalid_config(std::string("invalid questions JSON: ") + e.what());
    }
    nlohmann::json f = nlohmann::json::object();
    if (!filters_json.empty()) {
        try {
            f = nlohmann::json::parse(filters_json);
        } catch (const std::exception& e) {
            throw_invalid_config(std::string("invalid filters JSON: ") + e.what());
        }
    }
    init_from_json(q, f);
}

void FilterCore::init_from_json(const nlohmann::json& questions, const nlohmann::json& filters) {
    if (!questions.is_array()) {
        throw_invalid_config("questions must be a JSON array");
    }
    if (!filters.is_null() && !filters.is_object()) {
        throw_invalid_config("filters must be a JSON object");
    }

    std::set<std::string> known;
    for (const auto& q : questions) {
        if (!q.is_object() || !q.contains("id") || !q["id"].is_string()) {
            throw_invalid_config("each question must be an object with string 'id'");
        }
        std::string id = q["id"].get<std::string>();
        if (id.empty()) {
            throw_invalid_config("question id must not be empty");
        }
        if (!known.insert(id).second) {
            throw_invalid_config("duplicate question id '" + id + "'");
        }
    }

    if (filters.is_object()) {
        for (auto it = filters.begin(); it != filters.end(); ++it) {
            if (known.find(it.key()) == known.end()) {
                throw_invalid_config("filter references unknown question id '" + it.key() + "'");
            }
        }
    }

    order_.reserve(questions.size());
    for (const auto& q : questions) {
        std::string id = q["id"].get<std::string>();
        FilterOptions opts;
        if (filters.is_object() && filters.contains(id)) {
            opts = FilterOptions::from_json(filters[id]);
        }

        if (!q.contains("type")) {
            throw_invalid_config("question '" + id + "' missing 'type'");
        }
        const auto& kind = q["type"];
        std::string mapped_signal;
        if (kind.is_string()) {
            std::string ks = kind.get<std::string>();
            if (ks == "yes_no") {
                mapped_signal = "state";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with watch type '" + ks + "'");
                }
                machines_.emplace(id, StateMachine(id, true, opts));
            } else if (ks == "count" || ks == "number") {
                mapped_signal = "count";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with watch type '" + ks + "'");
                }
                machines_.emplace(id, CountMachine(id, opts));
            } else if (ks == "moment") {
                mapped_signal = "event";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with watch type '" + ks + "'");
                }
                machines_.emplace(id, EventMachine(id, opts));
            } else if (ks == "points" || ks == "point") {
                mapped_signal = "location";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with watch type '" + ks + "'");
                }
                machines_.emplace(id, LocationMachine(true, opts));
            } else if (ks == "boxes" || ks == "box") {
                mapped_signal = "location";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with watch type '" + ks + "'");
                }
                machines_.emplace(id, LocationMachine(false, opts));
            } else if (ks == "choice") {
                mapped_signal = "state";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with watch type '" + ks + "'");
                }
                machines_.emplace(id, StateMachine(id, false, opts));
            } else {
                throw_invalid_config("unknown question type '" + ks + "'");
            }
        } else if (kind.is_object()) {
            if (kind.contains("choice")) {
                mapped_signal = "state";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with choice watch");
                }
                machines_.emplace(id, StateMachine(id, false, opts));
            } else if (kind.contains("points")) {
                mapped_signal = "location";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with points watch");
                }
                machines_.emplace(id, LocationMachine(true, opts));
            } else if (kind.contains("boxes")) {
                mapped_signal = "location";
                if (opts.signal && *opts.signal != mapped_signal) {
                    throw_invalid_config("signal '" + *opts.signal + "' incompatible with boxes watch");
                }
                machines_.emplace(id, LocationMachine(false, opts));
            } else {
                throw_invalid_config("unknown tagged question type for '" + id + "'");
            }
        } else {
            throw_invalid_config("invalid question type for '" + id + "'");
        }
        order_.push_back(std::move(id));
    }
}

void FilterCore::record_events(const std::vector<StreamEvent>& emitted) {
    for (const auto& ev : emitted) {
        events_.push_back(ev);
    }
    while (events_.size() > MAX_TIMELINE_EVENTS) {
        events_.pop_front();
    }
}

std::vector<StreamEvent> FilterCore::process_answer(
    double t,
    const std::string& source,
    const nlohmann::json& ans
) {
    if (!ans.is_object() || !ans.contains("question") || !ans["question"].is_string()) {
        return {};
    }
    std::string qid = ans["question"].get<std::string>();
    auto it = machines_.find(qid);
    if (it == machines_.end() || !ans.contains("value")) {
        return {};
    }
    double conf = 0.0;
    if (ans.contains("confidence") && ans["confidence"].is_number()) {
        conf = ans["confidence"].get<double>();
    } else if (ans.contains("conf") && ans["conf"].is_number()) {
        conf = ans["conf"].get<double>();
    }
    const auto& val = ans["value"];

    SpecObservation base_obs;
    base_obs.t = t;
    base_obs.source = (ans.contains("source") && ans["source"].is_string())
        ? ans["source"].get<std::string>()
        : source;
    base_obs.conf = conf;
    if (ans.contains("probs") && ans["probs"].is_object()) {
        for (auto pit = ans["probs"].begin(); pit != ans["probs"].end(); ++pit) {
            if (pit.value().is_number()) {
                base_obs.probs[pit.key()] = pit.value().get<double>();
            }
        }
    }
    if (ans.contains("onset") && ans["onset"].is_number()) {
        base_obs.onset = ans["onset"].get<double>();
    }
    if (ans.contains("where") && !ans["where"].is_null()) {
        base_obs.where_loc = parse_where(ans["where"]);
    }

    return std::visit([&](auto& machine) -> std::vector<StreamEvent> {
        using T = std::decay_t<decltype(machine)>;
        if constexpr (std::is_same_v<T, StateMachine>) {
            if (val.is_object() && val.contains("yes_no")
                && (val["yes_no"].is_boolean() || val["yes_no"].is_null())) {
                SpecObservation obs = base_obs;
                obs.value = val["yes_no"];
                return machine.update_obs(obs);
            }
            if (val.is_object() && val.contains("choice")
                && (val["choice"].is_string() || val["choice"].is_null())) {
                SpecObservation obs = base_obs;
                obs.value = val["choice"];
                return machine.update_obs(obs);
            }
            return {};
        } else if constexpr (std::is_same_v<T, EventMachine>) {
            if (val.is_object() && val.contains("moment") && val["moment"].is_boolean()) {
                SpecObservation obs = base_obs;
                obs.fired = val["moment"].get<bool>();
                return machine.update_obs(obs, machine.gate());
            }
            return {};
        } else if constexpr (std::is_same_v<T, CountMachine>) {
            if (val.is_object() && val.contains("count")) {
                SpecObservation obs = base_obs;
                obs.value = val["count"];
                return machine.update_obs(obs);
            }
            return {};
        } else if constexpr (std::is_same_v<T, LocationMachine>) {
            machine.update_v2(val, conf, base_obs.where_loc);
            return {};
        }
    }, it->second);
}

std::vector<StreamEvent> FilterCore::process_frame(const nlohmann::json& frame_result) {
    std::vector<StreamEvent> emitted;
    if (!frame_result.is_object() || !frame_result.contains("t") || !detail::is_finite_number(frame_result["t"])) {
        throw OpenWatchError(ErrorCode::InvalidInput, "frame_result needs a numeric t");
    }
    const double t = frame_result["t"].get<double>();
    std::string source = (frame_result.contains("source") && frame_result["source"].is_string())
        ? frame_result["source"].get<std::string>()
        : "span-03";
    if (frame_result.contains("answers") && frame_result["answers"].is_array()) {
        for (const auto& ans : frame_result["answers"]) {
            auto evs = process_answer(t, source, ans);
            emitted.insert(emitted.end(), evs.begin(), evs.end());
        }
    }
    record_events(emitted);
    return emitted;
}

std::string FilterCore::process_result_json(const std::string& frame_result_json) {
    nlohmann::json j;
    try {
        j = nlohmann::json::parse(frame_result_json);
    } catch (const std::exception& e) {
        throw OpenWatchError(
            ErrorCode::InvalidInput,
            std::string("invalid frame_result JSON: ") + e.what()
        );
    }
    auto emitted = process_frame(j);
    nlohmann::json arr = nlohmann::json::array();
    for (const auto& ev : emitted) {
        arr.push_back(event_json(ev));
    }
    return arr.dump();
}

std::vector<StreamEvent> FilterCore::finish(const std::string& reason) {
    std::vector<StreamEvent> emitted;
    for (const auto& name : order_) {
        auto it = machines_.find(name);
        if (it != machines_.end()) {
            if (auto* sm = std::get_if<StateMachine>(&it->second)) {
                auto evs = sm->finish(reason);
                emitted.insert(emitted.end(), evs.begin(), evs.end());
            }
        }
    }
    record_events(emitted);
    return emitted;
}

std::string FilterCore::finish_json(const std::string& reason) {
    auto emitted = finish(reason);
    nlohmann::json arr = nlohmann::json::array();
    for (const auto& ev : emitted) {
        arr.push_back(event_json(ev));
    }
    return arr.dump();
}

nlohmann::json FilterCore::values() const {
    nlohmann::json out = nlohmann::json::object();
    for (const auto& name : order_) {
        auto it = machines_.find(name);
        if (it == machines_.end()) {
            continue;
        }
        out[name] = std::visit([](const auto& machine) -> nlohmann::json {
            using T = std::decay_t<decltype(machine)>;
            if constexpr (std::is_same_v<T, StateMachine>) {
                return machine.current_value();
            } else if constexpr (std::is_same_v<T, EventMachine>) {
                return machine.last_fired()
                    ? nlohmann::json(*machine.last_fired())
                    : nlohmann::json(nullptr);
            } else if constexpr (std::is_same_v<T, CountMachine>) {
                return machine.level()
                    ? nlohmann::json(*machine.level())
                    : nlohmann::json(nullptr);
            } else if constexpr (std::is_same_v<T, LocationMachine>) {
                return machine.current_value();
            }
        }, it->second);
    }
    return out;
}

std::string FilterCore::values_json() const {
    return values().dump();
}

nlohmann::json FilterCore::watch_state(const std::string& id) const {
    auto it = machines_.find(id);
    if (it == machines_.end()) {
        return nlohmann::json(nullptr);
    }
    return std::visit([](const auto& machine) -> nlohmann::json {
        using T = std::decay_t<decltype(machine)>;
        if constexpr (std::is_same_v<T, StateMachine>) {
            nlohmann::json since_val = machine.since()
                ? nlohmann::json(*machine.since())
                : nlohmann::json(nullptr);
            return nlohmann::json{
                {"value", machine.current_value()},
                {"active", machine.active()},
                {"since", since_val},
            };
        } else if constexpr (std::is_same_v<T, EventMachine>) {
            nlohmann::json lf_val = machine.last_fired()
                ? nlohmann::json(*machine.last_fired())
                : nlohmann::json(nullptr);
            return nlohmann::json{
                {"count", machine.count()},
                {"last_fired", lf_val},
            };
        } else if constexpr (std::is_same_v<T, CountMachine>) {
            nlohmann::json lv_val = machine.level()
                ? nlohmann::json(*machine.level())
                : nlohmann::json(nullptr);
            return nlohmann::json{
                {"value", lv_val},
            };
        } else if constexpr (std::is_same_v<T, LocationMachine>) {
            nlohmann::json box_val = nullptr;
            if (auto b = machine.last_box()) {
                box_val = nlohmann::json::array({(*b)[0], (*b)[1], (*b)[2], (*b)[3]});
            }
            nlohmann::json pt_val = nullptr;
            if (auto p = machine.last_point()) {
                pt_val = nlohmann::json::array({(*p)[0], (*p)[1]});
            }
            return nlohmann::json{
                {"box", box_val},
                {"point", pt_val},
            };
        }
    }, it->second);
}

std::string FilterCore::events_json() const {
    nlohmann::json arr = nlohmann::json::array();
    for (const auto& ev : events_) {
        arr.push_back(event_json(ev));
    }
    return arr.dump();
}

std::string FilterCore::timeline_text() const {
    std::string out;
    char buf[256];
    for (size_t i = 0; i < events_.size(); ++i) {
        if (i > 0) {
            out.push_back('\n');
        }
        const auto& ev = events_[i];
        switch (ev.type) {
            case StreamEventType::StateStarted: {
                std::string val_str = state_json(ev.value).dump();
                std::snprintf(buf, sizeof(buf), "%6.1fs  START  ", ev.t);
                out += buf;
                out += ev.name + "=" + val_str;
                std::snprintf(buf, sizeof(buf), " (conf=%.2f)", ev.conf);
                out += buf;
                break;
            }
            case StreamEventType::StateEnded: {
                std::snprintf(buf, sizeof(buf), "%6.1fs  END    ", ev.t);
                out += buf;
                out += ev.name;
                std::snprintf(buf, sizeof(buf), " (%.1fs, ", ev.duration);
                out += buf;
                out += ev.reason + ")";
                break;
            }
            case StreamEventType::EventFired: {
                std::snprintf(buf, sizeof(buf), "%6.1fs  FIRED  ", ev.t);
                out += buf;
                out += ev.name;
                std::snprintf(buf, sizeof(buf), " (conf=%.2f)", ev.conf);
                out += buf;
                break;
            }
            case StreamEventType::CountChanged: {
                std::string prev_str = ev.count_previous
                    ? format_number(*ev.count_previous)
                    : "none";
                std::snprintf(buf, sizeof(buf), "%6.1fs  COUNT  ", ev.t);
                out += buf;
                out += ev.name + ": " + prev_str + " -> " + format_number(ev.count_value);
                break;
            }
        }
    }
    return out;
}


std::string StreamEvent::to_json() const { return event_json(*this).dump(); }

FilterEngine::FilterEngine(const std::string& questions, const std::string& filters)
    : core_(std::make_unique<FilterCore>(questions, filters)) {}
FilterCore& FilterEngine::core() const {
    if (!core_) throw OpenWatchError(ErrorCode::InvalidInput, "filter engine has been moved");
    return *core_;
}

FilterEngine::~FilterEngine() = default;
FilterEngine::FilterEngine(FilterEngine&&) noexcept = default;
FilterEngine& FilterEngine::operator=(FilterEngine&&) noexcept = default;

std::vector<StreamEvent> FilterEngine::process_frame(const std::string& raw) {
    try {
        return core().process_frame(nlohmann::json::parse(raw));
    } catch (const nlohmann::json::exception& e) {
        throw OpenWatchError(ErrorCode::InvalidInput, e.what());
    }
}

std::string FilterEngine::process_result_json(const std::string& raw) {
    return core().process_result_json(raw);
}

std::vector<StreamEvent> FilterEngine::finish(const std::string& reason) { return core().finish(reason); }
std::string FilterEngine::finish_json(const std::string& reason) { return core().finish_json(reason); }
Values FilterEngine::values() const { return detail::typed_values(core().values()); }
std::string FilterEngine::values_json() const { return core().values_json(); }
std::string FilterEngine::watch_state_json(const std::string& id) const { return core().watch_state(id).dump(); }
const std::deque<StreamEvent>& FilterEngine::events() const noexcept {
    static const std::deque<StreamEvent> empty;
    return core_ ? core_->events() : empty;
}
std::string FilterEngine::events_json() const { return core().events_json(); }
std::string FilterEngine::timeline_text() const { return core().timeline_text(); }

} // namespace openwatch
