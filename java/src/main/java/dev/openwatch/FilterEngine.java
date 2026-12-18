package dev.openwatch;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Complete client-side 8-Filter perception engine (Filters + Events + Values + Timeline).
 *
 * <p>Implements the shared OpenWatch conformance specification ({@code spec/signals/*.json})
 * across all 8 canonical filter parameters ({@code debounce}, {@code hysteresis},
 * {@code throttle}, {@code timeout}, {@code window}, {@code deadband}, {@code integer},
 * {@code min_conf}) and all Span-03 v2 question kinds.
 */
public final class FilterEngine {
    public static final int MAX_TIMELINE_EVENTS = 10_000;
    private static final double EPSILON = 1e-6;

    /**
     * Per-question client-side filter configuration covering all 8 canonical parameters.
     */
    public static final class FilterOptions {
        private Double debounceOn;
        private Double debounceOff;
        private Double hysteresisUpper;
        private Double hysteresisLower;
        private Double throttle;
        private Double timeout;
        private Double window;
        private Double deadband;
        private Boolean integer;
        private Double minConf;

        public FilterOptions() {}

        public static FilterOptions defaults() {
            return new FilterOptions();
        }

        public FilterOptions debounce(double scalar) {
            this.debounceOn = scalar;
            this.debounceOff = scalar;
            return this;
        }

        public FilterOptions debounce(double on, double off) {
            this.debounceOn = on;
            this.debounceOff = off;
            return this;
        }

        public FilterOptions hysteresis(double upper, double lower) {
            this.hysteresisUpper = upper;
            this.hysteresisLower = lower;
            return this;
        }

        public FilterOptions throttle(double throttle) {
            this.throttle = throttle;
            return this;
        }

        public FilterOptions timeout(double timeout) {
            this.timeout = timeout;
            return this;
        }

        public FilterOptions window(double window) {
            this.window = window;
            return this;
        }

        public FilterOptions deadband(double deadband) {
            this.deadband = deadband;
            return this;
        }

        public FilterOptions integer(boolean integer) {
            this.integer = integer;
            return this;
        }

        public FilterOptions minConf(double minConf) {
            this.minConf = minConf;
            return this;
        }

        public Double debounceOn() { return debounceOn; }
        public Double debounceOff() { return debounceOff; }
        public boolean hasHysteresis() { return hysteresisUpper != null && hysteresisLower != null; }
        public Double hysteresisUpper() { return hysteresisUpper; }
        public Double hysteresisLower() { return hysteresisLower; }
        public Double throttle() { return throttle; }
        public Double timeout() { return timeout; }
        public Double window() { return window; }
        public Double deadband() { return deadband; }
        public Boolean integer() { return integer; }
        public Double minConf() { return minConf; }

        public static FilterOptions fromMap(Map<String, Object> map) {
            FilterOptions opts = new FilterOptions();
            if (map == null) {
                return opts;
            }
            if (map.containsKey("debounce") && map.get("debounce") != null) {
                Object dv = map.get("debounce");
                if (dv instanceof Number n) {
                    opts.debounce(n.doubleValue());
                } else if (dv instanceof List<?> arr) {
                    if (arr.size() != 2) {
                        throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                                "debounce takes one or two values");
                    }
                    Double a = Json.asDouble(arr.get(0));
                    Double b = Json.asDouble(arr.get(1));
                    if (a == null || b == null) {
                        throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                                "debounce pair entries must be numbers");
                    }
                    opts.debounce(a, b);
                } else {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                            "invalid debounce option");
                }
            }
            if (map.containsKey("hysteresis") && map.get("hysteresis") != null) {
                Object hv = map.get("hysteresis");
                if (!(hv instanceof List<?> arr) || arr.size() != 2) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                            "hysteresis needs two values");
                }
                Double upper = Json.asDouble(arr.get(0));
                Double lower = Json.asDouble(arr.get(1));
                if (upper == null || lower == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                            "hysteresis entries must be numbers");
                }
                opts.hysteresis(upper, lower);
            }
            if (map.containsKey("throttle") && map.get("throttle") != null) {
                Double v = Json.asDouble(map.get("throttle"));
                if (v == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "throttle must be a number");
                }
                opts.throttle(v);
            }
            if (map.containsKey("timeout") && map.get("timeout") != null) {
                Double v = Json.asDouble(map.get("timeout"));
                if (v == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "timeout must be a number");
                }
                opts.timeout(v);
            }
            if (map.containsKey("window") && map.get("window") != null) {
                Double v = Json.asDouble(map.get("window"));
                if (v == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "window must be a number");
                }
                opts.window(v);
            }
            if (map.containsKey("deadband") && map.get("deadband") != null) {
                Double v = Json.asDouble(map.get("deadband"));
                if (v == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "deadband must be a number");
                }
                opts.deadband(v);
            }
            if (map.containsKey("integer") && map.get("integer") != null) {
                Boolean b = Json.asBoolean(map.get("integer"));
                if (b == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "integer must be a boolean");
                }
                opts.integer(b);
            }
            Object mc = map.containsKey("min_conf") ? map.get("min_conf") : map.get("minConf");
            if (mc != null) {
                Double v = Json.asDouble(mc);
                if (v == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "min_conf must be a number");
                }
                opts.minConf(v);
            }
            return opts;
        }

        public static Map<String, FilterOptions> parseFilterMapJson(String filtersJson) {
            if (filtersJson == null || filtersJson.isBlank()) {
                return Map.of();
            }
            Map<String, Object> raw = Json.parseObject(filtersJson);
            Map<String, FilterOptions> out = new LinkedHashMap<>();
            for (Map.Entry<String, Object> e : raw.entrySet()) {
                Map<String, Object> fm = Json.asMap(e.getValue());
                if (fm == null) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                            "filter options for '" + e.getKey() + "' must be a JSON object");
                }
                out.put(e.getKey(), fromMap(fm));
            }
            return out;
        }
    }

    /**
     * Spatial location attached to a spec/event observation.
     */
    public record WhereLoc(double[] point, double[] boxCoords) {
        public Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("point", point);
            m.put("box", boxCoords);
            return m;
        }

        public static WhereLoc fromMap(Map<String, Object> map) {
            if (map == null) return null;
            double[] pt = parseDoubleArray(Json.asList(map.get("point")), 2);
            double[] bx = parseDoubleArray(Json.asList(map.get("box")), 4);
            return new WhereLoc(pt, bx);
        }

        private static double[] parseDoubleArray(List<Object> list, int expectedLen) {
            if (list == null || list.size() != expectedLen) return null;
            double[] out = new double[expectedLen];
            for (int i = 0; i < expectedLen; i++) {
                Double d = Json.asDouble(list.get(i));
                if (d == null) return null;
                out[i] = d;
            }
            return out;
        }
    }

    /**
     * Normalized observation input matching {@code spec/signals/*.json}.
     */
    public static final class SpecObservation {
        public double t;
        public String source = "span-03";
        public Object value;
        public Double conf;
        public Map<String, Double> probs = Collections.emptyMap();
        public Boolean fired;
        public Double onset;
        public WhereLoc whereLoc;

        public SpecObservation(double t, String source) {
            this.t = t;
            this.source = source != null ? source : "span-03";
        }
    }

    /**
     * Semantic event type emitted by {@link FilterEngine}.
     */
    public enum EventType {
        STATE_STARTED("state_started"),
        STATE_ENDED("state_ended"),
        EVENT_FIRED("event_fired"),
        COUNT_CHANGED("count_changed");

        private final String wireName;

        EventType(String wireName) {
            this.wireName = wireName;
        }

        public String wireName() {
            return wireName;
        }
    }

    /**
     * Typed semantic event emitted by {@link FilterEngine}.
     */
    public sealed interface StreamEvent {
        EventType type();
        String name();
        String source();
        double t();

        // Common projections for callers consuming a heterogeneous event stream.
        default String id() { return null; }
        default Double confirmedT() { return null; }
        default Double startT() { return null; }
        default Double duration() { return null; }
        default Object value() { return null; }
        default Object previous() { return null; }
        default Double conf() { return null; }
        default Double peakConf() { return null; }
        default String reason() { return null; }
        default WhereLoc whereLoc() { return null; }

        record StateStarted(
                String id, String name, String source, double t, Double confirmedT,
                Object value, Object previous, Double conf
        ) implements StreamEvent {
            public StateStarted {
                source = source != null ? source : "";
            }

            @Override public EventType type() { return EventType.STATE_STARTED; }
        }

        static StreamEvent stateStarted(
                String id, String name, String source, double t, double confirmedT,
                Object value, Object previous, double conf
        ) {
            return new StateStarted(id, name, source, t, confirmedT, value, previous, conf);
        }

        record StateEnded(
                String id, String name, String source, double t, Double startT, Double duration,
                Object value, Double peakConf, String reason
        ) implements StreamEvent {
            public StateEnded {
                source = source != null ? source : "";
            }

            @Override public EventType type() { return EventType.STATE_ENDED; }
        }

        static StreamEvent stateEnded(
                String id, String name, String source, double t, double startT, double duration,
                Object value, double peakConf, String reason
        ) {
            return new StateEnded(id, name, source, t, startT, duration, value, peakConf, reason);
        }

        record EventFired(
                String name, String source, double t, Double conf, WhereLoc whereLoc
        ) implements StreamEvent {
            public EventFired {
                source = source != null ? source : "";
            }

            @Override public EventType type() { return EventType.EVENT_FIRED; }
        }

        static StreamEvent eventFired(
                String name, String source, double t, double conf, WhereLoc whereLoc
        ) {
            return new EventFired(name, source, t, conf, whereLoc);
        }

        record CountChanged(
                String name, String source, double t, Double value, Double previous
        ) implements StreamEvent {
            public CountChanged {
                source = source != null ? source : "";
            }

            @Override public EventType type() { return EventType.COUNT_CHANGED; }
        }

        static StreamEvent countChanged(
                String name, String source, double t, double value, Double previous
        ) {
            return new CountChanged(name, source, t, value, previous);
        }

        default Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("type", type().wireName());
            m.put("t", t());
            m.put("name", name());
            m.put("source", source());
            switch (type()) {
                case STATE_STARTED -> {
                    m.put("id", id());
                    m.put("value", value());
                    m.put("previous", previous());
                    m.put("confirmed_t", confirmedT());
                    m.put("conf", conf());
                }
                case STATE_ENDED -> {
                    m.put("id", id());
                    m.put("value", value());
                    m.put("start_t", startT());
                    m.put("peak_conf", peakConf());
                    m.put("reason", reason());
                    m.put("duration", duration());
                }
                case EVENT_FIRED -> {
                    m.put("conf", conf());
                    m.put("where", whereLoc() != null ? whereLoc().toMap() : null);
                }
                case COUNT_CHANGED -> {
                    m.put("value", value());
                    m.put("previous", previous());
                }
            }
            return m;
        }

        default String toJson() {
            return Json.stringify(toMap());
        }
    }

    /**
     * IEEE 754 round-half-to-even (matching Python's {@code round()} pinned by {@code spec/signals/}).
     */
    public static double roundHalfToEven(double x) {
        double r = Math.rint(x);
        return r == 0.0 ? 0.0 : r;
    }


    private sealed interface SignalMachine permits StateMachine, EventMachine, CountMachine, LocationMachine {
        List<StreamEvent> answer(double t, Protocol.Answer answer, String source);
        List<StreamEvent> observe(SpecObservation obs, boolean applyThrottle);
        Object value();
        void snapshot(Map<String, Object> out);
        default boolean admit(double t) { return true; }
        default List<StreamEvent> finish(String reason) { return List.of(); }
    }

    /**
     * State machine for {@code yes_no} and {@code choice} watches with debounce, hysteresis,
     * timeout, and min_conf filtering.
     */
    public static final class StateMachine implements SignalMachine {
        @Override
        public List<StreamEvent> answer(double t, Protocol.Answer ans, String src) {
            if (ans.kind() != (isYesNo ? Protocol.Kind.YES_NO : Protocol.Kind.CHOICE)) return List.of();
            SpecObservation obs = new SpecObservation(t, src);
            obs.value = isYesNo ? ans.asBoolean() : ans.asChoice();
            obs.conf = ans.confidence();
            return updateObs(obs);
        }

        @Override
        public List<StreamEvent> observe(SpecObservation obs, boolean applyThrottle) {
            return updateObs(obs);
        }

        @Override
        public Object value() { return currentValue(); }

        @Override
        public void snapshot(Map<String, Object> out) {
            out.put("value", currentValue());
            out.put("active", active());
            out.put("since", since());
        }

        private final String name;
        private final boolean isYesNo;
        private final double debounceOn;
        private final double debounceOff;
        private final boolean hasHysteresis;
        private final double hysteresisUpper;
        private final double hysteresisLower;
        private final double timeout;
        private final Double minConf;

        private Object current;
        private String stateId;
        private double startT;
        private double peakConf;
        private Object candidate;
        private double candidateSince;
        private double candidateConf;
        private Double lastT;
        private String lastSource = "";
        private long count;

        public StateMachine(String name, boolean isYesNo, FilterOptions opts) {
            FilterOptions o = opts != null ? opts : FilterOptions.defaults();
            double dOn = o.debounceOn() != null ? o.debounceOn() : 0.6;
            double dOff = o.debounceOff() != null ? o.debounceOff() : 1.0;
            if (dOn < 0.0 || dOff < 0.0) {
                throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                        "debounce times must be >= 0");
            }
            if (o.hasHysteresis()) {
                if (!isYesNo) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                            "hysteresis applies to yes_no watches only");
                }
                double upper = o.hysteresisUpper();
                double lower = o.hysteresisLower();
                if (!(0.0 <= lower && lower <= upper && upper <= 1.0)) {
                    throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                            "hysteresis needs (upper, lower) with 0 <= lower <= upper <= 1");
                }
                this.hasHysteresis = true;
                this.hysteresisUpper = upper;
                this.hysteresisLower = lower;
            } else {
                this.hasHysteresis = false;
                this.hysteresisUpper = 0.0;
                this.hysteresisLower = 0.0;
            }
            this.name = name;
            this.isYesNo = isYesNo;
            this.debounceOn = dOn;
            this.debounceOff = dOff;
            this.timeout = o.timeout() != null ? o.timeout() : 3.0;
            this.minConf = o.minConf();
        }

        private boolean tracked(Object val) {
            if (val == null) return false;
            if (isYesNo) return Boolean.TRUE.equals(val);
            return true;
        }

        public boolean active() {
            return tracked(current);
        }

        public Double since() {
            return active() ? startT : null;
        }

        public Object currentValue() {
            return current;
        }

        private double delayFor(Object val) {
            if (tracked(val)) {
                return debounceOn;
            } else if (active()) {
                return debounceOff;
            } else {
                return 0.0;
            }
        }

        private Object classify(SpecObservation obs) {
            double conf = obs.conf != null ? obs.conf : 0.0;
            if (minConf != null && conf < minConf) {
                return null;
            }
            if (!isYesNo) {
                return obs.value;
            }
            boolean rawTruthy;
            if (obs.value == null) {
                rawTruthy = false;
            } else if (obs.value instanceof Boolean b) {
                rawTruthy = b;
            } else if (obs.value instanceof Number n) {
                rawTruthy = n.doubleValue() != 0.0;
            } else if (obs.value instanceof String s) {
                rawTruthy = !s.isEmpty();
            } else {
                rawTruthy = true;
            }
            if (!hasHysteresis) {
                return rawTruthy;
            }
            double pYes;
            if (obs.probs != null && obs.probs.containsKey("yes")) {
                pYes = obs.probs.get("yes");
            } else {
                pYes = rawTruthy ? conf : (1.0 - conf);
            }
            if (Boolean.TRUE.equals(current)) {
                return !(pYes <= hysteresisLower);
            } else {
                return pYes >= hysteresisUpper;
            }
        }

        private List<StreamEvent> endState(double t, String reason, String source) {
            if (!active() || stateId == null) {
                return List.of();
            }
            String id = stateId;
            stateId = null;
            double dur = Math.max(0.0, t - startT);
            return List.of(StreamEvent.stateEnded(
                    id, name, source, t, startT, dur, current, peakConf, reason
            ));
        }

        public List<StreamEvent> updateObs(SpecObservation obs) {
            List<StreamEvent> events = new ArrayList<>();
            double t = obs.t;
            if (lastT != null && (t - lastT > timeout)) {
                events.addAll(endState(lastT, "stale", obs.source));
                current = null;
                candidate = null;
            }
            lastT = t;
            lastSource = obs.source;

            Object value = classify(obs);
            if (value == null) {
                return events;
            }
            double conf = obs.conf != null ? obs.conf : 0.0;
            if (Objects.equals(value, current)) {
                candidate = null;
                if (active() && conf > peakConf) {
                    peakConf = conf;
                }
                return events;
            }
            if (!Objects.equals(value, candidate)) {
                candidate = value;
                candidateSince = t;
                candidateConf = conf;
            } else if (conf > candidateConf) {
                candidateConf = conf;
            }
            if (t - candidateSince < delayFor(value) - EPSILON) {
                return events;
            }

            double begin = candidateSince;
            events.addAll(endState(begin, "changed", obs.source));
            Object previous = current;
            current = value;
            candidate = null;

            if (tracked(value)) {
                count++;
                String id = name + "-" + count;
                stateId = id;
                startT = begin;
                peakConf = candidateConf;
                events.add(StreamEvent.stateStarted(
                        id, name, obs.source, begin, t, value, previous, candidateConf
                ));
            }
            return events;
        }

        public List<StreamEvent> finish(String reason) {
            double endT = lastT != null ? lastT : startT;
            return endState(endT, reason, lastSource);
        }
    }

    /**
     * Event machine for {@code moment} watches with throttle and min_conf filtering.
     */
    public static final class EventMachine implements SignalMachine {
        @Override
        public List<StreamEvent> answer(double t, Protocol.Answer ans, String src) {
            if (ans.kind() != Protocol.Kind.MOMENT) return List.of();
            SpecObservation obs = new SpecObservation(t, src);
            obs.fired = ans.asBoolean();
            obs.conf = ans.confidence();
            return updateObs(obs, true);
        }

        @Override
        public List<StreamEvent> observe(SpecObservation obs, boolean applyThrottle) {
            return updateObs(obs, applyThrottle);
        }

        @Override
        public Object value() { return lastFired(); }

        @Override
        public void snapshot(Map<String, Object> out) {
            out.put("count", count());
            out.put("last_fired", lastFired());
        }

        private final String name;
        private final double throttle;
        private final Double minConf;
        private Double lastFired;
        private long count;
        private Double lastDelivered;

        public EventMachine(String name, FilterOptions opts) {
            FilterOptions o = opts != null ? opts : FilterOptions.defaults();
            double th = o.throttle() != null ? o.throttle() : 0.0;
            if (th < 0.0) {
                throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                        "throttle must be >= 0");
            }
            this.name = name;
            this.throttle = th;
            this.minConf = o.minConf();
        }

        public Double lastFired() {
            return lastFired;
        }

        public long count() {
            return count;
        }

        public List<StreamEvent> updateObs(SpecObservation obs, boolean applyThrottle) {
            if (!Boolean.TRUE.equals(obs.fired)) {
                return List.of();
            }
            double conf = obs.conf != null ? obs.conf : 0.0;
            if (minConf != null && conf < minConf) {
                return List.of();
            }
            double onset = obs.onset != null ? obs.onset : obs.t;
            lastFired = onset;
            count++;
            if (applyThrottle && !admit(onset)) {
                return List.of();
            }
            return List.of(StreamEvent.eventFired(name, obs.source, onset, conf, obs.whereLoc));
        }

        public boolean admit(double t) {
            if (throttle <= 0.0) {
                return true;
            }
            if (lastDelivered != null && (t - lastDelivered < throttle)) {
                return false;
            }
            lastDelivered = t;
            return true;
        }
    }

    /**
     * Count machine for {@code count} watches with sliding median window, deadband,
     * round-half-to-even integer snapping, and min_conf filtering.
     */
    public static final class CountMachine implements SignalMachine {
        @Override
        public List<StreamEvent> answer(double t, Protocol.Answer ans, String src) {
            if (ans.kind() != Protocol.Kind.COUNT) return List.of();
            SpecObservation obs = new SpecObservation(t, src);
            obs.value = ans.asCount();
            obs.conf = ans.confidence();
            return updateObs(obs);
        }

        @Override
        public List<StreamEvent> observe(SpecObservation obs, boolean applyThrottle) {
            return updateObs(obs);
        }

        @Override
        public Object value() { return level(); }

        @Override
        public void snapshot(Map<String, Object> out) {
            out.put("value", level());
        }

        private record Sample(double t, double v) {}

        private final String name;
        private final double window;
        private final double deadband;
        private final boolean integer;
        private final Double minConf;
        private final ArrayDeque<Sample> samples = new ArrayDeque<>();
        private Double level;

        public CountMachine(String name, FilterOptions opts) {
            FilterOptions o = opts != null ? opts : FilterOptions.defaults();
            double win = o.window() != null ? o.window() : 1.0;
            double db = o.deadband() != null ? o.deadband() : 0.6;
            if (win < 0.0 || db < 0.0) {
                throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                        "window and deadband must be >= 0");
            }
            this.name = name;
            this.window = win;
            this.deadband = db;
            this.integer = o.integer() != null ? o.integer() : true;
            this.minConf = o.minConf();
        }

        public Double level() {
            return level;
        }

        public List<StreamEvent> updateObs(SpecObservation obs) {
            double conf = obs.conf != null ? obs.conf : 0.0;
            if (minConf != null && conf < minConf) {
                return List.of();
            }
            Double val = parseNumeric(obs.value);
            if (val == null) {
                return List.of();
            }

            samples.addLast(new Sample(obs.t, val));
            while (!samples.isEmpty() && (obs.t - samples.peekFirst().t() > window)) {
                samples.removeFirst();
            }

            List<Double> vals = new ArrayList<>(samples.size());
            for (Sample s : samples) {
                vals.add(s.v());
            }
            Collections.sort(vals);
            int mid = vals.size() / 2;
            double smoothed = (vals.size() % 2 == 1)
                    ? vals.get(mid)
                    : (vals.get(mid - 1) + vals.get(mid)) / 2.0;

            if (level != null && Math.abs(smoothed - level) < deadband) {
                return List.of();
            }
            double nextLevel = integer ? roundHalfToEven(smoothed) : smoothed;
            if (level != null && Double.compare(level, nextLevel) == 0) {
                return List.of();
            }
            Double previous = level;
            level = nextLevel;
            return List.of(StreamEvent.countChanged(name, obs.source, obs.t, nextLevel, previous));
        }

        private static Double parseNumeric(Object raw) {
            if (raw == null) return null;
            if (raw instanceof Number n) {
                double d = n.doubleValue();
                return Double.isFinite(d) ? d : null;
            }
            if (raw instanceof Boolean b) {
                return b ? 1.0 : 0.0;
            }
            if (raw instanceof String s) {
                if (s.trim().isEmpty()) return null;
                try {
                    double d = Double.parseDouble(s.trim());
                    return Double.isFinite(d) ? d : null;
                } catch (NumberFormatException e) {
                    return null;
                }
            }
            return null;
        }
    }

    /**
     * Location machine for {@code points} and {@code boxes} watches with min_conf filtering.
     */
    public static final class LocationMachine implements SignalMachine {
        @Override
        public List<StreamEvent> answer(double t, Protocol.Answer ans, String src) {
            updateV2(ans, ans.confidence());
            return List.of();
        }

        @Override
        public List<StreamEvent> observe(SpecObservation obs, boolean applyThrottle) {
            updateObs(obs);
            return List.of();
        }

        @Override
        public Object value() { return currentValue(); }

        @Override
        public void snapshot(Map<String, Object> out) {
            out.put("box", lastBox());
            out.put("point", lastPoint());
        }

        private final boolean isPoints;
        private final Double minConf;
        private List<Protocol.Point> points = List.of();
        private List<Protocol.Rect> boxes = List.of();
        private double[] lastBox;
        private double[] lastPoint;

        public LocationMachine(boolean isPoints, FilterOptions opts) {
            FilterOptions o = opts != null ? opts : FilterOptions.defaults();
            this.isPoints = isPoints;
            this.minConf = o.minConf();
        }

        public double[] lastBox() {
            return lastBox;
        }

        public double[] lastPoint() {
            return lastPoint;
        }

        public void updateObs(SpecObservation obs) {
            double conf = obs.conf != null ? obs.conf : 0.0;
            if (minConf != null && conf < minConf) {
                return;
            }
            if (obs.whereLoc != null) {
                this.lastBox = obs.whereLoc.boxCoords();
                this.lastPoint = obs.whereLoc.point();
            } else {
                this.lastBox = null;
                this.lastPoint = null;
            }
        }

        void updateV2(Protocol.Answer ans, double conf) {
            if (minConf != null && conf < minConf) {
                return;
            }
            if (ans.kind() == Protocol.Kind.POINTS) {
                this.points = ans.asPoints();
                this.lastPoint = points.isEmpty() ? null : new double[]{points.get(0).x(), points.get(0).y()};
                this.lastBox = null;
            } else if (ans.kind() == Protocol.Kind.BOXES) {
                this.boxes = ans.asBoxes();
                if (boxes.isEmpty()) {
                    this.lastBox = null;
                    this.lastPoint = null;
                } else {
                    Protocol.Rect b = boxes.get(0);
                    this.lastBox = new double[]{b.x0(), b.y0(), b.x1(), b.y1()};
                    this.lastPoint = new double[]{(b.x0() + b.x1()) / 2.0, (b.y0() + b.y1()) / 2.0};
                }
            }
        }

        Object currentValue() {
            if (isPoints) {
                List<Map<String, Object>> out = new ArrayList<>(points.size());
                for (Protocol.Point p : points) out.add(p.toMap());
                return out;
            } else {
                List<Map<String, Object>> out = new ArrayList<>(boxes.size());
                for (Protocol.Rect r : boxes) out.add(r.toMap());
                return out;
            }
        }
    }

    private final List<String> order = new ArrayList<>();
    private final Map<String, SignalMachine> machines = new LinkedHashMap<>();
    private final ArrayDeque<StreamEvent> events = new ArrayDeque<>();

    public FilterEngine(List<Protocol.Question> questions, Map<String, FilterOptions> filters) {
        if (questions == null) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "questions must not be null");
        }
        Map<String, FilterOptions> filterMap = filters != null ? filters : Map.of();
        Set<String> known = new HashSet<>();
        for (Protocol.Question q : questions) {
            q.validate();
            known.add(q.id());
        }
        for (String key : filterMap.keySet()) {
            if (!known.contains(key)) {
                throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                        "filter references unknown question id '" + key + "'");
            }
        }
        for (Protocol.Question q : questions) {
            FilterOptions opts = filterMap.getOrDefault(q.id(), FilterOptions.defaults());
            SignalMachine machine = switch (q.kind()) {
                case YES_NO -> new StateMachine(q.id(), true, opts);
                case CHOICE -> new StateMachine(q.id(), false, opts);
                case MOMENT -> new EventMachine(q.id(), opts);
                case COUNT -> new CountMachine(q.id(), opts);
                case POINTS -> new LocationMachine(true, opts);
                case BOXES -> new LocationMachine(false, opts);
            };
            order.add(q.id());
            machines.put(q.id(), machine);
        }
    }

    public FilterEngine(String questionsJson, String filtersJson) {
        this(Protocol.Question.listFromJson(questionsJson), FilterOptions.parseFilterMapJson(filtersJson));
    }

    /**
     * Create a single-question {@link FilterEngine} after validating that {@code signalKind}
     * ({@code "state"}, {@code "event"}, {@code "count"}, or {@code "location"}) is compatible
     * with {@code question.kind()}.
     */
    public static FilterEngine forSignal(String signalKind, Protocol.Question question, FilterOptions opts) {
        if (question == null) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "question must not be null");
        }
        question.validate();
        if (signalKind == null) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG, "signalKind must not be null");
        }
        boolean ok = switch (signalKind) {
            case "state" -> question.kind() == Protocol.Kind.YES_NO || question.kind() == Protocol.Kind.CHOICE;
            case "event" -> question.kind() == Protocol.Kind.MOMENT;
            case "count" -> question.kind() == Protocol.Kind.COUNT;
            case "location" -> question.kind() == Protocol.Kind.POINTS || question.kind() == Protocol.Kind.BOXES;
            default -> throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                    "unknown signal kind: " + signalKind);
        };
        if (!ok) {
            throw new OpenWatchException(OpenWatchException.ErrorCode.INVALID_CONFIG,
                    "signal '" + signalKind + "' is incompatible with question kind " + question.kind());
        }
        Map<String, FilterOptions> filters = opts != null ? Map.of(question.id(), opts) : Map.of();
        return new FilterEngine(List.of(question), filters);
    }

    private void recordEvents(List<StreamEvent> emitted) {
        for (StreamEvent ev : emitted) {
            events.addLast(ev);
            while (events.size() > MAX_TIMELINE_EVENTS) {
                events.removeFirst();
            }
        }
    }

    /**
     * Process one {@link Protocol.FrameResult} and return any newly emitted semantic events.
     */
    public List<StreamEvent> processFrame(Protocol.FrameResult frame) {
        return processFrame(frame, "span-03");
    }

    /**
     * Process one {@link Protocol.FrameResult} with an explicit source tag and return newly emitted events.
     */
    public List<StreamEvent> processFrame(Protocol.FrameResult frame, String source) {
        String src = source != null ? source : "span-03";
        List<StreamEvent> emitted = new ArrayList<>();
        for (Protocol.Answer ans : frame.answers()) {
            emitted.addAll(processAnswer(frame.t(), ans, src));
        }
        recordEvents(emitted);
        return emitted;
    }

    /**
     * Process a single {@link Protocol.Answer} at video timestamp {@code t}.
     */
    public List<StreamEvent> processAnswer(double t, Protocol.Answer ans) {
        return processAnswer(t, ans, "span-03");
    }

    /**
     * Process a single {@link Protocol.Answer} at video timestamp {@code t} with an explicit source tag.
     */
    public List<StreamEvent> processAnswer(double t, Protocol.Answer ans, String source) {
        SignalMachine machine = machines.get(ans.question());
        if (machine == null) {
            return List.of();
        }
        String src = source != null ? source : "span-03";
        return machine.answer(t, ans, src);
    }

    /**
     * Feed a normalized {@link SpecObservation} directly through the registered filter machine
     * for {@code questionId} (used for spec features such as hysteresis {@code probs}, moment
     * {@code onset}/{@code where}, or unthrottled event emission).
     */
    public List<StreamEvent> processSpecObservation(String questionId, SpecObservation obs, boolean applyThrottle) {
        SignalMachine machine = machines.get(questionId);
        if (machine == null) {
            return List.of();
        }
        List<StreamEvent> emitted = machine.observe(obs, applyThrottle);
        recordEvents(emitted);
        return emitted;
    }

    /**
     * Apply the throttle gate for a moment question at timestamp {@code t}.
     */
    public boolean admitEvent(String questionId, double t) {
        SignalMachine machine = machines.get(questionId);
        return machine == null || machine.admit(t);
    }

    /**
     * Return the canonical final-state snapshot map for {@code questionId} matching {@code spec/signals/*.json}.
     */
    public Map<String, Object> finalState(String questionId) {
        SignalMachine machine = machines.get(questionId);
        Map<String, Object> out = new LinkedHashMap<>();
        if (machine != null) machine.snapshot(out);
        return out;
    }

    /**
     * Convenience helper: parse a {@link Protocol.FrameResult} JSON string and return emitted events as JSON.
     */
    public String processResultJson(String frameResultJson) {
        List<StreamEvent> emitted = processFrame(Protocol.FrameResult.fromJson(frameResultJson));
        return eventsToJson(emitted);
    }

    /**
     * Close all active states when a stream finishes.
     */
    public List<StreamEvent> finish(String reason) {
        List<StreamEvent> emitted = new ArrayList<>();
        for (String name : order) {
            emitted.addAll(machines.get(name).finish(reason));
        }
        recordEvents(emitted);
        return emitted;
    }

    public String finishJson(String reason) {
        return eventsToJson(finish(reason));
    }

    /**
     * Current filtered value per question ({@code stream.values}).
     */
    public Map<String, Object> values() {
        Map<String, Object> out = new LinkedHashMap<>();
        for (String name : order) {
            out.put(name, machines.get(name).value());
        }
        return out;
    }

    /**
     * Current filtered values serialized as JSON.
     */
    public String valuesJson() {
        return Json.stringify(values());
    }

    /**
     * Snapshot of all recorded events in timeline order (bounded at {@value #MAX_TIMELINE_EVENTS}).
     */
    public List<StreamEvent> events() {
        return new ArrayList<>(events);
    }

    /**
     * All recorded events serialized as a JSON array.
     */
    public String eventsJson() {
        return eventsToJson(events());
    }

    /**
     * Render a human- and LLM-readable timeline summary ({@code stream.timeline.to_text()}).
     */
    public String timelineText() {
        StringBuilder sb = new StringBuilder();
        boolean first = true;
        for (StreamEvent ev : events) {
            if (!first) sb.append('\n');
            first = false;
            switch (ev.type()) {
                case STATE_STARTED -> sb.append(String.format(
                        Locale.US, "%6.1fs  START  %s=%s (conf=%.2f)",
                        ev.t(), ev.name(), Json.stringify(ev.value()), ev.conf()
                ));
                case STATE_ENDED -> sb.append(String.format(
                        Locale.US, "%6.1fs  END    %s (%.1fs, %s)",
                        ev.t(), ev.name(), ev.duration(), ev.reason()
                ));
                case EVENT_FIRED -> sb.append(String.format(
                        Locale.US, "%6.1fs  FIRED  %s (conf=%.2f)",
                        ev.t(), ev.name(), ev.conf()
                ));
                case COUNT_CHANGED -> {
                    String prev = ev.previous() == null ? "none" : formatCount(ev.previous());
                    sb.append(String.format(
                            Locale.US, "%6.1fs  COUNT  %s: %s -> %s",
                            ev.t(), ev.name(), prev, formatCount(ev.value())
                    ));
                }
            }
        }
        return sb.toString();
    }

    private static String formatCount(Object v) {
        if (v instanceof Number n) {
            double d = n.doubleValue();
            if (d == Math.rint(d) && Math.abs(d) < 1e15) {
                return Long.toString((long) d);
            }
            return Double.toString(d);
        }
        return String.valueOf(v);
    }

    private static String eventsToJson(List<StreamEvent> list) {
        List<Map<String, Object>> maps = new ArrayList<>(list.size());
        for (StreamEvent ev : list) {
            maps.add(ev.toMap());
        }
        return Json.stringify(maps);
    }
}
