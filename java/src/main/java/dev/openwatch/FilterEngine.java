package dev.openwatch;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static dev.openwatch.OpenWatchException.call;

/** OpenWatch filters and events backed by Respan's signal engine. */
public final class FilterEngine {
    public static final int MAX_TIMELINE_EVENTS = ai.respan.span03.FilterEngine.MAX_TIMELINE_EVENTS;

    public static final class FilterOptions {
        private final ai.respan.span03.FilterEngine.FilterOptions delegate;

        private FilterOptions(ai.respan.span03.FilterEngine.FilterOptions delegate) { this.delegate = delegate; }
        public FilterOptions() { this(new ai.respan.span03.FilterEngine.FilterOptions()); }
        public static FilterOptions defaults() { return new FilterOptions(); }

        public FilterOptions debounce(double scalar) { delegate.debounce(scalar); return this; }
        public FilterOptions debounce(double on, double off) { delegate.debounce(on, off); return this; }
        public FilterOptions hysteresis(double upper, double lower) { delegate.hysteresis(upper, lower); return this; }
        public FilterOptions throttle(double throttle) { delegate.throttle(throttle); return this; }
        public FilterOptions timeout(double timeout) { delegate.timeout(timeout); return this; }
        public FilterOptions window(double window) { delegate.window(window); return this; }
        public FilterOptions deadband(double deadband) { delegate.deadband(deadband); return this; }
        public FilterOptions integer(boolean integer) { delegate.integer(integer); return this; }
        public FilterOptions minConf(double minConf) { delegate.minConf(minConf); return this; }
        public Double debounceOn() { return delegate.debounceOn(); }
        public Double debounceOff() { return delegate.debounceOff(); }
        public boolean hasHysteresis() { return delegate.hasHysteresis(); }
        public Double hysteresisUpper() { return delegate.hysteresisUpper(); }
        public Double hysteresisLower() { return delegate.hysteresisLower(); }
        public Double throttle() { return delegate.throttle(); }
        public Double timeout() { return delegate.timeout(); }
        public Double window() { return delegate.window(); }
        public Double deadband() { return delegate.deadband(); }
        public Boolean integer() { return delegate.integer(); }
        public Double minConf() { return delegate.minConf(); }

        public static FilterOptions fromMap(Map<String, Object> map) {
            return call(() -> new FilterOptions(ai.respan.span03.FilterEngine.FilterOptions.fromMap(map)));
        }

        public static Map<String, FilterOptions> parseFilterMapJson(String filtersJson) {
            var options = call(() -> ai.respan.span03.FilterEngine.FilterOptions.parseFilterMapJson(filtersJson));
            Map<String, FilterOptions> out = new LinkedHashMap<>();
            options.forEach((key, value) -> out.put(key, new FilterOptions(value)));
            return out;
        }
    }

    static Map<String, ai.respan.span03.FilterEngine.FilterOptions> unwrap(Map<String, FilterOptions> filters) {
        if (filters == null) return null;
        Map<String, ai.respan.span03.FilterEngine.FilterOptions> out = new LinkedHashMap<>();
        filters.forEach((key, value) -> out.put(key, value == null ? null : value.delegate));
        return out;
    }

    public record WhereLoc(double[] point, double[] boxCoords) {
        public Map<String, Object> toMap() { return unwrap().toMap(); }

        public static WhereLoc fromMap(Map<String, Object> map) {
            return call(() -> wrap(ai.respan.span03.FilterEngine.WhereLoc.fromMap(map)));
        }

        private ai.respan.span03.FilterEngine.WhereLoc unwrap() { return new ai.respan.span03.FilterEngine.WhereLoc(point, boxCoords); }

        private static WhereLoc wrap(ai.respan.span03.FilterEngine.WhereLoc loc) {
            return loc == null ? null : new WhereLoc(loc.point(), loc.boxCoords());
        }
    }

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

        record StateStarted(
                String id, String name, String source, double t, Double confirmedT,
                Object value, Object previous, Double conf
        ) implements StreamEvent {
            public StateStarted {
                source = source != null ? source : "";
            }

            @Override public EventType type() { return EventType.STATE_STARTED; }
            @Override public Map<String, Object> toMap() { return call(() -> unwrap(this).toMap()); }
        }

        record StateEnded(
                String id, String name, String source, double t, Double startT, Double duration,
                Object value, Double peakConf, String reason
        ) implements StreamEvent {
            public StateEnded {
                source = source != null ? source : "";
            }

            @Override public EventType type() { return EventType.STATE_ENDED; }
            @Override public Map<String, Object> toMap() { return call(() -> unwrap(this).toMap()); }
        }

        record EventFired(
                String name, String source, double t, Double conf, WhereLoc whereLoc
        ) implements StreamEvent {
            public EventFired {
                source = source != null ? source : "";
            }

            @Override public EventType type() { return EventType.EVENT_FIRED; }
            @Override public Map<String, Object> toMap() { return call(() -> unwrap(this).toMap()); }
        }

        record CountChanged(
                String name, String source, double t, Double value, Double previous
        ) implements StreamEvent {
            public CountChanged {
                source = source != null ? source : "";
            }

            @Override public EventType type() { return EventType.COUNT_CHANGED; }
            @Override public Map<String, Object> toMap() { return call(() -> unwrap(this).toMap()); }
        }

        Map<String, Object> toMap();
        default String toJson() { return call(() -> unwrap(this).toJson()); }
    }

    static StreamEvent wrap(ai.respan.span03.FilterEngine.StreamEvent event) {
        return switch (event.type()) {
            case STATE_STARTED -> {
                var e = (ai.respan.span03.FilterEngine.StreamEvent.StateStarted) event;
                yield new StreamEvent.StateStarted(e.id(), e.name(), e.source(), e.t(), e.confirmedT(), e.value(), e.previous(), e.conf());
            }
            case STATE_ENDED -> {
                var e = (ai.respan.span03.FilterEngine.StreamEvent.StateEnded) event;
                yield new StreamEvent.StateEnded(e.id(), e.name(), e.source(), e.t(), e.startT(), e.duration(), e.value(), e.peakConf(), e.reason());
            }
            case EVENT_FIRED -> {
                var e = (ai.respan.span03.FilterEngine.StreamEvent.EventFired) event;
                yield new StreamEvent.EventFired(e.name(), e.source(), e.t(), e.conf(), WhereLoc.wrap(e.whereLoc()));
            }
            case COUNT_CHANGED -> {
                var e = (ai.respan.span03.FilterEngine.StreamEvent.CountChanged) event;
                yield new StreamEvent.CountChanged(e.name(), e.source(), e.t(), e.value(), e.previous());
            }
        };
    }

    private static ai.respan.span03.FilterEngine.StreamEvent unwrap(StreamEvent event) {
        return switch (event.type()) {
            case STATE_STARTED -> {
                var e = (StreamEvent.StateStarted) event;
                yield new ai.respan.span03.FilterEngine.StreamEvent.StateStarted(e.id(), e.name(), e.source(), e.t(), e.confirmedT(), e.value(), e.previous(), e.conf());
            }
            case STATE_ENDED -> {
                var e = (StreamEvent.StateEnded) event;
                yield new ai.respan.span03.FilterEngine.StreamEvent.StateEnded(e.id(), e.name(), e.source(), e.t(), e.startT(), e.duration(), e.value(), e.peakConf(), e.reason());
            }
            case EVENT_FIRED -> {
                var e = (StreamEvent.EventFired) event;
                yield new ai.respan.span03.FilterEngine.StreamEvent.EventFired(e.name(), e.source(), e.t(), e.conf(), e.whereLoc() == null ? null : e.whereLoc().unwrap());
            }
            case COUNT_CHANGED -> {
                var e = (StreamEvent.CountChanged) event;
                yield new ai.respan.span03.FilterEngine.StreamEvent.CountChanged(e.name(), e.source(), e.t(), e.value(), e.previous());
            }
        };
    }

    static List<StreamEvent> wrap(List<ai.respan.span03.FilterEngine.StreamEvent> events) {
        return events.stream().map(FilterEngine::wrap).toList();
    }

    private final ai.respan.span03.FilterEngine delegate;

    public FilterEngine(List<Protocol.Question> questions, Map<String, FilterOptions> filters) {
        delegate = call(() -> new ai.respan.span03.FilterEngine(Protocol.unwrapQuestions(questions), unwrap(filters)));
    }

    public FilterEngine(String questionsJson, String filtersJson) {
        delegate = call(() -> new ai.respan.span03.FilterEngine(questionsJson, filtersJson));
    }

    public List<StreamEvent> processFrame(Protocol.FrameResult frame) {
        return processFrame(frame, Protocol.DEFAULT_MODEL);
    }

    public List<StreamEvent> processFrame(Protocol.FrameResult frame, String source) {
        return call(() -> wrap(delegate.processFrame(frame == null ? null : frame.unwrap(), source)));
    }

    public List<StreamEvent> processAnswer(double t, Protocol.Answer ans) {
        return processAnswer(t, ans, Protocol.DEFAULT_MODEL);
    }

    public List<StreamEvent> processAnswer(double t, Protocol.Answer ans, String source) {
        return call(() -> wrap(delegate.processAnswer(t, Protocol.unwrap(ans), source)));
    }

    public List<StreamEvent> finish(String reason) { return call(() -> wrap(delegate.finish(reason))); }
    public Map<String, Object> values() { return call(delegate::values); }
    public String valuesJson() { return call(delegate::valuesJson); }
    public List<StreamEvent> events() { return call(() -> wrap(delegate.events())); }
    public String eventsJson() { return call(delegate::eventsJson); }
    public String timelineText() { return call(delegate::timelineText); }
}
