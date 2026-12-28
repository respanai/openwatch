package dev.openwatch;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static dev.openwatch.OpenWatchException.call;

/**
 * Span-03 v2 HTTP and WebSocket wire protocol models.
 */
public final class Protocol {
    public static final String DEFAULT_BASE_URL = ai.respan.span03.Protocol.DEFAULT_BASE_URL;
    public static final String DEFAULT_MODEL = ai.respan.span03.Protocol.DEFAULT_MODEL;
    public static final int DEFAULT_RES = ai.respan.span03.Protocol.DEFAULT_RES;
    public static final long DEFAULT_HOLD_SECONDS = ai.respan.span03.Protocol.DEFAULT_HOLD_SECONDS;
    public static final int MIN_CHOICE_OPTIONS = ai.respan.span03.Protocol.MIN_CHOICE_OPTIONS;
    public static final int MAX_CHOICE_OPTIONS = ai.respan.span03.Protocol.MAX_CHOICE_OPTIONS;

    private Protocol() {}

    /**
     * Supported Span-03 v2 question and answer kinds.
     */
    public enum Kind {
        YES_NO,
        COUNT,
        CHOICE,
        POINTS,
        BOXES,
        MOMENT
    }

    /**
     * Normalized {@code [0..1]} 2D point with confidence score.
     */
    public record Point(double x, double y, double score) {
        static Point wrap(ai.respan.span03.Protocol.Point v) {
            return new Point(v.x(), v.y(), v.score());
        }

        ai.respan.span03.Protocol.Point unwrap() {
            return new ai.respan.span03.Protocol.Point(x, y, score);
        }

        public Map<String, Object> toMap() { return call(() -> unwrap().toMap()); }

        public static Point fromMap(Map<String, Object> map) {
            return call(() -> wrap(ai.respan.span03.Protocol.Point.fromMap(map)));
        }
    }

    public record Rect(double x0, double y0, double x1, double y1, double score) {
        static Rect wrap(ai.respan.span03.Protocol.Rect v) {
            return new Rect(v.x0(), v.y0(), v.x1(), v.y1(), v.score());
        }

        ai.respan.span03.Protocol.Rect unwrap() {
            return new ai.respan.span03.Protocol.Rect(x0, y0, x1, y1, score);
        }

        public Map<String, Object> toMap() { return call(() -> unwrap().toMap()); }

        public static Rect fromMap(Map<String, Object> map) {
            return call(() -> wrap(ai.respan.span03.Protocol.Rect.fromMap(map)));
        }
    }

    public record Heatmap(int w, int h, byte[] cells) {
        public Heatmap {
            cells = cells != null ? cells.clone() : new byte[0];
        }

        @Override
        public byte[] cells() {
            return cells.clone();
        }

        static Heatmap wrap(ai.respan.span03.Protocol.Heatmap v) {
            return new Heatmap(v.w(), v.h(), v.cells());
        }

        ai.respan.span03.Protocol.Heatmap unwrap() {
            return new ai.respan.span03.Protocol.Heatmap(w, h, cells);
        }

        public Map<String, Object> toMap() { return call(() -> unwrap().toMap()); }

        public static Heatmap fromMap(Map<String, Object> map) {
            return call(() -> wrap(ai.respan.span03.Protocol.Heatmap.fromMap(map)));
        }
    }

    public record CreateStreamResponse(String id, String wsUrl, String token, double holdSeconds) {
        @Override
        public String toString() {
            return "CreateStreamResponse[id=" + id + ", holdSeconds=" + holdSeconds + "]";
        }

        static CreateStreamResponse wrap(ai.respan.span03.Protocol.CreateStreamResponse v) {
            return new CreateStreamResponse(v.id(), v.wsUrl(), v.token(), v.holdSeconds());
        }

        public static CreateStreamResponse fromJson(String json) {
            return call(() -> wrap(ai.respan.span03.Protocol.CreateStreamResponse.fromJson(json)));
        }

        public static CreateStreamResponse fromMap(Map<String, Object> map) {
            return call(() -> wrap(ai.respan.span03.Protocol.CreateStreamResponse.fromMap(map)));
        }
    }

    public record StreamStatus(
            String id,
            String status,
            Long lastSeqIn,
            Long lastResultOut,
            Double delayMs,
            Double elapsedS
    ) {
        static StreamStatus wrap(ai.respan.span03.Protocol.StreamStatus v) {
            return new StreamStatus(v.id(), v.status(), v.lastSeqIn(), v.lastResultOut(), v.delayMs(), v.elapsedS());
        }

        public static StreamStatus fromJson(String json) {
            return call(() -> wrap(ai.respan.span03.Protocol.StreamStatus.fromJson(json)));
        }

        public static StreamStatus fromMap(Map<String, Object> map) {
            return call(() -> wrap(ai.respan.span03.Protocol.StreamStatus.fromMap(map)));
        }
    }

    /**
     * One received frame result exposed to callers.
     */
    public record FrameResult(
            long seq,
            double t,
            List<Answer> answers,
            String error,
            double latencyMs,
            Long clientSeq
    ) {
        public FrameResult(long seq, double t, List<Answer> answers, String error, double latencyMs) {
            this(seq, t, answers, error, latencyMs, null);
        }

        public FrameResult {
            answers = answers == null ? List.of() : List.copyOf(answers);
        }

        static FrameResult wrap(ai.respan.span03.Protocol.FrameResult v) {
            return new FrameResult(v.seq(), v.t(), v.answers().stream().map(Protocol::wrap).toList(), v.error(), v.latencyMs(), v.clientSeq());
        }

        ai.respan.span03.Protocol.FrameResult unwrap() {
            return new ai.respan.span03.Protocol.FrameResult(seq, t, answers.stream().map(Protocol::unwrap).toList(), error, latencyMs, clientSeq);
        }

        public Map<String, Object> toMap() { return call(() -> unwrap().toMap()); }
        public String toJson() { return call(() -> unwrap().toJson()); }

        public static FrameResult fromJson(String json) {
            return call(() -> wrap(ai.respan.span03.Protocol.FrameResult.fromJson(json)));
        }

        public static FrameResult fromMap(Map<String, Object> map) {
            return call(() -> wrap(ai.respan.span03.Protocol.FrameResult.fromMap(map)));
        }
    }

    public static final class Question {
        private final ai.respan.span03.Protocol.Question delegate;

        private Question(ai.respan.span03.Protocol.Question delegate) { this.delegate = delegate; }

        public static Question yesNo(String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.yesNo(text)));
        }

        public static Question yesNo(String id, String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.yesNo(id, text)));
        }

        public static Question count(String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.count(text)));
        }

        public static Question count(String id, String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.count(id, text)));
        }

        public static Question choice(String text, List<String> options) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.choice(text, options)));
        }

        public static Question choice(String id, String text, List<String> options) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.choice(id, text, options)));
        }

        public static Question choice(String id, String text, String... options) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.choice(id, text, options)));
        }

        public static Question points(String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.points(text)));
        }

        public static Question points(String text, boolean heatmap) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.points(text, heatmap)));
        }

        public static Question points(String id, String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.points(id, text)));
        }

        public static Question points(String id, String text, boolean heatmap) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.points(id, text, heatmap)));
        }

        public static Question boxes(String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.boxes(text)));
        }

        public static Question boxes(String text, boolean heatmap) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.boxes(text, heatmap)));
        }

        public static Question boxes(String id, String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.boxes(id, text)));
        }

        public static Question boxes(String id, String text, boolean heatmap) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.boxes(id, text, heatmap)));
        }

        public static Question moment(String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.moment(text)));
        }

        public static Question moment(String id, String text) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.moment(id, text)));
        }

        public static Question fromMap(Map<String, Object> map) {
            return call(() -> new Question(ai.respan.span03.Protocol.Question.fromMap(map)));
        }

        public static List<Question> listFromJson(String questionsJson) {
            return call(() -> ai.respan.span03.Protocol.Question.listFromJson(questionsJson)
                    .stream().map(Question::new).toList());
        }

        public String id() { return delegate.id(); }
        public String text() { return delegate.text(); }
        public Kind kind() { return Kind.valueOf(delegate.kind().name()); }
        public List<String> options() { return delegate.options(); }
        public boolean heatmap() { return delegate.heatmap(); }
        public void validate() { OpenWatchException.run(delegate::validate); }
        public Map<String, Object> toMap() { return call(delegate::toMap); }
    }

    static List<ai.respan.span03.Protocol.Question> unwrapQuestions(List<Question> questions) {
        return questions == null ? null : questions.stream().map(q -> q == null ? null : q.delegate).toList();
    }

    public static final class StreamConfig {
        final ai.respan.span03.Protocol.StreamConfig delegate;

        private StreamConfig(ai.respan.span03.Protocol.StreamConfig delegate) {
            this.delegate = delegate;
        }

        public StreamConfig(
                String model,
                int res,
                List<Question> questions,
                Map<String, Integer> answersPerS,
                Map<String, Object> metadata
        ) {
            this(call(() -> new ai.respan.span03.Protocol.StreamConfig(model, res, unwrapQuestions(questions), answersPerS, metadata)));
        }

        public static StreamConfig of(List<Question> questions) {
            return call(() -> new StreamConfig(ai.respan.span03.Protocol.StreamConfig.of(unwrapQuestions(questions))));
        }

        public static StreamConfig of(Question... questions) {
            return of(questions == null ? List.of() : Arrays.asList(questions));
        }

        public StreamConfig withModel(String model) {
            return call(() -> new StreamConfig(delegate.withModel(model)));
        }

        public StreamConfig withRes(int res) {
            return call(() -> new StreamConfig(delegate.withRes(res)));
        }

        /** @hidden */
        public StreamConfig withAnswersPerS(Map<String, Integer> answersPerS) {
            return call(() -> new StreamConfig(delegate.withAnswersPerS(answersPerS)));
        }

        public StreamConfig withMetadata(Map<String, Object> metadata) {
            return call(() -> new StreamConfig(delegate.withMetadata(metadata)));
        }

        public static StreamConfig fromJson(String json) {
            return call(() -> new StreamConfig(ai.respan.span03.Protocol.StreamConfig.fromJson(json)));
        }

        public static StreamConfig fromMap(Map<String, Object> map) {
            return call(() -> new StreamConfig(ai.respan.span03.Protocol.StreamConfig.fromMap(map)));
        }

        public String model() { return delegate.model(); }
        public int res() { return delegate.res(); }
        public List<Question> questions() { return delegate.questions().stream().map(Question::new).toList(); }
        /** @hidden */
        public Map<String, Integer> answersPerS() { return delegate.answersPerS(); }
        public Map<String, Object> metadata() { return delegate.metadata(); }
        public void validate() { OpenWatchException.run(delegate::validate); }
        public Map<String, Object> toMap() { return call(delegate::toMap); }
        public String toJson() { return call(delegate::toJson); }
    }

    /**
     * One question's answer on a single frame.
     */
    public sealed interface Answer {
        String question();
        Kind kind();
        Object value();
        double confidence();
        Heatmap heatmap();

        record YesNo(String question, Boolean value, double confidence, Heatmap heatmap) implements Answer {
            public YesNo {
                Objects.requireNonNull(question, "question");
                Objects.requireNonNull(value, "value");
            }

            @Override public Kind kind() { return Kind.YES_NO; }
        }

        record Choice(String question, String value, double confidence, Heatmap heatmap) implements Answer {
            public Choice {
                Objects.requireNonNull(question, "question");
                Objects.requireNonNull(value, "value");
            }

            @Override public Kind kind() { return Kind.CHOICE; }
        }

        record Count(String question, Double value, double confidence, Heatmap heatmap) implements Answer {
            public Count {
                Objects.requireNonNull(question, "question");
                Objects.requireNonNull(value, "value");
            }

            @Override public Kind kind() { return Kind.COUNT; }
        }

        record Moment(String question, Boolean value, double confidence, Heatmap heatmap) implements Answer {
            public Moment {
                Objects.requireNonNull(question, "question");
                Objects.requireNonNull(value, "value");
            }

            @Override public Kind kind() { return Kind.MOMENT; }
        }

        record Points(String question, List<Point> value, double confidence, Heatmap heatmap) implements Answer {
            public Points {
                Objects.requireNonNull(question, "question");
                value = List.copyOf(value);
            }

            @Override public Kind kind() { return Kind.POINTS; }
        }

        record Boxes(String question, List<Rect> value, double confidence, Heatmap heatmap) implements Answer {
            public Boxes {
                Objects.requireNonNull(question, "question");
                value = List.copyOf(value);
            }

            @Override public Kind kind() { return Kind.BOXES; }
        }

        public static Answer yesNo(String question, boolean value, double confidence) {
            return new YesNo(question, value, confidence, null);
        }

        public static Answer count(String question, double value, double confidence) {
            return new Count(question, value, confidence, null);
        }

        public static Answer choice(String question, String value, double confidence) {
            return new Choice(question, value, confidence, null);
        }

        public static Answer points(String question, List<Point> points, double confidence, Heatmap heatmap) {
            return new Points(question, points == null ? List.of() : points, confidence, heatmap);
        }

        public static Answer boxes(String question, List<Rect> boxes, double confidence, Heatmap heatmap) {
            return new Boxes(question, boxes == null ? List.of() : boxes, confidence, heatmap);
        }

        public static Answer moment(String question, boolean fired, double confidence) {
            return new Moment(question, fired, confidence, null);
        }

        default Map<String, Object> toMap() { return call(() -> unwrap(this).toMap()); }

        public static Answer fromMap(Map<String, Object> map) {
            return call(() -> wrap(ai.respan.span03.Protocol.Answer.fromMap(map)));
        }
    }

    static Answer wrap(ai.respan.span03.Protocol.Answer a) {
        if (a == null) return null;
        var heatmap = a.heatmap() == null ? null : Heatmap.wrap(a.heatmap());
        return switch (a.kind()) {
            case YES_NO -> new Answer.YesNo(a.question(),
                    ((ai.respan.span03.Protocol.Answer.YesNo) a).value(), a.confidence(), heatmap);
            case CHOICE -> new Answer.Choice(a.question(),
                    ((ai.respan.span03.Protocol.Answer.Choice) a).value(), a.confidence(), heatmap);
            case COUNT -> new Answer.Count(a.question(),
                    ((ai.respan.span03.Protocol.Answer.Count) a).value(), a.confidence(), heatmap);
            case MOMENT -> new Answer.Moment(a.question(),
                    ((ai.respan.span03.Protocol.Answer.Moment) a).value(), a.confidence(), heatmap);
            case POINTS -> new Answer.Points(a.question(),
                    ((ai.respan.span03.Protocol.Answer.Points) a).value().stream().map(Point::wrap).toList(), a.confidence(), heatmap);
            case BOXES -> new Answer.Boxes(a.question(),
                    ((ai.respan.span03.Protocol.Answer.Boxes) a).value().stream().map(Rect::wrap).toList(), a.confidence(), heatmap);
        };
    }

    static ai.respan.span03.Protocol.Answer unwrap(Answer a) {
        if (a == null) return null;
        var heatmap = a.heatmap() == null ? null : a.heatmap().unwrap();
        return switch (a.kind()) {
            case YES_NO -> new ai.respan.span03.Protocol.Answer.YesNo(a.question(),
                    ((Answer.YesNo) a).value(), a.confidence(), heatmap);
            case CHOICE -> new ai.respan.span03.Protocol.Answer.Choice(a.question(),
                    ((Answer.Choice) a).value(), a.confidence(), heatmap);
            case COUNT -> new ai.respan.span03.Protocol.Answer.Count(a.question(),
                    ((Answer.Count) a).value(), a.confidence(), heatmap);
            case MOMENT -> new ai.respan.span03.Protocol.Answer.Moment(a.question(),
                    ((Answer.Moment) a).value(), a.confidence(), heatmap);
            case POINTS -> new ai.respan.span03.Protocol.Answer.Points(a.question(),
                    ((Answer.Points) a).value().stream().map(Point::unwrap).toList(), a.confidence(), heatmap);
            case BOXES -> new ai.respan.span03.Protocol.Answer.Boxes(a.question(),
                    ((Answer.Boxes) a).value().stream().map(Rect::unwrap).toList(), a.confidence(), heatmap);
        };
    }
}
