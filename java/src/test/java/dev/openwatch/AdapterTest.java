package dev.openwatch;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AdapterTest {
    @Test
    void typedAnswersAndMetadataRoundTripWithoutLosingPrecision() {
        var heatmap = new Protocol.Heatmap(2, 1, new byte[]{0, -1});
        var frame = new Protocol.FrameResult(42, 0.25, List.of(
                Protocol.Answer.yesNo("visible", true, 1),
                Protocol.Answer.count("animals", 2, .7),
                Protocol.Answer.moment("arrival", false, .9),
                Protocol.Answer.choice("species", "deer", .8),
                Protocol.Answer.points("heads", List.of(new Protocol.Point(.1, .5, .8)), 1, heatmap),
                Protocol.Answer.boxes("regions", List.of(new Protocol.Rect(.2, .1, .7, .8, .5)), 1, null)),
                null, 42.25, 9007199254740993L);
        var decoded = Protocol.FrameResult.fromJson(frame.toJson());
        assertEquals(frame.toMap(), decoded.toMap());
        assertEquals(frame.clientSeq(), decoded.clientSeq());
        assertArrayEquals(heatmap.cells(), decoded.answers().get(4).heatmap().cells());
        for (var answer : decoded.answers()) {
            assertEquals(answer.toMap(), Protocol.Answer.fromMap(answer.toMap()).toMap());
        }
    }

    @Test
    void jsonFiltersDeliverOpenWatchEvents() {
        var engine = new FilterEngine("""
                [{"id":"entered","type":"moment","text":"Did someone enter?"}]
                """, """
                {"entered":{"throttle":2}}
                """);
        var answer = Protocol.Answer.moment("entered", true, .95);
        var event = assertInstanceOf(FilterEngine.StreamEvent.EventFired.class,
                engine.processAnswer(1.0, answer, "camera").get(0));
        assertEquals("camera", event.source());
        assertEquals("event_fired", event.toMap().get("type"));
        assertTrue(engine.processAnswer(1.5, answer).isEmpty());
        assertEquals("[" + event.toJson() + "]", engine.eventsJson());
    }

    @Test
    void filterEngineTimelineIsBoundedAt10000Events() {
        List<Protocol.Question> qs = List.of(Protocol.Question.moment("ping", "ping?"));
        FilterEngine engine = new FilterEngine(qs, Map.of());
        for (int i = 0; i < 10_050; i++) {
            engine.processFrame(new Protocol.FrameResult(
                    i, i * 0.1,
                    List.of(Protocol.Answer.moment("ping", true, 0.9)),
                    null, 1.0
            ));
        }
        assertEquals(FilterEngine.MAX_TIMELINE_EVENTS, engine.events().size());
        assertEquals(5.0, engine.events().get(0).t(), 1e-6);
        assertTrue(engine.eventsJson().startsWith("["));
    }

    @Test
    void processAnswerRecordsEachEventOnce() {
        List<Protocol.Question> qs = List.of(Protocol.Question.moment("ping", "ping?"));
        Protocol.Answer fired = Protocol.Answer.moment("ping", true, 0.9);

        FilterEngine single = new FilterEngine(qs, Map.of());
        assertEquals(1, single.processAnswer(1.0, fired).size());
        assertEquals(1, single.events().size());

        FilterEngine frame = new FilterEngine(qs, Map.of());
        frame.processFrame(new Protocol.FrameResult(0, 1.0, List.of(fired), null, 1.0));
        assertEquals(1, frame.events().size());
    }

    @Test
    void throttlesMomentDeliveryAndRetainsConfidentLocations() {
        FilterEngine engine = new FilterEngine(List.of(
                Protocol.Question.moment("door", "door?"),
                Protocol.Question.points("tip", "tip?"),
                Protocol.Question.boxes("box", "box?")),
                Map.of("door", new FilterEngine.FilterOptions().throttle(2),
                       "tip", new FilterEngine.FilterOptions().minConf(0.5)));
        var fired = Protocol.Answer.moment("door", true, 1);
        assertEquals(1, engine.processAnswer(0, fired).size());
        assertTrue(engine.processAnswer(1, fired).isEmpty());
        assertEquals(1, engine.processAnswer(2, fired).size());
        assertEquals(2, engine.events().size());

        var tip = new Protocol.Point(0.1, 0.2, 0.8);
        var box = new Protocol.Rect(0.1, 0.2, 0.3, 0.4, 0.9);
        engine.processAnswer(3, Protocol.Answer.points("tip", List.of(tip), 1, null));
        engine.processAnswer(3, Protocol.Answer.boxes("box", List.of(box), 1, null));
        engine.processAnswer(4, Protocol.Answer.points("tip", List.of(), 0.3, null));
        assertEquals(List.of(tip.toMap()), engine.values().get("tip"));
        assertEquals(List.of(box.toMap()), engine.values().get("box"));
        engine.processAnswer(5, Protocol.Answer.points("tip", List.of(), 0.5, null));
        assertEquals(List.of(), engine.values().get("tip"));
    }
}
