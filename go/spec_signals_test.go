package openwatch_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/respanai/openwatch/go"
)

func TestFilterEngineV2AnswerDecodingPath(t *testing.T) {
	questions := []openwatch.Question{
		{ID: "door", Text: "is the door open?", Kind: openwatch.KindYesNo()},
		{ID: "light", Text: "traffic light?", Kind: openwatch.KindChoice("red", "green")},
		{ID: "people", Text: "how many?", Kind: openwatch.KindCount()},
		{ID: "fall", Text: "did someone fall?", Kind: openwatch.KindMoment()},
		{ID: "hand", Text: "where is the hand?", Kind: openwatch.KindPoints(false)},
		{ID: "car", Text: "where is the car?", Kind: openwatch.KindBoxes(false)},
	}
	engine, err := openwatch.NewFilterEngine(questions, map[string]openwatch.FilterOptions{
		"door":  {Debounce: openwatch.DebounceScalar(0.0)},
		"light": {Debounce: openwatch.DebounceScalar(0.0)},
	})
	if err != nil {
		t.Fatalf("NewFilterEngine: %v", err)
	}

	wire := `{
		"type": "result",
		"seq": 2,
		"latency_ms": 5.2,
		"answers": [
			{"question": "door", "value": {"yes_no": true}, "confidence": 0.95},
			{"question": "light", "value": {"choice": "green"}, "confidence": 0.9},
			{"question": "people", "value": {"count": 4}, "confidence": 0.88},
			{"question": "fall", "value": {"moment": true}, "confidence": 0.93},
			{"question": "hand", "value": {"points": [{"x": 0.25, "y": 0.75, "score": 0.9}]}, "confidence": 0.9},
			{"question": "car", "value": {"boxes": [{"x0": 0.1, "y0": 0.2, "x1": 0.3, "y1": 0.4, "score": 0.85}]}, "confidence": 0.85}
		]
	}`
	var msg openwatch.FrameResult
	if err := json.Unmarshal([]byte(wire), &msg); err != nil {
		t.Fatal(err)
	}
	emitted := engine.ProcessFrame(&openwatch.FrameResult{
		Seq:       msg.Seq,
		T:         0.4,
		Answers:   msg.Answers,
		LatencyMS: msg.LatencyMS,
	})
	if len(emitted) != 4 {
		t.Fatalf("expected 4 emitted events (door start, light start, people count, fall fired), got %d: %+v", len(emitted), emitted)
	}
	vals := engine.Values()
	if vals["door"] != true || vals["light"] != "green" || vals["people"] != float64(4) || vals["fall"] != 0.4 {
		t.Fatalf("unexpected Values(): %+v", vals)
	}
}

func TestFiniteCountMedian(t *testing.T) {
	f, err := openwatch.NewFilterEngine([]openwatch.Question{{ID: "n", Text: "people?", Kind: openwatch.KindCount()}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range []float64{1e308, 1.5e308} {
		f.ProcessFrame(&openwatch.FrameResult{T: float64(i), Answers: []openwatch.Answer{{Question: "n", Value: openwatch.ValueCount(v), Confidence: 1}}})
	}
	if got := f.Values()["n"]; got != 1.25e308 {
		t.Fatalf("wrong median %v", got)
	}
}

func TestEventHistoryWrap(t *testing.T) {
	f, err := openwatch.NewFilterEngine([]openwatch.Question{{ID: "fall", Text: "fall?", Kind: openwatch.KindMoment()}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10003; i++ {
		f.ProcessFrame(&openwatch.FrameResult{T: float64(i), Answers: []openwatch.Answer{{Question: "fall", Value: openwatch.ValueMoment(true), Confidence: 1}}})
	}
	ev := f.Events()
	if len(ev) != 10000 || ev[0].T != 3 || ev[9999].T != 10002 {
		t.Fatalf("incorrect event order or limit")
	}
	if !strings.HasPrefix(strings.TrimSpace(f.TimelineText()), "3.0s") {
		t.Fatal("timeline is not chronological")
	}
}

func TestInvalidLocationConfig(t *testing.T) {
	for _, raw := range []string{`{"points":null}`, `{"boxes":{"heatmap":null}}`} {
		var k openwatch.Kind
		if err := json.Unmarshal([]byte(raw), &k); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, raw := range []string{`{"metadata":null}`, `{"res":null}`, `{"model":null}`, `{"Model":null}`, `{"Res":null}`, `{"Metadata":null}`, `{"re\u017f":null}`} {
		var cfg openwatch.StreamConfig
		if err := json.Unmarshal([]byte(raw), &cfg); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestOfflineQuestionValidation(t *testing.T) {
	for _, q := range []openwatch.Question{
		{ID: "q", Text: " ", Kind: openwatch.KindYesNo()},
		{ID: "q", Text: "pick?", Kind: openwatch.KindChoice()},
		{ID: "q", Text: "pick?", Kind: openwatch.KindChoice("a", "a")},
	} {
		if _, err := openwatch.NewFilterEngine([]openwatch.Question{q}, nil); !errors.Is(err, openwatch.ErrInvalidConfig) {
			t.Errorf("expected invalid config for %+v, got %v", q, err)
		}
	}
}
