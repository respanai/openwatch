package openwatch_test

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"testing"

	openwatch "github.com/respanai/openwatch/go"
)

const signalTolerance = 1e-6

type signalSpecFile struct {
	Cases []signalSpecCase `json:"cases"`
}

type signalSpecCase struct {
	Description  string           `json:"description"`
	Signal       string           `json:"signal"`
	Watch        signalSpecWatch  `json:"watch"`
	Options      json.RawMessage  `json:"options"`
	Defaults     map[string]any   `json:"defaults"`
	Observations []map[string]any `json:"observations"`
	Finish       []string         `json:"finish"`
	Gate         bool             `json:"gate"`
	Raises       bool             `json:"raises"`
	Expected     *struct {
		Events json.RawMessage `json:"events"`
		Final  json.RawMessage `json:"final"`
	} `json:"expected"`
}

type signalSpecWatch struct {
	Type    string   `json:"type"`
	Text    string   `json:"text"`
	Name    string   `json:"name"`
	Options []string `json:"options"`
}

func parseSpecOptions(raw json.RawMessage) (openwatch.FilterOptions, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return openwatch.FilterOptions{}, nil
	}
	var opts openwatch.FilterOptions
	if err := json.Unmarshal(raw, &opts); err != nil {
		return openwatch.FilterOptions{}, err
	}
	return opts, nil
}

func parseSpecWhere(v any) *openwatch.WhereLoc {
	m, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	var w openwatch.WhereLoc
	if ptRaw, ok := m["point"].([]any); ok && len(ptRaw) == 2 {
		x, ok0 := asFloat64(ptRaw[0])
		y, ok1 := asFloat64(ptRaw[1])
		if ok0 && ok1 {
			p := [2]float64{x, y}
			w.Point = &p
		}
	}
	if boxRaw, ok := m["box"].([]any); ok && len(boxRaw) == 4 {
		x0, ok0 := asFloat64(boxRaw[0])
		y0, ok1 := asFloat64(boxRaw[1])
		x1, ok2 := asFloat64(boxRaw[2])
		y1, ok3 := asFloat64(boxRaw[3])
		if ok0 && ok1 && ok2 && ok3 {
			b := [4]float64{x0, y0, x1, y1}
			w.Box = &b
		}
	}
	return &w
}

func asFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func parseSpecObs(defaults, raw map[string]any) openwatch.SpecObservation {
	merged := make(map[string]any, len(defaults)+len(raw))
	for k, v := range defaults {
		merged[k] = v
	}
	for k, v := range raw {
		merged[k] = v
	}

	obs := openwatch.SpecObservation{
		Source: "span-03-v14",
		Value:  merged["value"],
	}
	if t, ok := asFloat64(merged["t"]); ok {
		obs.T = t
	}
	if src, ok := merged["source"].(string); ok && src != "" {
		obs.Source = src
	}
	if c, ok := asFloat64(merged["conf"]); ok {
		obs.Conf = &c
	}
	if pm, ok := merged["probs"].(map[string]any); ok {
		obs.Probs = make(map[string]float64, len(pm))
		for k, v := range pm {
			if f, ok := asFloat64(v); ok {
				obs.Probs[k] = f
			}
		}
	}
	if b, ok := merged["fired"].(bool); ok {
		obs.Fired = &b
	}
	if o, ok := asFloat64(merged["onset"]); ok {
		obs.Onset = &o
	}
	if w, exists := merged["where"]; exists && w != nil {
		obs.Where = parseSpecWhere(w)
	}
	return obs
}

// runSignalCase executes every spec/signals/*.json case through the v2 FilterEngine
// (QuestionFromWatch -> NewFilterEngineForSignal -> ProcessObservation -> AdmitEvent -> Finish -> FinalState),
// with zero test-harness-only shortcuts.
func runSignalCase(tc signalSpecCase) (map[string]any, error) {
	opts, err := parseSpecOptions(tc.Options)
	if err != nil {
		return nil, err
	}
	q, err := openwatch.QuestionFromWatch(tc.Watch.Type, tc.Watch.Name, tc.Watch.Text, tc.Watch.Options)
	if err != nil {
		return nil, err
	}
	engine, err := openwatch.NewFilterEngineForSignal(q, tc.Signal, opts)
	if err != nil {
		return nil, err
	}

	events := make([]openwatch.StreamEvent, 0)
	for _, raw := range tc.Observations {
		emitted := engine.ProcessObservation(q.ID, parseSpecObs(tc.Defaults, raw), false)
		events = append(events, emitted...)
	}
	if tc.Gate {
		filtered := make([]openwatch.StreamEvent, 0, len(events))
		for _, ev := range events {
			if ev.Type == openwatch.EventFired && !engine.AdmitEvent(q.ID, ev.T) {
				continue
			}
			filtered = append(filtered, ev)
		}
		events = filtered
	}
	for _, reason := range tc.Finish {
		if reason == "" {
			reason = "session_ended"
		}
		events = append(events, engine.Finish(reason)...)
	}

	finalState, err := engine.FinalState(q.ID)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"events": events,
		"final":  finalState,
	}, nil
}

func sameJSONValue(actual, expected any) bool {
	if actual == nil && expected == nil {
		return true
	}
	if actual == nil || expected == nil {
		return false
	}
	if af, okA := asFloat64(actual); okA {
		if bf, okB := asFloat64(expected); okB {
			return math.Abs(af-bf) <= signalTolerance
		}
		return false
	}
	switch a := actual.(type) {
	case bool:
		b, ok := expected.(bool)
		return ok && a == b
	case string:
		b, ok := expected.(string)
		return ok && a == b
	case []any:
		b, ok := expected.([]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for i := range a {
			if !sameJSONValue(a[i], b[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		b, ok := expected.(map[string]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for k, bv := range b {
			av, exists := a[k]
			if !exists || !sameJSONValue(av, bv) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func normalizeViaJSON(v any) (any, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func TestSpecSignalsConformance(t *testing.T) {
	specDir := filepath.Join("..", "spec", "signals")
	entries, err := os.ReadDir(specDir)
	if err != nil {
		t.Fatalf("read %s: %v", specDir, err)
	}
	var paths []string
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".json" {
			paths = append(paths, filepath.Join(specDir, entry.Name()))
		}
	}
	sort.Strings(paths)
	if len(paths) == 0 {
		t.Fatalf("no spec/signals/*.json files found in %s", specDir)
	}

	total := 0
	for _, path := range paths {
		stem := filepath.Base(path)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var sf signalSpecFile
		if err := json.Unmarshal(raw, &sf); err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		for _, tc := range sf.Cases {
			total++
			tc := tc
			t.Run(fmt.Sprintf("%s/%s", stem, tc.Description), func(t *testing.T) {
				if tc.Raises {
					res, err := runSignalCase(tc)
					if err == nil {
						t.Fatalf("expected error, got %+v", res)
					}
					return
				}
				actualRaw, err := runSignalCase(tc)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				actualNorm, err := normalizeViaJSON(actualRaw)
				if err != nil {
					t.Fatalf("normalize actual: %v", err)
				}
				actualMap := actualNorm.(map[string]any)

				var expEvents any
				if err := json.Unmarshal(tc.Expected.Events, &expEvents); err != nil {
					t.Fatalf("parse expected events: %v", err)
				}
				if !sameJSONValue(actualMap["events"], expEvents) {
					aJSON, _ := json.Marshal(actualMap["events"])
					t.Fatalf("events mismatch:\n  actual:   %s\n  expected: %s", string(aJSON), string(tc.Expected.Events))
				}

				if len(tc.Expected.Final) > 0 {
					var expFinal any
					if err := json.Unmarshal(tc.Expected.Final, &expFinal); err != nil {
						t.Fatalf("parse expected final: %v", err)
					}
					if !sameJSONValue(actualMap["final"], expFinal) {
						aJSON, _ := json.Marshal(actualMap["final"])
						t.Fatalf("final mismatch:\n  actual:   %s\n  expected: %s", string(aJSON), string(tc.Expected.Final))
					}
				}
			})
		}
	}

	if total != 50 {
		t.Fatalf("expected 50 shared signal spec cases, ran %d", total)
	}
}

// TestFilterEngineV2AnswerDecodingPath exercises the full v2 wire JSON decoding ->
// ParseServerMsg -> ValidateAnswerKind -> FilterEngine.ProcessFrame path for all 6 kinds.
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
	msg, err := openwatch.ParseServerMsg([]byte(wire))
	if err != nil {
		t.Fatalf("ParseServerMsg: %v", err)
	}
	for _, ans := range msg.Answers {
		if err := engine.ValidateAnswerKind(ans); err != nil {
			t.Fatalf("ValidateAnswerKind(%s): %v", ans.Question, err)
		}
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

func TestRoundHalfToEven(t *testing.T) {
	for x, want := range map[float64]float64{
		0.5: 0, 1.5: 2, 2.5: 2, -2.5: -2, -0.3: 0,
		1.4999999999999: 1, 2.5000000000001: 3, // close to a tie is not a tie
	} {
		if got := openwatch.RoundHalfToEven(x); got != want || math.Signbit(got) != math.Signbit(want) {
			t.Errorf("RoundHalfToEven(%v) = %v, want %v", x, got, want)
		}
	}
}
