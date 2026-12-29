package openwatch

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"testing"
)

func TestWatchQuestions(t *testing.T) {
	opts := []string{"red", "green"}
	qs := []Question{
		YesNo("Anyone?"), Count("How many?").WithID("people"),
		Choice("Color?", opts...), Points("Lights?").WithID("q1"),
		Boxes("Cars?").WithHeatmap(), Moment("Did it stop?").WithID("q3"),
	}
	opts[0] = "blue"
	cfg := wireQuestions(t, qs)
	want := NewStreamConfig(
		Question{ID: "q2", Text: "Anyone?", Kind: KindYesNo()},
		Question{ID: "people", Text: "How many?", Kind: KindCount()},
		Question{ID: "q4", Text: "Color?", Kind: KindChoice("red", "green")},
		Question{ID: "q1", Text: "Lights?", Kind: KindPoints(false)},
		Question{ID: "q5", Text: "Cars?", Kind: KindBoxes(true)},
		Question{ID: "q3", Text: "Did it stop?", Kind: KindMoment()},
	)
	if !reflect.DeepEqual(cfg, want.Questions) || qs[0].ID != "" || qs[2].ID != "" || qs[4].ID != "" {
		t.Fatalf("unexpected config: %+v, input: %+v", cfg, qs)
	}
	if !Points("Lights?").WithHeatmap().Kind.Heatmap || Boxes("Cars?").Kind.Heatmap {
		t.Fatal("incorrect heatmap defaults or opt-in")
	}
	cfg = wireQuestions(t, []string{"Open?", "Closed?"})
	if !reflect.DeepEqual(cfg, []Question{YesNo("Open?").WithID("q1"), YesNo("Closed?").WithID("q2")}) {
		t.Fatalf("string questions: %+v", cfg)
	}
}

func TestWatchInvalidQuestions(t *testing.T) {
	c, err := NewClient("test", "http://localhost")
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range []any{
		nil, 42, "   ", []Question{}, Count(""), YesNo("?").WithID(" "),
		[]Question{Points("?").WithID("a"), Boxes("?").WithID("a")},
		Choice("?", "a"), Choice("?", "a", " "), Choice("?", "a", "a"),
		NewStreamConfig(YesNo("Explicit configs still require IDs")),
	} {
		err := c.Watch(context.Background(), "unused.mp4", input, func(*FrameResult) error { return nil })
		if !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("Watch(%+v): %v", input, err)
		}
	}
}

// Inspect watch shorthand after serialization through the actual client.
func wireQuestions(t *testing.T, input any) []Question {
	t.Helper()
	filename := t.TempDir() + "/clip.mp4"
	if err := os.WriteFile(filename, []byte("clip"), 0600); err != nil {
		t.Fatal(err)
	}
	response := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		response <- r.URL.Query().Get("questions")
		_, _ = w.Write([]byte(`{"type":"ended"}`))
	}))
	defer server.Close()
	c, err := NewClient("test", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.Watch(context.Background(), filename, input, func(*FrameResult) error { return nil }); err != nil {
		t.Fatal(err)
	}
	var output []Question
	if err = json.Unmarshal([]byte(<-response), &output); err != nil {
		t.Fatal(err)
	}
	return output
}
