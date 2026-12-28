package openwatch_test

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/respanai/openwatch/go"
)

// Private state-machine, queue and wire parser vectors run in Respan.
func TestProtocolPublicVectors(t *testing.T) {
	for name, run := range map[string]func(*testing.T, []byte){"vp9": runSpecVP9, "questions": runSpecQuestions} {
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join("..", "spec", "protocol", name+".json"))
			if err != nil {
				t.Fatal(err)
			}
			run(t, raw)
		})
	}
}

func runSpecVP9(t *testing.T, raw []byte) {
	var spec struct {
		ParseCases []struct {
			Description string  `json:"description"`
			Hex         string  `json:"hex"`
			OK          bool    `json:"ok"`
			Profile     uint8   `json:"profile"`
			IsKeyframe  bool    `json:"is_keyframe"`
			ShowFrame   bool    `json:"show_frame"`
			Width       *uint32 `json:"width"`
			Height      *uint32 `json:"height"`
		} `json:"parse_cases"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal vp9.json: %v", err)
	}

	for _, tc := range spec.ParseCases {
		tc := tc
		t.Run("parse/"+tc.Description, func(t *testing.T) {
			data, err := hex.DecodeString(tc.Hex)
			if err != nil {
				t.Fatalf("decode hex: %v", err)
			}
			info, err := openwatch.ParseVP9Header(data)
			if !tc.OK {
				if err == nil {
					t.Fatalf("expected error, got %+v", info)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if info.Profile != tc.Profile {
				t.Errorf("profile = %d, want %d", info.Profile, tc.Profile)
			}
			if info.IsKeyframe != tc.IsKeyframe {
				t.Errorf("is_keyframe = %v, want %v", info.IsKeyframe, tc.IsKeyframe)
			}
			if info.ShowFrame != tc.ShowFrame {
				t.Errorf("show_frame = %v, want %v", info.ShowFrame, tc.ShowFrame)
			}
			if !reflect.DeepEqual(info.Width, tc.Width) {
				t.Errorf("width = %v, want %v", info.Width, tc.Width)
			}
			if !reflect.DeepEqual(info.Height, tc.Height) {
				t.Errorf("height = %v, want %v", info.Height, tc.Height)
			}
			isKF, err := openwatch.IsVP9Keyframe(data)
			if err != nil || isKF != tc.IsKeyframe {
				t.Errorf("IsVP9Keyframe = (%v, %v), want (%v, nil)", isKF, err, tc.IsKeyframe)
			}
		})
	}

}

func runSpecQuestions(t *testing.T, raw []byte) {
	var spec struct {
		ValidCases []struct {
			Description string          `json:"description"`
			Question    json.RawMessage `json:"question"`
		} `json:"valid_cases"`
		InvalidCases []struct {
			Description string          `json:"description"`
			Question    json.RawMessage `json:"question"`
		} `json:"invalid_cases"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal questions.json: %v", err)
	}

	for _, tc := range spec.ValidCases {
		tc := tc
		t.Run("valid/"+tc.Description, func(t *testing.T) {
			var q openwatch.Question
			if err := json.Unmarshal(tc.Question, &q); err != nil {
				t.Fatalf("unmarshal valid question: %v", err)
			}
			if err := q.Validate(); err != nil {
				t.Fatalf("Validate() failed for valid question %+v: %v", q, err)
			}
			// Verify JSON round-trip.
			encoded, err := json.Marshal(q)
			if err != nil {
				t.Fatalf("marshal valid question: %v", err)
			}
			var decoded openwatch.Question
			if err := json.Unmarshal(encoded, &decoded); err != nil {
				t.Fatalf("re-unmarshal valid question: %v", err)
			}
			if !reflect.DeepEqual(decoded, q) {
				t.Fatalf("round-trip mismatch: got %+v, want %+v", decoded, q)
			}
		})
	}

	for _, tc := range spec.InvalidCases {
		tc := tc
		t.Run("invalid/"+tc.Description, func(t *testing.T) {
			var q openwatch.Question
			err := json.Unmarshal(tc.Question, &q)
			if err == nil {
				err = q.Validate()
			}
			if err == nil {
				t.Fatalf("expected error for invalid question %s, got nil (%+v)", string(tc.Question), q)
			}
		})
	}
}

func TestProtocolWireJSONRoundTrip(t *testing.T) {
	kinds := []struct {
		kind openwatch.Kind
		want string
	}{
		{openwatch.KindYesNo(), `"yes_no"`},
		{openwatch.KindCount(), `"count"`},
		{openwatch.KindChoice("red", "green"), `{"choice":["red","green"]}`},
		{openwatch.KindPoints(true), `{"points":{"heatmap":true}}`},
		{openwatch.KindBoxes(false), `{"boxes":{"heatmap":false}}`},
		{openwatch.KindMoment(), `"moment"`},
	}
	for _, tc := range kinds {
		b, err := json.Marshal(tc.kind)
		if err != nil {
			t.Fatalf("marshal kind %+v: %v", tc.kind, err)
		}
		if string(b) != tc.want {
			t.Fatalf("marshal kind = %s, want %s", string(b), tc.want)
		}
		var decoded openwatch.Kind
		if err := json.Unmarshal(b, &decoded); err != nil {
			t.Fatalf("unmarshal kind %s: %v", string(b), err)
		}
		if !reflect.DeepEqual(decoded, tc.kind) {
			t.Fatalf("round-trip kind = %+v, want %+v", decoded, tc.kind)
		}
	}

	hm := openwatch.Heatmap{W: 2, H: 2, Cells: []byte{1, 2, 3, 4}}
	hmBytes, err := json.Marshal(hm)
	if err != nil {
		t.Fatalf("marshal heatmap: %v", err)
	}
	if string(hmBytes) != `{"w":2,"h":2,"cells":"AQIDBA=="}` {
		t.Fatalf("heatmap json = %s", string(hmBytes))
	}
	empty, err := json.Marshal(openwatch.Heatmap{})
	if err != nil || string(empty) != `{"w":0,"h":0,"cells":""}` {
		t.Fatalf("empty heatmap = %s, %v", empty, err)
	}
	var decodedHM openwatch.Heatmap
	if err := json.Unmarshal([]byte(`{"w":1,"h":1,"cells":[1]}`), &decodedHM); err == nil {
		t.Fatal("expected a base64 string for cells")
	}
	if err := json.Unmarshal(hmBytes, &decodedHM); err != nil {
		t.Fatalf("unmarshal heatmap: %v", err)
	}
	if !reflect.DeepEqual(decodedHM, hm) {
		t.Fatalf("decoded heatmap = %+v, want %+v", decodedHM, hm)
	}

	values := []openwatch.Value{
		openwatch.ValueYesNo(true),
		openwatch.ValueCount(3.5),
		openwatch.ValueChoice("green"),
		openwatch.ValuePoints([]openwatch.Point{{X: 0.25, Y: 0.75, Score: 0.9}}),
		openwatch.ValueBoxes([]openwatch.Rect{{X0: 0.1, Y0: 0.2, X1: 0.3, Y1: 0.4, Score: 0.8}}),
		openwatch.ValueMoment(true),
	}
	for _, v := range values {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("marshal value %+v: %v", v, err)
		}
		var out openwatch.Value
		if err := json.Unmarshal(b, &out); err != nil {
			t.Fatalf("unmarshal value %s: %v", string(b), err)
		}
		if !reflect.DeepEqual(out, v) {
			t.Fatalf("round-trip value = %+v, want %+v", out, v)
		}
	}
}
