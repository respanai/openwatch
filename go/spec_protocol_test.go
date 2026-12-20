package openwatch_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	openwatch "github.com/respanai/openwatch/go"
)

// TestSpecProtocolAutoDiscovery discovers every spec/protocol/*.json file and runs
// its conformance suite, failing if any new spec file is unhandled.
func TestSpecProtocolAutoDiscovery(t *testing.T) {
	specDir := filepath.Join("..", "spec", "protocol")
	entries, err := os.ReadDir(specDir)
	if err != nil {
		t.Fatalf("read %s: %v", specDir, err)
	}

	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".json" {
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)
	if len(files) < 6 {
		t.Fatalf("expected at least 6 spec/protocol/*.json files, found %d: %v", len(files), files)
	}

	handlers := map[string]func(t *testing.T, raw []byte){
		"vp9.json":           runSpecVP9,
		"replay_buffer.json": runSpecReplayBuffer,
		"image_resend.json":  runSpecImageResend,
		"close_codes.json":   runSpecCloseCodes,
		"http_errors.json":   runSpecHTTPErrors,
		"questions.json":     runSpecQuestions,
		"state_machine.json": runSpecStateMachine,
	}

	for _, name := range files {
		name := name
		handler, ok := handlers[name]
		if !ok {
			t.Fatalf("unhandled spec/protocol file %q: add a conformance test handler", name)
		}
		t.Run(name, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(specDir, name))
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			handler(t, raw)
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
		FramingCases []struct {
			TMS         uint64 `json:"t_ms"`
			Description string `json:"description"`
			Seq         uint64 `json:"seq"`
			VP9Hex      string `json:"vp9_hex"`
			WireHex     string `json:"wire_hex"`
		} `json:"framing_cases"`
		InvalidWireCases []struct {
			Description string `json:"description"`
			WireHex     string `json:"wire_hex"`
		} `json:"invalid_wire_cases"`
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

	for _, tc := range spec.FramingCases {
		tc := tc
		t.Run("frame/"+tc.Description, func(t *testing.T) {
			vp9, err := hex.DecodeString(tc.VP9Hex)
			if err != nil {
				t.Fatalf("decode vp9_hex: %v", err)
			}
			wantWire, err := hex.DecodeString(tc.WireHex)
			if err != nil {
				t.Fatalf("decode wire_hex: %v", err)
			}
			encoded, err := openwatch.EncodeV2FrameAt(tc.Seq, vp9, tc.TMS)
			if err != nil {
				t.Fatalf("EncodeV2Frame: %v", err)
			}
			if !bytes.Equal(encoded, wantWire) {
				t.Fatalf("encoded = %x, want %x", encoded, wantWire)
			}
			decoded, err := openwatch.DecodeV2Frame(wantWire)
			if err != nil {
				t.Fatalf("DecodeV2Frame: %v", err)
			}
			gotSeq, gotVP9 := decoded.Seq, decoded.VP9
			if decoded.TMS != tc.TMS {
				t.Errorf("timestamp = %d, want %d", decoded.TMS, tc.TMS)
			}
			if gotSeq != tc.Seq {
				t.Errorf("seq = %d, want %d", gotSeq, tc.Seq)
			}
			if !bytes.Equal(gotVP9, vp9) {
				t.Errorf("vp9 = %x, want %x", gotVP9, vp9)
			}
		})
	}

	for _, tc := range spec.InvalidWireCases {
		tc := tc
		t.Run("invalid_wire/"+tc.Description, func(t *testing.T) {
			wire, err := hex.DecodeString(tc.WireHex)
			if err != nil {
				t.Fatalf("decode wire_hex: %v", err)
			}
			if decoded, err := openwatch.DecodeV2Frame(wire); err == nil {
				t.Fatalf("expected error, got seq=%d vp9=%x", decoded.Seq, decoded.VP9)
			}
		})
	}

	t.Run("synthetic_helpers", func(t *testing.T) {
		kf := SyntheticVP9Keyframe(640, 480, []byte{0xaa, 0xbb})
		info, err := openwatch.ParseVP9Header(kf)
		if err != nil {
			t.Fatalf("parse synthetic keyframe: %v", err)
		}
		if !info.IsKeyframe || info.Profile != 0 || info.Width == nil || *info.Width != 640 || info.Height == nil || *info.Height != 480 {
			t.Fatalf("unexpected synthetic keyframe info: %+v", info)
		}
		delta := SyntheticVP9Delta([]byte{0xde, 0xad})
		dInfo, err := openwatch.ParseVP9Header(delta)
		if err != nil {
			t.Fatalf("parse synthetic delta: %v", err)
		}
		if dInfo.IsKeyframe {
			t.Fatalf("expected delta frame, got keyframe")
		}
	})
}

func runSpecReplayBuffer(t *testing.T, raw []byte) {
	var spec struct {
		Cases []struct {
			Description string `json:"description"`
			MaxBytes    int    `json:"max_bytes"`
			MaxFrames   int    `json:"max_frames"`
			Steps       []struct {
				Op              string   `json:"op"`
				Seq             uint64   `json:"seq"`
				ExpectError     bool     `json:"expect_error"`
				ExpectSeq       *uint64  `json:"expect_seq"`
				ExpectSeqs      []uint64 `json:"expect_seqs"`
				ExpectClientAck *uint64  `json:"expect_client_ack"`
			} `json:"steps"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal replay_buffer.json: %v", err)
	}

	kf := SyntheticVP9Keyframe(640, 360, []byte{1, 2, 3})
	delta := SyntheticVP9Delta([]byte{4, 5})

	extractSeqs := func(frames []openwatch.BufferedFrame) []uint64 {
		out := make([]uint64, len(frames))
		for i, f := range frames {
			out[i] = f.Seq
		}
		return out
	}

	for _, tc := range spec.Cases {
		tc := tc
		t.Run(tc.Description, func(t *testing.T) {
			buf := openwatch.NewReplayBuffer(tc.MaxBytes, tc.MaxFrames)
			for i, step := range tc.Steps {
				switch step.Op {
				case "push_keyframe":
					seq, err := buf.Push(kf)
					if step.ExpectError {
						if err == nil {
							t.Fatalf("step %d: expected error pushing keyframe", i)
						}
						continue
					}
					if err != nil {
						t.Fatalf("step %d: push_keyframe failed: %v", i, err)
					}
					if step.ExpectSeq != nil && seq != *step.ExpectSeq {
						t.Fatalf("step %d: seq = %d, want %d", i, seq, *step.ExpectSeq)
					}
				case "push_delta":
					seq, err := buf.Push(delta)
					if step.ExpectError {
						if err == nil {
							t.Fatalf("step %d: expected error pushing delta", i)
						}
						continue
					}
					if err != nil {
						t.Fatalf("step %d: push_delta failed: %v", i, err)
					}
					if step.ExpectSeq != nil && seq != *step.ExpectSeq {
						t.Fatalf("step %d: seq = %d, want %d", i, seq, *step.ExpectSeq)
					}
				case "apply_server_ack":
					buf.ApplyServerAck(step.Seq)
					got := extractSeqs(buf.FramesFrom(0))
					want := step.ExpectSeqs
					if want == nil {
						want = []uint64{}
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("step %d: after apply_server_ack(%d), buffered seqs = %v, want %v", i, step.Seq, got, want)
					}
				case "resume":
					frames, err := buf.Resume(step.Seq)
					if step.ExpectError {
						if !errors.Is(err, openwatch.ErrTransport) {
							t.Fatalf("step %d: expected replay gap, got %v", i, err)
						}
					} else if err != nil || !reflect.DeepEqual(extractSeqs(frames), step.ExpectSeqs) {
						t.Fatalf("step %d: resume(%d) = %v, %v, want %v", i, step.Seq, extractSeqs(frames), err, step.ExpectSeqs)
					}
				case "frames_from":
					got := extractSeqs(buf.FramesFrom(step.Seq))
					want := step.ExpectSeqs
					if want == nil {
						want = []uint64{}
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("step %d: frames_from(%d) = %v, want %v", i, step.Seq, got, want)
					}
				case "record_result":
					buf.RecordResultReceived(step.Seq)
					if step.ExpectClientAck != nil && buf.ClientAck() != *step.ExpectClientAck {
						t.Fatalf("step %d: client_ack = %d, want %d", i, buf.ClientAck(), *step.ExpectClientAck)
					}
				default:
					t.Fatalf("step %d: unknown op %q", i, step.Op)
				}
			}
		})
	}
}

func runSpecCloseCodes(t *testing.T, raw []byte) {
	var spec struct {
		Cases []struct {
			Code      int    `json:"code"`
			Action    string `json:"action"`
			Retryable bool   `json:"retryable"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal close_codes.json: %v", err)
	}

	if len(spec.Cases) == 0 {
		t.Fatal("missing close code cases")
	}
	for _, tc := range spec.Cases {
		got := openwatch.ClassifyCloseCode(tc.Code)
		if string(got) != tc.Action {
			t.Errorf("ClassifyCloseCode(%d) = %q, want %q", tc.Code, got, tc.Action)
		}
		if got.Retryable() != tc.Retryable {
			t.Errorf("ClassifyCloseCode(%d).Retryable() = %v, want %v", tc.Code, got.Retryable(), tc.Retryable)
		}
	}
}

func runSpecHTTPErrors(t *testing.T, raw []byte) {
	var spec struct {
		Cases []struct {
			Status    int    `json:"status"`
			BodyCode  string `json:"body_code"`
			ErrorType string `json:"error_type"`
			Retryable bool   `json:"retryable"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal http_errors.json: %v", err)
	}
	if len(spec.Cases) == 0 {
		t.Fatal("empty HTTP error spec")
	}
	for _, tc := range spec.Cases {
		tc := tc
		t.Run(fmt.Sprintf("%d_%s", tc.Status, tc.BodyCode), func(t *testing.T) {
			body := fmt.Sprintf(`{"error":%q,"message":"test error"}`, tc.BodyCode)
			apiErr := openwatch.ParseHTTPError(tc.Status, body)
			if string(apiErr.Type) != tc.ErrorType {
				t.Errorf("ParseHTTPError(%d, %q).Type = %q, want %q", tc.Status, tc.BodyCode, apiErr.Type, tc.ErrorType)
			}
			if apiErr.Retryable() != tc.Retryable {
				t.Errorf("ParseHTTPError(%d, %q).Retryable() = %v, want %v", tc.Status, tc.BodyCode, apiErr.Retryable(), tc.Retryable)
			}
			if openwatch.IsHTTPRetryStatus(tc.Status) != tc.Retryable {
				t.Errorf("IsHTTPRetryStatus(%d) = %v, want %v", tc.Status, openwatch.IsHTTPRetryStatus(tc.Status), tc.Retryable)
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

func runSpecStateMachine(t *testing.T, raw []byte) {
	var spec struct {
		States    []string `json:"states"`
		TimeoutsS struct {
			HTTPRequest        int `json:"http_request"`
			WSConnect          int `json:"ws_connect"`
			EndDrain           int `json:"end_drain"`
			AckInterval        int `json:"ack_interval"`
			DefaultHoldSeconds int `json:"default_hold_seconds"`
		} `json:"timeouts_s"`
		Limits struct {
			MaxResultQueue   int `json:"max_result_queue"`
			MaxEventQueue    int `json:"max_event_queue"`
			MaxOutboundQueue int `json:"max_outbound_queue"`
			AckEveryResults  int `json:"ack_every_results"`
		} `json:"limits"`
		HTTPRetryStatuses []int `json:"http_retry_statuses"`
		Transitions       []struct {
			From  string `json:"from"`
			Event string `json:"event"`
			To    string `json:"to"`
		} `json:"transitions"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal state_machine.json: %v", err)
	}

	gotStates := make([]string, len(openwatch.AllStreamStates))
	for i, s := range openwatch.AllStreamStates {
		gotStates[i] = string(s)
	}
	if !reflect.DeepEqual(gotStates, spec.States) {
		t.Errorf("AllStreamStates = %v, want %v", gotStates, spec.States)
	}

	if openwatch.DefaultHTTPRequestTimeout != time.Duration(spec.TimeoutsS.HTTPRequest)*time.Second {
		t.Errorf("DefaultHTTPRequestTimeout = %v, want %ds", openwatch.DefaultHTTPRequestTimeout, spec.TimeoutsS.HTTPRequest)
	}
	if openwatch.DefaultWSConnectTimeout != time.Duration(spec.TimeoutsS.WSConnect)*time.Second {
		t.Errorf("DefaultWSConnectTimeout = %v, want %ds", openwatch.DefaultWSConnectTimeout, spec.TimeoutsS.WSConnect)
	}
	if openwatch.DefaultEndDrainTimeout != time.Duration(spec.TimeoutsS.EndDrain)*time.Second {
		t.Errorf("DefaultEndDrainTimeout = %v, want %ds", openwatch.DefaultEndDrainTimeout, spec.TimeoutsS.EndDrain)
	}
	if openwatch.DefaultAckInterval != time.Duration(spec.TimeoutsS.AckInterval)*time.Second {
		t.Errorf("DefaultAckInterval = %v, want %ds", openwatch.DefaultAckInterval, spec.TimeoutsS.AckInterval)
	}
	if int(openwatch.DefaultHoldSeconds) != spec.TimeoutsS.DefaultHoldSeconds {
		t.Errorf("DefaultHoldSeconds = %d, want %d", openwatch.DefaultHoldSeconds, spec.TimeoutsS.DefaultHoldSeconds)
	}

	if openwatch.MaxResultQueueSize != spec.Limits.MaxResultQueue {
		t.Errorf("MaxResultQueueSize = %d, want %d", openwatch.MaxResultQueueSize, spec.Limits.MaxResultQueue)
	}
	if openwatch.MaxEventQueueSize != spec.Limits.MaxEventQueue {
		t.Errorf("MaxEventQueueSize = %d, want %d", openwatch.MaxEventQueueSize, spec.Limits.MaxEventQueue)
	}
	if openwatch.AckEveryResults != spec.Limits.AckEveryResults {
		t.Errorf("AckEveryResults = %d, want %d", openwatch.AckEveryResults, spec.Limits.AckEveryResults)
	}
	if openwatch.MaxOutboundQueueSize != spec.Limits.MaxOutboundQueue {
		t.Errorf("MaxOutboundQueueSize = %d, want %d", openwatch.MaxOutboundQueueSize, spec.Limits.MaxOutboundQueue)
	}

	var retryable []int
	for status := 100; status < 600; status++ {
		if openwatch.IsHTTPRetryStatus(status) {
			retryable = append(retryable, status)
		}
	}
	if !reflect.DeepEqual(retryable, spec.HTTPRetryStatuses) {
		t.Errorf("retryable HTTP statuses = %v, want %v", retryable, spec.HTTPRetryStatuses)
	}

	for _, tr := range spec.Transitions {
		got, ok := openwatch.ValidStateTransition(openwatch.StreamState(tr.From), tr.Event)
		if !ok || string(got) != tr.To {
			t.Errorf("ValidStateTransition(%q, %q) = (%q, %v), want (%q, true)", tr.From, tr.Event, got, ok, tr.To)
		}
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

func runSpecImageResend(t *testing.T, raw []byte) {
	var spec struct {
		Limits struct {
			MaxImages int `json:"max_images"`
			MaxBytes  int `json:"max_bytes"`
		} `json:"limits"`
		Cases []struct {
			Description string `json:"description"`
			MaxImages   *int   `json:"max_images"`
			MaxBytes    *int   `json:"max_bytes"`
			Steps       []struct {
				Op              string   `json:"op"`
				Size            int      `json:"size"`
				ClientSeq       uint64   `json:"client_seq"`
				ExpectDelivered bool     `json:"expect_delivered"`
				ExpectImageBase *uint64  `json:"expect_image_base"`
				ExpectResend    []uint64 `json:"expect_resend"`
			} `json:"steps"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatalf("unmarshal image_resend.json: %v", err)
	}
	if spec.Limits.MaxImages != openwatch.MaxResendImages || spec.Limits.MaxBytes != openwatch.MaxResendBytes {
		t.Fatalf("limits %+v differ from the SDK's (%d, %d)", spec.Limits, openwatch.MaxResendImages, openwatch.MaxResendBytes)
	}
	for _, tc := range spec.Cases {
		tc := tc
		t.Run(tc.Description, func(t *testing.T) {
			maxImages, maxBytes := spec.Limits.MaxImages, spec.Limits.MaxBytes
			if tc.MaxImages != nil {
				maxImages = *tc.MaxImages
			}
			if tc.MaxBytes != nil {
				maxBytes = *tc.MaxBytes
			}
			images := openwatch.NewImageResend(maxImages, maxBytes)
			for i, step := range tc.Steps {
				switch step.Op {
				case "send":
					// Each image's first byte is its index, so a resend names what it carries.
					images.RecordSent(bytes.Repeat([]byte{byte(images.Sent())}, step.Size))
				case "result":
					if got := images.Answer(step.ClientSeq); got != step.ExpectDelivered {
						t.Fatalf("step %d: delivered %v, want %v", i, got, step.ExpectDelivered)
					}
				case "reattach":
					base := images.ImageBase()
					if (base == nil) != (step.ExpectImageBase == nil) || (base != nil && *base != *step.ExpectImageBase) {
						t.Fatalf("step %d: image_base %v, want %v", i, base, step.ExpectImageBase)
					}
					resend := []uint64{}
					for _, image := range images.Unanswered() {
						resend = append(resend, uint64(image[0]))
					}
					if !reflect.DeepEqual(resend, append([]uint64{}, step.ExpectResend...)) {
						t.Fatalf("step %d: resend %v, want %v", i, resend, step.ExpectResend)
					}
				default:
					t.Fatalf("step %d: unknown op %q", i, step.Op)
				}
			}
		})
	}
}
