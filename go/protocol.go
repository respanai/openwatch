package openwatch

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const (
	// DefaultBaseURL is the default OpenWatch Span-03 v3 API gateway URL.
	DefaultBaseURL = "https://gateway.respan.ai"
	// DefaultModel is the default model name for Span-03 v3 streams.
	DefaultModel = "span-03"
	// DefaultFPS is the default stream frame rate.
	DefaultFPS uint8 = 5
	// DefaultRes is the default stream resolution.
	DefaultRes uint16 = 640
	// DefaultHoldSeconds is the default reconnect hold window in seconds.
	DefaultHoldSeconds uint64 = 60
	// MinChoiceOptions is the minimum number of options in a choice question.
	MinChoiceOptions = 2
	// MaxChoiceOptions is the maximum number of options in a choice question.
	MaxChoiceOptions = 32

	// Canonical Span-03 v3 timeouts and queue limits (spec/protocol/state_machine.json).
	DefaultHTTPRequestTimeout = 30 * time.Second
	DefaultWSConnectTimeout   = 15 * time.Second
	DefaultEndDrainTimeout    = 5 * time.Second
	DefaultAckInterval        = 1 * time.Second
	DefaultWSWriteTimeout     = 10 * time.Second
	DefaultWSPingInterval     = 15 * time.Second
	DefaultWSPongTimeout      = 30 * time.Second

	MaxResultQueueSize   = 1024
	MaxEventQueueSize    = 1024
	MaxOutboundQueueSize = 1024
)

// StreamState represents the explicit Span-03 v3 client connection state machine
// defined in spec/protocol/state_machine.json.
type StreamState string

const (
	StreamStateConnecting   StreamState = "connecting"
	StreamStateOpen         StreamState = "open"
	StreamStateReconnecting StreamState = "reconnecting"
	StreamStateClosing      StreamState = "closing"
	StreamStateClosed       StreamState = "closed"
	StreamStateFailed       StreamState = "failed"
)

// AllStreamStates lists all canonical states in spec/protocol/state_machine.json.
var AllStreamStates = []StreamState{
	StreamStateConnecting,
	StreamStateOpen,
	StreamStateReconnecting,
	StreamStateClosing,
	StreamStateClosed,
	StreamStateFailed,
}

// ValidStateTransition returns the canonical next StreamState for a (from, event) pair
// according to spec/protocol/state_machine.json.
func ValidStateTransition(from StreamState, event string) (StreamState, bool) {
	switch from {
	case StreamStateConnecting:
		switch event {
		case "ws_initial_ack":
			return StreamStateOpen, true
		case "http_or_ws_fatal":
			return StreamStateFailed, true
		}
	case StreamStateOpen:
		switch event {
		case "server_ended", "ws_close_1000":
			return StreamStateClosed, true
		case "ws_close_retryable":
			return StreamStateReconnecting, true
		case "ws_close_fatal", "malformed_server_message":
			return StreamStateFailed, true
		case "client_close":
			return StreamStateClosing, true
		}
	case StreamStateReconnecting:
		switch event {
		case "ws_reattach_ack":
			return StreamStateOpen, true
		case "ws_close_fatal", "hold_deadline_expired":
			return StreamStateFailed, true
		case "client_close":
			return StreamStateClosing, true
		}
	case StreamStateClosing:
		if event == "server_ended_or_timeout" {
			return StreamStateClosed, true
		}
	}
	return "", false
}

// KindType identifies the variant of a Span-03 v3 question Kind or answer Value.
type KindType string

const (
	KindTypeYesNo  KindType = "yes_no"
	KindTypeCount  KindType = "count"
	KindTypeChoice KindType = "choice"
	KindTypePoints KindType = "points"
	KindTypeBoxes  KindType = "boxes"
	KindTypeMoment KindType = "moment"
)

// Kind describes the answer shape requested for a Question.
// It marshals and unmarshals using Span-03 v3 externally-tagged JSON:
//   - "yes_no"
//   - "count"
//   - {"choice": ["opt1", "opt2"]}
//   - {"points": {"heatmap": false}}
//   - {"boxes": {"heatmap": false}}
//   - "moment"
type Kind struct {
	Type    KindType
	Choices []string
	Heatmap bool
}

// KindYesNo creates a yes_no question Kind.
func KindYesNo() Kind { return Kind{Type: KindTypeYesNo} }

// KindCount creates a count question Kind.
func KindCount() Kind { return Kind{Type: KindTypeCount} }

// KindChoice creates a choice question Kind with the given options.
func KindChoice(options ...string) Kind {
	opts := make([]string, len(options))
	copy(opts, options)
	return Kind{Type: KindTypeChoice, Choices: opts}
}

// KindPoints creates a points question Kind with optional heatmap output.
func KindPoints(heatmap bool) Kind { return Kind{Type: KindTypePoints, Heatmap: heatmap} }

// KindBoxes creates a boxes question Kind with optional heatmap output.
func KindBoxes(heatmap bool) Kind { return Kind{Type: KindTypeBoxes, Heatmap: heatmap} }

// KindMoment creates a moment question Kind.
func KindMoment() Kind { return Kind{Type: KindTypeMoment} }

// MarshalJSON encodes Kind in Span-03 v3 externally-tagged JSON format.
func (k Kind) MarshalJSON() ([]byte, error) {
	switch k.Type {
	case KindTypeYesNo:
		return json.Marshal("yes_no")
	case KindTypeCount:
		return json.Marshal("count")
	case KindTypeMoment:
		return json.Marshal("moment")
	case KindTypeChoice:
		choices := k.Choices
		if choices == nil {
			choices = []string{}
		}
		return json.Marshal(struct {
			Choice []string `json:"choice"`
		}{Choice: choices})
	case KindTypePoints:
		return json.Marshal(struct {
			Points struct {
				Heatmap bool `json:"heatmap"`
			} `json:"points"`
		}{
			Points: struct {
				Heatmap bool `json:"heatmap"`
			}{Heatmap: k.Heatmap},
		})
	case KindTypeBoxes:
		return json.Marshal(struct {
			Boxes struct {
				Heatmap bool `json:"heatmap"`
			} `json:"boxes"`
		}{
			Boxes: struct {
				Heatmap bool `json:"heatmap"`
			}{Heatmap: k.Heatmap},
		})
	default:
		return nil, fmt.Errorf("%w: unsupported question kind %q", ErrInvalidConfig, k.Type)
	}
}

// UnmarshalJSON decodes Kind from Span-03 v3 externally-tagged JSON format.
func (k *Kind) UnmarshalJSON(data []byte) error {
	var str string
	if err := json.Unmarshal(data, &str); err == nil {
		switch KindType(str) {
		case KindTypeYesNo:
			*k = KindYesNo()
			return nil
		case KindTypeCount:
			*k = KindCount()
			return nil
		case KindTypeMoment:
			*k = KindMoment()
			return nil
		case KindTypePoints:
			*k = KindPoints(false)
			return nil
		case KindTypeBoxes:
			*k = KindBoxes(false)
			return nil
		default:
			return fmt.Errorf("unknown question kind %q", str)
		}
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return fmt.Errorf("invalid question kind JSON: %w", err)
	}
	if len(obj) != 1 {
		return fmt.Errorf("question kind object must have exactly 1 key, got %d", len(obj))
	}
	for key, raw := range obj {
		switch KindType(key) {
		case KindTypeChoice:
			var opts []string
			if err := json.Unmarshal(raw, &opts); err != nil {
				return fmt.Errorf("invalid choice options: %w", err)
			}
			*k = Kind{Type: KindTypeChoice, Choices: opts}
			return nil
		case KindTypePoints:
			var cfg struct {
				Heatmap bool `json:"heatmap"`
			}
			if err := json.Unmarshal(raw, &cfg); err != nil {
				return fmt.Errorf("invalid points config: %w", err)
			}
			*k = KindPoints(cfg.Heatmap)
			return nil
		case KindTypeBoxes:
			var cfg struct {
				Heatmap bool `json:"heatmap"`
			}
			if err := json.Unmarshal(raw, &cfg); err != nil {
				return fmt.Errorf("invalid boxes config: %w", err)
			}
			*k = KindBoxes(cfg.Heatmap)
			return nil
		default:
			return fmt.Errorf("unknown question kind %q", key)
		}
	}
	return fmt.Errorf("empty question kind")
}

// Question represents one question declared in POST /v1/streams.
type Question struct {
	ID   string `json:"id"`
	Text string `json:"text"`
	Kind Kind   `json:"type"`
}

// Validate checks that the question has a non-empty ID, non-empty text, and valid Kind.
func (q Question) Validate() error {
	if strings.TrimSpace(q.ID) == "" {
		return fmt.Errorf("%w: question id must not be empty", ErrInvalidConfig)
	}
	if strings.TrimSpace(q.Text) == "" {
		return fmt.Errorf("%w: question %q text must not be empty", ErrInvalidConfig, q.ID)
	}
	switch q.Kind.Type {
	case KindTypeYesNo, KindTypeCount, KindTypePoints, KindTypeBoxes, KindTypeMoment:
	case KindTypeChoice:
		if len(q.Kind.Choices) < MinChoiceOptions || len(q.Kind.Choices) > MaxChoiceOptions {
			return fmt.Errorf("%w: choice question %q requires %d..%d non-empty options",
				ErrInvalidConfig, q.ID, MinChoiceOptions, MaxChoiceOptions)
		}
		seenOpts := make(map[string]struct{}, len(q.Kind.Choices))
		for _, opt := range q.Kind.Choices {
			if strings.TrimSpace(opt) == "" {
				return fmt.Errorf("%w: choice question %q requires non-empty options", ErrInvalidConfig, q.ID)
			}
			if _, dup := seenOpts[opt]; dup {
				return fmt.Errorf("%w: choice question %q contains duplicate option %q", ErrInvalidConfig, q.ID, opt)
			}
			seenOpts[opt] = struct{}{}
		}
	default:
		return fmt.Errorf("%w: question %q has invalid kind %q", ErrInvalidConfig, q.ID, q.Kind.Type)
	}
	return nil
}

// StreamConfig is the POST /v1/streams request payload.
type StreamConfig struct {
	Model       string           `json:"model"`
	FPS         uint8            `json:"-"`
	Res         uint16           `json:"res"`
	Questions   []Question       `json:"questions"`
	AnswersPerS map[string]uint8 `json:"answers_per_s,omitempty"`
	Metadata    map[string]any   `json:"metadata,omitempty"`
}

// NewStreamConfig returns a StreamConfig populated with Span-03 v3 defaults
// (model="span-03", fps=5, res=640).
func NewStreamConfig(questions ...Question) StreamConfig {
	return StreamConfig{
		Model:     DefaultModel,
		FPS:       DefaultFPS,
		Res:       DefaultRes,
		Questions: questions,
	}
}

// UnmarshalJSON decodes StreamConfig applying Span-03 defaults for omitted model/fps/res.
func (c *StreamConfig) UnmarshalJSON(data []byte) error {
	type alias StreamConfig
	aux := alias{
		Model: DefaultModel,
		FPS:   DefaultFPS,
		Res:   DefaultRes,
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*c = StreamConfig(aux)
	return nil
}

// Validate checks that the stream configuration is valid for POST /v1/streams.
func (c StreamConfig) Validate() error {
	if strings.TrimSpace(c.Model) == "" {
		return fmt.Errorf("%w: model must not be empty", ErrInvalidConfig)
	}
	for kind := range c.AnswersPerS {
		switch kind {
		case "yes_no", "count", "choice", "points", "boxes", "moment":
		default:
			return fmt.Errorf("%w: unknown question kind %q", ErrInvalidConfig, kind)
		}
	}
	if c.Res == 0 {
		return fmt.Errorf("%w: res must be > 0", ErrInvalidConfig)
	}
	if len(c.Questions) == 0 {
		return fmt.Errorf("%w: at least one question is required", ErrInvalidConfig)
	}
	seen := make(map[string]struct{}, len(c.Questions))
	for _, q := range c.Questions {
		if err := q.Validate(); err != nil {
			return err
		}
		if _, dup := seen[q.ID]; dup {
			return fmt.Errorf("%w: duplicate question id %q", ErrInvalidConfig, q.ID)
		}
		seen[q.ID] = struct{}{}
	}
	return nil
}

// CreateStreamResponse is the HTTP 201 response from POST /v1/streams.
type CreateStreamResponse struct {
	ID          string `json:"id"`
	WSURL       string `json:"ws_url"`
	Token       string `json:"token"`
	HoldSeconds uint64 `json:"hold_seconds"`
}

// UnmarshalJSON decodes CreateStreamResponse defaulting HoldSeconds to 60 if omitted.
func (r *CreateStreamResponse) UnmarshalJSON(data []byte) error {
	type alias CreateStreamResponse
	aux := alias{HoldSeconds: DefaultHoldSeconds}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	*r = CreateStreamResponse(aux)
	return nil
}

// StreamStatus is the response from GET /v1/streams/{id}.
type StreamStatus struct {
	ID            string   `json:"id"`
	Status        *string  `json:"status,omitempty"`
	LastSeqIn     *uint64  `json:"last_seq_in,omitempty"`
	LastResultOut *uint64  `json:"last_result_out,omitempty"`
	DelayMS       *float64 `json:"delay_ms,omitempty"`
	ElapsedS      *float64 `json:"elapsed_s,omitempty"`
}

// Point is a normalized [0..1] 2D point with a confidence score.
type Point struct {
	X     float32 `json:"x"`
	Y     float32 `json:"y"`
	Score float32 `json:"score"`
}

// Rect is a normalized [0..1] bounding box with a confidence score.
type Rect struct {
	X0    float32 `json:"x0"`
	Y0    float32 `json:"y0"`
	X1    float32 `json:"x1"`
	Y1    float32 `json:"y1"`
	Score float32 `json:"score"`
}

// Heatmap is a patch heatmap grid (W*H bytes, row-major, base64-encoded on the JSON wire).
type Heatmap struct {
	W     uint16
	H     uint16
	Cells []byte
}

// MarshalJSON encodes Heatmap with standard base64-encoded cells.
func (h Heatmap) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		W     uint16 `json:"w"`
		H     uint16 `json:"h"`
		Cells string `json:"cells"`
	}{
		W:     h.W,
		H:     h.H,
		Cells: base64.StdEncoding.EncodeToString(h.Cells),
	})
}

// UnmarshalJSON decodes Heatmap with standard base64-decoded cells.
func (h *Heatmap) UnmarshalJSON(data []byte) error {
	var raw struct {
		W     uint16 `json:"w"`
		H     uint16 `json:"h"`
		Cells string `json:"cells"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	cells, err := base64.StdEncoding.DecodeString(raw.Cells)
	if err != nil {
		return fmt.Errorf("invalid heatmap base64 cells: %w", err)
	}
	h.W = raw.W
	h.H = raw.H
	h.Cells = cells
	return nil
}

// Value is a tagged answer value matching Kind in Span-03 v3 JSON.
type Value struct {
	Type   KindType
	Bool   bool
	Count  float64
	Choice string
	Points []Point
	Boxes  []Rect
}

// ValueYesNo constructs a yes_no answer Value.
func ValueYesNo(v bool) Value { return Value{Type: KindTypeYesNo, Bool: v} }

// ValueCount constructs a count answer Value.
func ValueCount(v float64) Value { return Value{Type: KindTypeCount, Count: v} }

// ValueChoice constructs a choice answer Value.
func ValueChoice(v string) Value { return Value{Type: KindTypeChoice, Choice: v} }

// ValuePoints constructs a points answer Value.
func ValuePoints(pts []Point) Value { return Value{Type: KindTypePoints, Points: pts} }

// ValueBoxes constructs a boxes answer Value.
func ValueBoxes(rects []Rect) Value { return Value{Type: KindTypeBoxes, Boxes: rects} }

// ValueMoment constructs a moment answer Value.
func ValueMoment(fired bool) Value { return Value{Type: KindTypeMoment, Bool: fired} }

// MarshalJSON encodes Value in Span-03 v3 externally-tagged JSON format.
func (v Value) MarshalJSON() ([]byte, error) {
	switch v.Type {
	case KindTypeYesNo:
		return json.Marshal(struct {
			YesNo bool `json:"yes_no"`
		}{YesNo: v.Bool})
	case KindTypeCount:
		return json.Marshal(struct {
			Count float64 `json:"count"`
		}{Count: v.Count})
	case KindTypeChoice:
		return json.Marshal(struct {
			Choice string `json:"choice"`
		}{Choice: v.Choice})
	case KindTypePoints:
		pts := v.Points
		if pts == nil {
			pts = []Point{}
		}
		return json.Marshal(struct {
			Points []Point `json:"points"`
		}{Points: pts})
	case KindTypeBoxes:
		bxs := v.Boxes
		if bxs == nil {
			bxs = []Rect{}
		}
		return json.Marshal(struct {
			Boxes []Rect `json:"boxes"`
		}{Boxes: bxs})
	case KindTypeMoment:
		return json.Marshal(struct {
			Moment bool `json:"moment"`
		}{Moment: v.Bool})
	default:
		return nil, fmt.Errorf("unsupported answer value type %q", v.Type)
	}
}

// UnmarshalJSON decodes Value from Span-03 v3 externally-tagged JSON format.
func (v *Value) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("answer value must not be null")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return fmt.Errorf("invalid value JSON: %w", err)
	}
	if len(obj) != 1 {
		return fmt.Errorf("value object must have exactly 1 key, got %d", len(obj))
	}
	for key, raw := range obj {
		rawTrimmed := bytes.TrimSpace(raw)
		if len(rawTrimmed) == 0 || bytes.Equal(rawTrimmed, []byte("null")) {
			return fmt.Errorf("answer value for %q must not be null", key)
		}
		switch KindType(key) {
		case KindTypeYesNo:
			var b bool
			if err := json.Unmarshal(rawTrimmed, &b); err != nil {
				return fmt.Errorf("invalid yes_no value: %w", err)
			}
			*v = ValueYesNo(b)
			return nil
		case KindTypeCount:
			var n float64
			if err := json.Unmarshal(rawTrimmed, &n); err != nil {
				return fmt.Errorf("invalid count value: %w", err)
			}
			*v = ValueCount(n)
			return nil
		case KindTypeChoice:
			var s string
			if err := json.Unmarshal(rawTrimmed, &s); err != nil {
				return fmt.Errorf("invalid choice value: %w", err)
			}
			*v = ValueChoice(s)
			return nil
		case KindTypePoints:
			var pts []Point
			if err := json.Unmarshal(rawTrimmed, &pts); err != nil {
				return fmt.Errorf("invalid points value: %w", err)
			}
			*v = ValuePoints(pts)
			return nil
		case KindTypeBoxes:
			var bxs []Rect
			if err := json.Unmarshal(rawTrimmed, &bxs); err != nil {
				return fmt.Errorf("invalid boxes value: %w", err)
			}
			*v = ValueBoxes(bxs)
			return nil
		case KindTypeMoment:
			var b bool
			if err := json.Unmarshal(rawTrimmed, &b); err != nil {
				return fmt.Errorf("invalid moment value: %w", err)
			}
			*v = ValueMoment(b)
			return nil
		default:
			return fmt.Errorf("unknown answer value key %q", key)
		}
	}
	return fmt.Errorf("empty value object")
}

// Answer represents one question's answer on a single frame.
type Answer struct {
	Question   string   `json:"question"`
	Value      Value    `json:"value"`
	Confidence float32  `json:"confidence"`
	Heatmap    *Heatmap `json:"heatmap,omitempty"`
}

// ClientMsg represents a client-to-server JSON WebSocket control message.
type ClientMsg struct {
	Type string  `json:"type"`
	Seq  *uint64 `json:"seq,omitempty"`
}

// NewClientAck creates a {"type":"ack","seq":seq} message.
func NewClientAck(seq uint64) ClientMsg {
	return ClientMsg{Type: "ack", Seq: &seq}
}

// NewClientEnd creates a {"type":"end"} message.
func NewClientEnd() ClientMsg {
	return ClientMsg{Type: "end"}
}

// ServerMsgTypeUnknown is assigned by ParseServerMsg to forward-compatible server
// JSON messages with a valid, non-empty, unrecognized string "type" field (N7).
const ServerMsgTypeUnknown = "unknown"

// ServerMsg represents a server-to-client JSON WebSocket message.
type ServerMsg struct {
	ClientSeq *uint64         `json:"client_seq,omitempty"`
	Count     uint64          `json:"count,omitempty"`
	Type      string          `json:"type"`
	Seq       uint64          `json:"seq"`
	Answers   []Answer        `json:"answers,omitempty"`
	Error     json.RawMessage `json:"error,omitempty"`
	LatencyMS float64         `json:"latency_ms,omitempty"`
	Reason    string          `json:"reason,omitempty"`
	DurationS float64         `json:"duration_s,omitempty"`
}

// MarshalJSON encodes ServerMsg ensuring seq is always included for "ack" and "result"
// (including seq=0) and omitted for "ended".
func (m ServerMsg) MarshalJSON() ([]byte, error) {
	switch m.Type {
	case "ack":
		return json.Marshal(struct {
			Type string `json:"type"`
			Seq  uint64 `json:"seq"`
		}{
			Type: m.Type,
			Seq:  m.Seq,
		})
	case "ended":
		return json.Marshal(struct {
			Type      string  `json:"type"`
			Reason    string  `json:"reason,omitempty"`
			DurationS float64 `json:"duration_s,omitempty"`
		}{
			Type:      m.Type,
			Reason:    m.Reason,
			DurationS: m.DurationS,
		})
	default:
		type alias ServerMsg
		return json.Marshal(alias(m))
	}
}

// FrameResult is one received frame result exposed to callers.
type FrameResult struct {
	ClientSeq *uint64  `json:"client_seq,omitempty"`
	Seq       uint64   `json:"seq"`
	T         float64  `json:"t"`
	Answers   []Answer `json:"answers"`
	Error     *string  `json:"error,omitempty"`
	LatencyMS float64  `json:"latency_ms"`
}

func isJSONNull(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) == 0 || bytes.Equal(t, []byte("null"))
}

func parseStrictUint64(raw json.RawMessage, field string) (uint64, error) {
	if isJSONNull(raw) {
		return 0, fmt.Errorf("%w: %s must be an integer, got null", ErrProtocol, field)
	}
	var v uint64
	if err := json.Unmarshal(raw, &v); err != nil {
		return 0, fmt.Errorf("%w: invalid %s: %w", ErrProtocol, field, err)
	}
	return v, nil
}

func parseStrictAnswer(raw json.RawMessage) (Answer, error) {
	if isJSONNull(raw) {
		return Answer{}, fmt.Errorf("%w: answer entry must not be null", ErrProtocol)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return Answer{}, fmt.Errorf("%w: answer must be a JSON object: %w", ErrProtocol, err)
	}
	qRaw, ok := obj["question"]
	if !ok || isJSONNull(qRaw) {
		return Answer{}, fmt.Errorf("%w: answer missing question field", ErrProtocol)
	}
	var qID string
	if err := json.Unmarshal(qRaw, &qID); err != nil || strings.TrimSpace(qID) == "" {
		return Answer{}, fmt.Errorf("%w: answer question must be a non-empty string", ErrProtocol)
	}

	vRaw, ok := obj["value"]
	if !ok || isJSONNull(vRaw) {
		return Answer{}, fmt.Errorf("%w: answer for %q missing or null value", ErrProtocol, qID)
	}
	var val Value
	if err := json.Unmarshal(vRaw, &val); err != nil {
		return Answer{}, fmt.Errorf("%w: invalid answer value for %q: %w", ErrProtocol, qID, err)
	}

	var conf float32
	if cRaw, ok := obj["confidence"]; ok && !isJSONNull(cRaw) {
		if err := json.Unmarshal(cRaw, &conf); err != nil {
			return Answer{}, fmt.Errorf("%w: invalid confidence for %q: %w", ErrProtocol, qID, err)
		}
	}

	var hm *Heatmap
	if hRaw, ok := obj["heatmap"]; ok && !isJSONNull(hRaw) {
		var parsed Heatmap
		if err := json.Unmarshal(hRaw, &parsed); err != nil {
			return Answer{}, fmt.Errorf("%w: invalid heatmap for %q: %w", ErrProtocol, qID, err)
		}
		hm = &parsed
	}

	return Answer{
		Question:   qID,
		Value:      val,
		Confidence: conf,
		Heatmap:    hm,
	}, nil
}

// ParseServerMsg strictly decodes and validates a server-to-client Span-03 v3 JSON message.
// Any structural or type violation returns an error wrapping ErrProtocol (P2).
func ParseServerMsg(data []byte) (*ServerMsg, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, fmt.Errorf("%w: server message must be a JSON object", ErrProtocol)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return nil, fmt.Errorf("%w: invalid server JSON object: %w", ErrProtocol, err)
	}
	typeRaw, ok := obj["type"]
	if !ok || isJSONNull(typeRaw) {
		return nil, fmt.Errorf("%w: server message missing type", ErrProtocol)
	}
	var msgType string
	if err := json.Unmarshal(typeRaw, &msgType); err != nil || strings.TrimSpace(msgType) == "" {
		return nil, fmt.Errorf("%w: server message type must be a non-empty string", ErrProtocol)
	}

	msg := &ServerMsg{Type: msgType}
	switch msgType {
	case "ack":
		seqRaw, ok := obj["seq"]
		if !ok {
			return nil, fmt.Errorf("%w: ack message missing seq", ErrProtocol)
		}
		seq, err := parseStrictUint64(seqRaw, "seq")
		if err != nil {
			return nil, err
		}
		msg.Seq = seq
		return msg, nil

	case "dropped":
		n, err := parseStrictUint64(obj["count"], "count")
		if err != nil || n == 0 || json.Unmarshal(obj["reason"], &msg.Reason) != nil || msg.Reason == "" {
			return nil, fmt.Errorf("%w: invalid dropped notification", ErrProtocol)
		}
		msg.Count = n
		return msg, nil
	case "result":
		if raw, ok := obj["client_seq"]; ok {
			input, err := parseStrictUint64(raw, "client_seq")
			if err != nil {
				return nil, err
			}
			msg.ClientSeq = &input
		}
		seqRaw, ok := obj["seq"]
		if !ok {
			return nil, fmt.Errorf("%w: result message missing seq", ErrProtocol)
		}
		seq, err := parseStrictUint64(seqRaw, "seq")
		if err != nil {
			return nil, err
		}
		msg.Seq = seq

		if ansRaw, ok := obj["answers"]; ok && !isJSONNull(ansRaw) {
			var rawAnswers []json.RawMessage
			if err := json.Unmarshal(ansRaw, &rawAnswers); err != nil {
				return nil, fmt.Errorf("%w: result answers must be an array: %w", ErrProtocol, err)
			}
			answers := make([]Answer, 0, len(rawAnswers))
			for _, ra := range rawAnswers {
				ans, err := parseStrictAnswer(ra)
				if err != nil {
					return nil, err
				}
				answers = append(answers, ans)
			}
			msg.Answers = answers
		}

		if errRaw, ok := obj["error"]; ok {
			msg.Error = errRaw
		}

		if latRaw, ok := obj["latency_ms"]; ok && !isJSONNull(latRaw) {
			var lat float64
			if err := json.Unmarshal(latRaw, &lat); err != nil {
				return nil, fmt.Errorf("%w: invalid latency_ms: %w", ErrProtocol, err)
			}
			msg.LatencyMS = lat
		}
		return msg, nil

	case "ended":
		if rRaw, ok := obj["reason"]; ok && !isJSONNull(rRaw) {
			var reason string
			if err := json.Unmarshal(rRaw, &reason); err != nil {
				return nil, fmt.Errorf("%w: invalid ended reason: %w", ErrProtocol, err)
			}
			msg.Reason = reason
		}
		if dRaw, ok := obj["duration_s"]; ok && !isJSONNull(dRaw) {
			var dur float64
			if err := json.Unmarshal(dRaw, &dur); err != nil {
				return nil, fmt.Errorf("%w: invalid ended duration_s: %w", ErrProtocol, err)
			}
			msg.DurationS = dur
		}
		return msg, nil

	default:
		// N7: Treat unrecognized string "type" values as forward-compatible unknown
		// messages so the reader loop can ignore them cleanly instead of failing.
		return &ServerMsg{Type: ServerMsgTypeUnknown}, nil
	}
}
