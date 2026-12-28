// Package openwatch provides the OpenWatch API on Respan's Span-03 client.
// Aliases preserve shared value types, method sets and error identity.
package openwatch

import (
	"context"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/respanai/respan/go-sdks/respan/span03"
)

type (
	APIError             = span03.APIError
	Answer               = span03.Answer
	Client               = span03.Client
	ClientOption         = span03.ClientOption
	CreateStreamResponse = span03.CreateStreamResponse
	DebounceSpec         = span03.DebounceSpec
	ErrorCode            = span03.ErrorCode
	ErrorType            = span03.ErrorType
	EventType            = span03.EventType
	FilterEngine         = span03.FilterEngine
	FilterOptions        = span03.FilterOptions
	FrameResult          = span03.FrameResult
	Heatmap              = span03.Heatmap
	Hysteresis           = span03.Hysteresis
	Kind                 = span03.Kind
	KindType             = span03.KindType
	Point                = span03.Point
	Question             = span03.Question
	Rect                 = span03.Rect
	Stream               = span03.Stream
	StreamConfig         = span03.StreamConfig
	StreamEvent          = span03.StreamEvent
	StreamState          = span03.StreamState
	StreamStatus         = span03.StreamStatus
	VP9Source            = span03.VP9Source
	VP9SourceOptions     = span03.VP9SourceOptions
	Value                = span03.Value
	Vp9FrameInfo         = span03.Vp9FrameInfo
	WatchOptions         = span03.WatchOptions
	WhereLoc             = span03.WhereLoc
)

const (
	DefaultBaseURL           = span03.DefaultBaseURL
	DefaultModel             = span03.DefaultModel
	DefaultRes               = span03.DefaultRes
	MinChoiceOptions         = span03.MinChoiceOptions
	MaxChoiceOptions         = span03.MaxChoiceOptions
	MaxVP9FrameBytes         = span03.MaxVP9FrameBytes
	ErrorCodeUnauthorized    = span03.ErrorCodeUnauthorized
	ErrorCodeNotFound        = span03.ErrorCodeNotFound
	ErrorCodeNoRoom          = span03.ErrorCodeNoRoom
	ErrorCodeUnknownModel    = span03.ErrorCodeUnknownModel
	ErrorCodeOutOfCredits    = span03.ErrorCodeOutOfCredits
	ErrorCodeAlreadyAttached = span03.ErrorCodeAlreadyAttached
	ErrorCodeBadFrame        = span03.ErrorCodeBadFrame
	ErrorCodeBadRequest      = span03.ErrorCodeBadRequest
	ErrorCodeTransport       = span03.ErrorCodeTransport
	ErrorCodeServer          = span03.ErrorCodeServer
	ErrorTypeInvalidRequest  = span03.ErrorTypeInvalidRequest
	ErrorTypeAuth            = span03.ErrorTypeAuth
	ErrorTypeOutOfCredits    = span03.ErrorTypeOutOfCredits
	ErrorTypeNotFound        = span03.ErrorTypeNotFound
	ErrorTypeConflict        = span03.ErrorTypeConflict
	ErrorTypeRateLimited     = span03.ErrorTypeRateLimited
	ErrorTypeServerError     = span03.ErrorTypeServerError
	ErrorTypeProtocol        = span03.ErrorTypeProtocol
	ErrorTypeTransport       = span03.ErrorTypeTransport
	ErrorTypeUnknown         = span03.ErrorTypeUnknown
	EventStateStarted        = span03.EventStateStarted
	EventStateEnded          = span03.EventStateEnded
	EventFired               = span03.EventFired
	EventCountChanged        = span03.EventCountChanged
	KindTypeYesNo            = span03.KindTypeYesNo
	KindTypeCount            = span03.KindTypeCount
	KindTypeChoice           = span03.KindTypeChoice
	KindTypePoints           = span03.KindTypePoints
	KindTypeBoxes            = span03.KindTypeBoxes
	KindTypeMoment           = span03.KindTypeMoment
	StreamStateConnecting    = span03.StreamStateConnecting
	StreamStateOpen          = span03.StreamStateOpen
	StreamStateReconnecting  = span03.StreamStateReconnecting
	StreamStateClosing       = span03.StreamStateClosing
	StreamStateClosed        = span03.StreamStateClosed
	StreamStateFailed        = span03.StreamStateFailed
)

var (
	ErrClosed          = span03.ErrClosed
	ErrInvalidVP9      = span03.ErrInvalidVP9
	ErrInvalidConfig   = span03.ErrInvalidConfig
	ErrTransport       = span03.ErrTransport
	ErrProtocol        = span03.ErrProtocol
	ErrReplayExhausted = span03.ErrReplayExhausted
	ErrResultOverflow  = span03.ErrResultOverflow
	ErrQueueFull       = span03.ErrQueueFull
	ErrFrameSkipped    = span03.ErrFrameSkipped
)

// WithHTTPClient reuses the caller's transport, cookie jar and timeout.
// Stream requests do not follow redirects, even with a custom HTTP client.
func WithHTTPClient(hc *http.Client) ClientOption {
	return span03.WithHTTPClient(hc)
}

// WithDialer configures a custom *websocket.Dialer for WebSocket connections.
func WithDialer(d *websocket.Dialer) ClientOption {
	return span03.WithDialer(d)
}

// WithPingInterval configures the WebSocket keepalive ping interval.
func WithPingInterval(d time.Duration) ClientOption {
	return span03.WithPingInterval(d)
}

// WithPongTimeout configures the WebSocket read/pong idle timeout.
func WithPongTimeout(d time.Duration) ClientOption {
	return span03.WithPongTimeout(d)
}

// NewClient constructs a new OpenWatch Span-03 v2 Client.
// A blank baseURL uses OPENWATCH_BASE_URL, then DefaultBaseURL.
func NewClient(apiKey, baseURL string, opts ...ClientOption) (*Client, error) {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = strings.TrimSpace(os.Getenv("OPENWATCH_BASE_URL"))
	}
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	return span03.NewClient(apiKey, baseURL, opts...)
}

// DebounceScalar constructs a symmetric DebounceSpec where on == off == seconds.
func DebounceScalar(seconds float64) *DebounceSpec {
	return span03.DebounceScalar(seconds)
}

// DebouncePair constructs an asymmetric (on, off) DebounceSpec.
func DebouncePair(on, off float64) *DebounceSpec {
	return span03.DebouncePair(on, off)
}

// NewHysteresis constructs a Hysteresis pair.
func NewHysteresis(upper, lower float64) *Hysteresis {
	return span03.NewHysteresis(upper, lower)
}

// NewFilterEngine constructs a FilterEngine for the declared stream questions and per-question filters.
func NewFilterEngine(questions []Question, filters map[string]FilterOptions) (*FilterEngine, error) {
	return span03.NewFilterEngine(questions, filters)
}

// IsHTTPRetryStatus reports whether status is retryable per spec/protocol/state_machine.json.
func IsHTTPRetryStatus(status int) bool {
	return span03.IsHTTPRetryStatus(status)
}

// KindYesNo creates a yes_no question Kind.
func KindYesNo() Kind {
	return span03.KindYesNo()
}

// KindCount creates a count question Kind.
func KindCount() Kind {
	return span03.KindCount()
}

// KindChoice creates a choice question Kind with the given options.
func KindChoice(options ...string) Kind {
	return span03.KindChoice(options...)
}

// KindPoints creates a points question Kind with optional heatmap output.
func KindPoints(heatmap bool) Kind {
	return span03.KindPoints(heatmap)
}

// KindBoxes creates a boxes question Kind with optional heatmap output.
func KindBoxes(heatmap bool) Kind {
	return span03.KindBoxes(heatmap)
}

// KindMoment creates a moment question Kind.
func KindMoment() Kind {
	return span03.KindMoment()
}

// NewStreamConfig returns a StreamConfig populated with Span-03 v2 defaults
// (model="span-03", res=640).
func NewStreamConfig(questions ...Question) StreamConfig {
	return span03.NewStreamConfig(questions...)
}

// ValueYesNo constructs a yes_no answer Value.
func ValueYesNo(v bool) Value {
	return span03.ValueYesNo(v)
}

// ValueCount constructs a count answer Value.
func ValueCount(v float64) Value {
	return span03.ValueCount(v)
}

// ValueChoice constructs a choice answer Value.
func ValueChoice(v string) Value {
	return span03.ValueChoice(v)
}

// ValuePoints constructs a points answer Value.
func ValuePoints(pts []Point) Value {
	return span03.ValuePoints(pts)
}

// ValueBoxes constructs a boxes answer Value.
func ValueBoxes(rects []Rect) Value {
	return span03.ValueBoxes(rects)
}

// ValueMoment constructs a moment answer Value.
func ValueMoment(fired bool) Value {
	return span03.ValueMoment(fired)
}

// ParseVP9Header inspects a raw VP9 frame (no WebM/IVF container) and extracts
// keyframe, profile, and dimension metadata.
//
// It validates VP9 bitstream syntax (frame_marker == 2, valid profile, and for
// keyframes the mandatory 3-byte sync code 0x49 0x83 0x42).
func ParseVP9Header(data []byte) (Vp9FrameInfo, error) {
	return span03.ParseVP9Header(data)
}

// IsVP9Keyframe returns true iff data is a valid VP9 keyframe.
func IsVP9Keyframe(data []byte) (bool, error) {
	return span03.IsVP9Keyframe(data)
}

// NewVP9Source opens the encoder and checks its first frame before committing to it.
func NewVP9Source(ctx context.Context, input string, opts VP9SourceOptions) (*VP9Source, error) {
	return span03.NewVP9Source(ctx, input, opts)
}

// YesNo asks for a boolean answer. Watch assigns an ID unless WithID is used.
func YesNo(text string) Question {
	return span03.YesNo(text)
}

// Count asks how many objects are visible.
func Count(text string) Question {
	return span03.Count(text)
}

// Choice asks for one of the supplied options.
func Choice(text string, options ...string) Question {
	return span03.Choice(text, options...)
}

// Points asks for object locations without a heatmap.
func Points(text string) Question {
	return span03.Points(text)
}

// Boxes asks for bounding boxes without a heatmap.
func Boxes(text string) Question {
	return span03.Boxes(text)
}

// Moment asks whether an event happened.
func Moment(text string) Question {
	return span03.Moment(text)
}
