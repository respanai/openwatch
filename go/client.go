package openwatch

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const httpMaxAttempts = 4

// ClientOption customizes a Client created by NewClient (GO4).
type ClientOption func(*Client)

// WithHTTPClient configures a custom *http.Client for REST API calls.
func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *Client) {
		if hc != nil {
			c.httpClient = hc
		}
	}
}

// WithDialer configures a custom *websocket.Dialer for WebSocket connections.
func WithDialer(d *websocket.Dialer) ClientOption {
	return func(c *Client) {
		if d != nil {
			c.dialer = d
		}
	}
}

// WithPingInterval configures the WebSocket keepalive ping interval.
func WithPingInterval(d time.Duration) ClientOption {
	return func(c *Client) {
		if d > 0 {
			c.pingInterval = d
		}
	}
}

// WithPongTimeout configures the WebSocket read/pong idle timeout.
func WithPongTimeout(d time.Duration) ClientOption {
	return func(c *Client) {
		if d > 0 {
			c.pongTimeout = d
		}
	}
}

// Client is an HTTP + WebSocket client for the OpenWatch Span-03 v2 API (/v1/streams).
type Client struct {
	apiKey       string
	baseURL      string
	httpClient   *http.Client
	dialer       *websocket.Dialer
	pingInterval time.Duration
	pongTimeout  time.Duration
}

// NewClient constructs a new OpenWatch Span-03 v2 Client.
// A blank baseURL uses OPENWATCH_BASE_URL, then DefaultBaseURL.
func NewClient(apiKey, baseURL string, opts ...ClientOption) (*Client, error) {
	baseURL = strings.TrimSpace(baseURL)
	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("OPENWATCH_BASE_URL"))
	}
	if baseURL == "" {
		baseURL = DefaultBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		return nil, fmt.Errorf("%w: baseURL must start with http:// or https://, got %q", ErrInvalidConfig, baseURL)
	}
	c := &Client{
		apiKey:  apiKey,
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: DefaultHTTPRequestTimeout,
		},
		dialer: &websocket.Dialer{
			HandshakeTimeout: DefaultWSConnectTimeout,
		},
		pingInterval: DefaultWSPingInterval,
		pongTimeout:  DefaultWSPongTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c, nil
}

// BaseURL returns the configured API base URL without a trailing slash.
func (c *Client) BaseURL() string {
	return c.baseURL
}

func (c *Client) setAuth(req *http.Request) {
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
}

func retryDelay(attempt int, retryAfterHeader string) time.Duration {
	if retryAfterHeader != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(retryAfterHeader)); err == nil && secs >= 0 {
			d := time.Duration(secs) * time.Second
			if d == 0 {
				d = 100 * time.Millisecond
			}
			if d > 5*time.Second {
				d = 5 * time.Second
			}
			return d
		}
	}
	d := time.Duration(200<<uint(attempt)) * time.Millisecond
	if d > 2*time.Second {
		d = 2 * time.Second
	}
	return d
}

func newIdempotencyKey() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("ow-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// isCreateStreamRetryStatus reports whether POST /v1/streams may safely retry status.
// Only explicit non-creation responses (429, 503) are retried; 500/502/504 and transport
// errors/timeouts are never retried so a lost response cannot orphan a billed GPU stream (N3).
func isCreateStreamRetryStatus(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable
}

func (c *Client) doHTTP(
	ctx context.Context,
	maxAttempts int,
	shouldRetry func(status int) bool,
	buildReq func() (*http.Request, error),
) (int, []byte, error) {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		req, err := buildReq()
		if err != nil {
			return 0, nil, fmt.Errorf("%w: %w", ErrTransport, err)
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			return 0, nil, fmt.Errorf("%w: %w", ErrTransport, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return 0, nil, fmt.Errorf("%w: %w", ErrTransport, readErr)
		}
		if shouldRetry != nil && shouldRetry(resp.StatusCode) && attempt < maxAttempts-1 {
			wait := retryDelay(attempt, resp.Header.Get("Retry-After"))
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return 0, nil, fmt.Errorf("%w: %w", ErrTransport, ctx.Err())
			}
			continue
		}
		return resp.StatusCode, body, nil
	}
	return 0, nil, fmt.Errorf("%w: exhausted HTTP retry attempts", ErrTransport)
}

// doHTTPWithRetry executes an HTTP request and retries transient statuses
// (429, 500, 502, 503, 504) with exponential backoff / Retry-After (P9).
func (c *Client) doHTTPWithRetry(ctx context.Context, buildReq func() (*http.Request, error)) (int, []byte, error) {
	return c.doHTTP(ctx, httpMaxAttempts, IsHTTPRetryStatus, buildReq)
}

// CreateStream calls POST /v1/streams to create a Span-03 v2 stream.
// Generates a per-call Idempotency-Key and retries ONLY explicit non-creation
// responses (429 and 503), never 500/502/504 or transport errors (N3).
func (c *Client) CreateStream(ctx context.Context, cfg StreamConfig) (*CreateStreamResponse, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	payload, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal StreamConfig: %w", ErrInvalidConfig, err)
	}
	idempotencyKey := newIdempotencyKey()
	status, body, err := c.doHTTP(ctx, httpMaxAttempts, isCreateStreamRetryStatus, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/streams", bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", idempotencyKey)
		c.setAuth(req)
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	if status >= 400 {
		return nil, ParseHTTPError(status, string(body))
	}
	var out CreateStreamResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("%w: invalid create_stream JSON: %w", ErrTransport, err)
	}
	return &out, nil
}

// GetStream calls GET /v1/streams/{id} to inspect stream status and progress.
func (c *Client) GetStream(ctx context.Context, streamID string) (*StreamStatus, error) {
	status, body, err := c.doHTTPWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/v1/streams/"+url.PathEscape(streamID), nil)
		if err != nil {
			return nil, err
		}
		c.setAuth(req)
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	if status >= 400 {
		return nil, ParseHTTPError(status, string(body))
	}
	var out StreamStatus
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, fmt.Errorf("%w: invalid get_stream JSON: %w", ErrTransport, err)
	}
	return &out, nil
}

// DeleteStream calls DELETE /v1/streams/{id} to end and clean up the stream.
func (c *Client) DeleteStream(ctx context.Context, streamID string) error {
	status, body, err := c.doHTTPWithRetry(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURL+"/v1/streams/"+url.PathEscape(streamID), nil)
		if err != nil {
			return nil, err
		}
		c.setAuth(req)
		return req, nil
	})
	if err != nil {
		return err
	}
	if status >= 400 && status != http.StatusNotFound {
		return ParseHTTPError(status, string(body))
	}
	return nil
}

// deleteStreamOnce executes a single best-effort DELETE /v1/streams/{id} without
// retrying, used by Stream.Close so shutdown never hangs (N12).
func (c *Client) deleteStreamOnce(ctx context.Context, streamID string) error {
	status, body, err := c.doHTTP(ctx, 1, nil, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.baseURL+"/v1/streams/"+url.PathEscape(streamID), nil)
		if err != nil {
			return nil, err
		}
		c.setAuth(req)
		return req, nil
	})
	if err != nil {
		return err
	}
	if status >= 400 && status != http.StatusNotFound {
		return ParseHTTPError(status, string(body))
	}
	return nil
}

// Connect creates a stream via POST /v1/streams and attaches to its Span-03 v2 WebSocket.
// Connect waits for the server's initial ack (ws_initial_ack) before returning; if attach
// fails before initial ack, it DELETEs the created stream and returns the error (P5).
func (c *Client) Connect(ctx context.Context, cfg StreamConfig, filters map[string]FilterOptions) (*Stream, error) {
	engine, err := NewFilterEngine(cfg.Questions, filters)
	if err != nil {
		return nil, err
	}
	created, err := c.CreateStream(ctx, cfg)
	if err != nil {
		return nil, err
	}
	stream, err := attachStream(ctx, c, cfg, *created, engine)
	if err != nil {
		delCtx, cancel := context.WithTimeout(context.Background(), DefaultEndDrainTimeout)
		_ = c.DeleteStream(delCtx, created.ID)
		cancel()
		return nil, err
	}
	return stream, nil
}

func buildWSAttachURL(wsURL, token string, ack, imageBase, imageElapsedMS uint64) (string, error) {
	u, err := url.Parse(wsURL)
	if err != nil {
		return "", fmt.Errorf("%w: invalid ws_url %q: %w", ErrInvalidConfig, wsURL, err)
	}
	q := u.Query()
	q.Set("token", token)
	q.Set("ack", strconv.FormatUint(ack, 10))
	q.Del("image_base")
	q.Del("image_elapsed_ms")
	if imageBase > 0 {
		q.Set("image_base", strconv.FormatUint(imageBase, 10))
		q.Set("image_elapsed_ms", strconv.FormatUint(imageElapsedMS, 10))
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

type outboundCmd struct {
	seq     *uint64
	encoded []byte
}

type outboundQueue struct {
	mu     sync.Mutex
	items  []outboundCmd
	cap    int
	notify chan struct{}
}

func newOutboundQueue(capacity int) *outboundQueue {
	if capacity < 1 {
		capacity = MaxOutboundQueueSize
	}
	return &outboundQueue{
		cap:    capacity,
		notify: make(chan struct{}, 1),
	}
}

func (q *outboundQueue) isFull() bool {
	q.mu.Lock()
	full := len(q.items) >= q.cap
	q.mu.Unlock()
	return full
}

func (q *outboundQueue) push(cmd outboundCmd) bool {
	q.mu.Lock()
	if len(q.items) >= q.cap {
		q.mu.Unlock()
		return false
	}
	q.items = append(q.items, cmd)
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
	return true
}

func (q *outboundQueue) pop() (outboundCmd, bool) {
	q.mu.Lock()
	if len(q.items) == 0 {
		q.mu.Unlock()
		return outboundCmd{}, false
	}
	cmd := q.items[0]
	q.items[0] = outboundCmd{}
	q.items = q.items[1:]
	if len(q.items) == 0 {
		q.items = nil
	} else {
		select {
		case q.notify <- struct{}{}:
		default:
		}
	}
	q.mu.Unlock()
	return cmd, true
}

func (q *outboundQueue) drainAll() []outboundCmd {
	q.mu.Lock()
	items := q.items
	q.items = nil
	q.mu.Unlock()
	return items
}

type resultQueue struct {
	mu      sync.Mutex
	items   []*FrameResult
	cap     int
	closed  bool
	termErr error
	notify  chan struct{}
}

func newResultQueue(capacity int) *resultQueue {
	if capacity < 1 {
		capacity = MaxResultQueueSize
	}
	return &resultQueue{
		cap:    capacity,
		notify: make(chan struct{}, 1),
	}
}

// push appends a FrameResult, dropping the oldest entry if at capacity (P8).
func (q *resultQueue) push(res *FrameResult) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	if len(q.items) >= q.cap {
		q.items[0] = nil
		copy(q.items, q.items[1:])
		q.items[len(q.items)-1] = res
	} else {
		q.items = append(q.items, res)
	}
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *resultQueue) close(termErr error) {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		q.termErr = termErr
	}
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *resultQueue) recv(ctx context.Context) (*FrameResult, error) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			res := q.items[0]
			q.items[0] = nil
			q.items = q.items[1:]
			if len(q.items) == 0 {
				q.items = nil
			}
			if len(q.items) > 0 || q.closed {
				select {
				case q.notify <- struct{}{}:
				default:
				}
			}
			q.mu.Unlock()
			return res, nil
		}
		if q.closed {
			err := q.termErr
			q.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-q.notify:
		}
	}
}

type eventQueue struct {
	mu      sync.Mutex
	items   []StreamEvent
	cap     int
	closed  bool
	termErr error
	notify  chan struct{}
}

func newEventQueue(capacity int) *eventQueue {
	if capacity < 1 {
		capacity = MaxEventQueueSize
	}
	return &eventQueue{
		cap:    capacity,
		notify: make(chan struct{}, 1),
	}
}

// push appends a StreamEvent, dropping the oldest entry if at capacity so newer
// and terminal state_ended events are never dropped (P8).
func (q *eventQueue) push(ev StreamEvent) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	if len(q.items) >= q.cap {
		copy(q.items, q.items[1:])
		q.items[len(q.items)-1] = ev
	} else {
		q.items = append(q.items, ev)
	}
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *eventQueue) close(termErr error) {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		q.termErr = termErr
	}
	q.mu.Unlock()
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *eventQueue) recv(ctx context.Context) (*StreamEvent, error) {
	for {
		q.mu.Lock()
		if len(q.items) > 0 {
			ev := q.items[0]
			q.items[0] = StreamEvent{}
			q.items = q.items[1:]
			if len(q.items) == 0 {
				q.items = nil
			}
			if len(q.items) > 0 || q.closed {
				select {
				case q.notify <- struct{}{}:
				default:
				}
			}
			q.mu.Unlock()
			return &ev, nil
		}
		if q.closed {
			err := q.termErr
			q.mu.Unlock()
			if err != nil {
				return nil, err
			}
			return nil, io.EOF
		}
		q.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-q.notify:
		}
	}
}

// Stream represents an active Span-03 v2 live stream with background WebSocket loop,
// periodic bidirectional acks, keyframe-aligned VP9 replay buffer, reconnect/resume,
// and an integrated 8-Filter Engine.
type Stream struct {
	droppedFrames map[string]uint64
	client        *Client
	id            string
	fps           uint8
	created       CreateStreamResponse
	mu            sync.Mutex
	replay        *ReplayBuffer
	engine        *FilterEngine
	nextImageSeq  uint64
	started       time.Time
	lastMS        uint64
	timestamps    map[uint64]uint64
	maxFPS        *float64
	lastPaced     time.Time
	hasLastPaced  bool
	state         StreamState
	streamErr     error
	closed        bool
	endReqClosed  bool

	outbound   *outboundQueue
	results    *resultQueue
	events     *eventQueue
	endReqCh   chan struct{}
	workerDone chan struct{}
	closeOnce  sync.Once
	closeDone  chan struct{}
	closeErr   error
}

func writeWithDeadline(conn *websocket.Conn, msgType int, data []byte) error {
	if err := conn.SetWriteDeadline(time.Now().Add(DefaultWSWriteTimeout)); err != nil {
		return err
	}
	return conn.WriteMessage(msgType, data)
}

func configureWSKeepalive(conn *websocket.Conn, pongTimeout time.Duration) {
	if pongTimeout <= 0 {
		pongTimeout = DefaultWSPongTimeout
	}
	_ = conn.SetReadDeadline(time.Now().Add(pongTimeout))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongTimeout))
	})
}

func dialWSWithCancel(ctx context.Context, base *websocket.Dialer, urlStr string) (*websocket.Conn, *http.Response, error) {
	d := *base
	var (
		mu       sync.Mutex
		rawConns []net.Conn
		done     bool
		canceled bool
	)
	trackConn := func(c net.Conn) {
		mu.Lock()
		if done {
			mu.Unlock()
			return
		}
		rawConns = append(rawConns, c)
		mu.Unlock()
	}
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		if done {
			mu.Unlock()
			return
		}
		done = true
		canceled = true
		conns := rawConns
		rawConns = nil
		mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})

	origDial := d.NetDialContext
	if origDial == nil && d.NetDial == nil {
		nd := &net.Dialer{}
		origDial = nd.DialContext
	}
	if origDial != nil {
		d.NetDialContext = func(dialCtx context.Context, network, addr string) (net.Conn, error) {
			c, err := origDial(dialCtx, network, addr)
			if err == nil && c != nil {
				trackConn(c)
			}
			return c, err
		}
	}
	if origTLSDial := d.NetDialTLSContext; origTLSDial != nil {
		d.NetDialTLSContext = func(dialCtx context.Context, network, addr string) (net.Conn, error) {
			c, err := origTLSDial(dialCtx, network, addr)
			if err == nil && c != nil {
				trackConn(c)
			}
			return c, err
		}
	}

	conn, resp, err := d.DialContext(ctx, urlStr, nil)
	mu.Lock()
	wasCanceled := canceled
	done = true
	rawConns = nil
	mu.Unlock()
	stop()
	if wasCanceled && err == nil {
		if conn != nil {
			_ = conn.Close()
		}
		return nil, resp, ctx.Err()
	}
	return conn, resp, err
}

func attachStream(
	ctx context.Context,
	client *Client,
	cfg StreamConfig,
	created CreateStreamResponse,
	engine *FilterEngine,
) (*Stream, error) {
	initialURL, err := buildWSAttachURL(created.WSURL, created.Token, 0, 0, 0)
	if err != nil {
		return nil, err
	}

	connectCtx := ctx
	var cancelConnect context.CancelFunc
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > DefaultWSConnectTimeout {
		connectCtx, cancelConnect = context.WithTimeout(ctx, DefaultWSConnectTimeout)
		defer cancelConnect()
	}

	conn, resp, err := dialWSWithCancel(connectCtx, client.dialer, initialURL)
	if err != nil {
		if resp != nil && resp.StatusCode >= 400 {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			return nil, ParseHTTPError(resp.StatusCode, string(body))
		}
		return nil, fmt.Errorf("%w: WebSocket connect failed: %w", ErrTransport, err)
	}

	// P5: Wait for initial server ack (ws_initial_ack) before transitioning connecting -> open.
	if dl, ok := connectCtx.Deadline(); ok {
		_ = conn.SetReadDeadline(dl)
	} else {
		_ = conn.SetReadDeadline(time.Now().Add(DefaultWSConnectTimeout))
	}
	stopCancel := context.AfterFunc(connectCtx, func() {
		_ = conn.SetReadDeadline(time.Now())
	})
	var msg *ServerMsg
	for {
		mt, data, readErr := conn.ReadMessage()
		if readErr != nil {
			stopCancel()
			_ = conn.Close()
			var ce *websocket.CloseError
			if errors.As(readErr, &ce) {
				return nil, closeErrorToAPIError(ce)
			}
			if connectCtx.Err() != nil {
				return nil, fmt.Errorf("%w: waiting for initial ack: %w", ErrTransport, connectCtx.Err())
			}
			return nil, fmt.Errorf("%w: waiting for initial ack: %w", ErrTransport, readErr)
		}
		if mt != websocket.TextMessage {
			stopCancel()
			_ = conn.Close()
			return nil, fmt.Errorf("%w: expected text message for initial ack, got opcode %d", ErrProtocol, mt)
		}
		parsed, parseErr := ParseServerMsg(data)
		if parseErr != nil {
			stopCancel()
			_ = conn.Close()
			return nil, parseErr
		}
		if parsed.Type == ServerMsgTypeUnknown {
			continue
		}
		if parsed.Type != "ack" {
			stopCancel()
			_ = conn.Close()
			return nil, fmt.Errorf("%w: expected initial ack message, got %q", ErrProtocol, parsed.Type)
		}
		msg = parsed
		break
	}
	stopCancel()

	configureWSKeepalive(conn, client.pongTimeout)

	replay := NewDefaultReplayBuffer()
	replay.ApplyServerAck(msg.Seq)

	s := &Stream{
		client:  client,
		id:      created.ID,
		fps:     cfg.FPS,
		started: time.Now(), timestamps: make(map[uint64]uint64),
		created:    created,
		replay:     replay,
		engine:     engine,
		state:      StreamStateOpen,
		outbound:   newOutboundQueue(MaxOutboundQueueSize),
		results:    newResultQueue(MaxResultQueueSize),
		events:     newEventQueue(MaxEventQueueSize),
		endReqCh:   make(chan struct{}),
		workerDone: make(chan struct{}),
		closeDone:  make(chan struct{}),
	}

	go s.runLoop(conn)
	return s, nil
}

// ID returns the stream identifier assigned by the server.
func (s *Stream) ID() string { return s.id }

// FPS returns the configured stream FPS.
func (s *Stream) FPS() uint8 { return s.fps }

// State returns the current connection state machine state (P14).
func (s *Stream) State() StreamState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// Err returns the terminal stream error if the stream failed, or nil if open or cleanly closed (P14).
func (s *Stream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streamErr
}

func (s *Stream) transition(newState StreamState, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == StreamStateClosed || s.state == StreamStateFailed {
		return
	}
	// N16: Once closing, never transition back to reconnecting or open.
	if s.state == StreamStateClosing && newState != StreamStateClosed && newState != StreamStateFailed {
		return
	}
	s.state = newState
	if err != nil && s.streamErr == nil {
		s.streamErr = err
	}
	if newState == StreamStateClosing || newState == StreamStateClosed || newState == StreamStateFailed {
		s.closed = true
	}
}

func (s *Stream) closedErrLocked() error {
	if s.state == StreamStateFailed && s.streamErr != nil {
		return fmt.Errorf("%w: %w", ErrClosed, s.streamErr)
	}
	return ErrClosed
}

// SetMaxFPS configures optional client-side frame pacing (advisory via ShouldSend).
// Pass nil to disable pacing.
func (s *Stream) SetMaxFPS(maxFPS *float64) error {
	if maxFPS != nil {
		v := *maxFPS
		if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
			return fmt.Errorf("%w: maxFPS must be finite and > 0, got %v", ErrInvalidConfig, v)
		}
	}
	s.mu.Lock()
	if maxFPS == nil {
		s.maxFPS = nil
	} else {
		v := *maxFPS
		s.maxFPS = &v
	}
	s.mu.Unlock()
	return nil
}

// ShouldSend reports whether a frame sent now would be admitted by maxFPS pacing.
// Callers should check ShouldSend BEFORE encoding a VP9 frame so already-encoded
// VP9 frames are never dropped mid-GOP.
func (s *Stream) ShouldSend() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maxFPS == nil || !s.hasLastPaced {
		return true
	}
	return time.Since(s.lastPaced).Seconds() >= (1.0 / *s.maxFPS)-1e-6
}

// SendVP9 validates a raw VP9 frame (seq=0 must be a keyframe), buffers it for
// keyframe-aligned replay, and queues it for transmission.
// Already-encoded VP9 frames are never silently dropped by max_fps pacing (P6).
// Sequence assignment and outbound enqueue happen under the same lock so concurrent
// senders never put frames on the wire out of order (P10).
func (s *Stream) SendVP9(vp9 []byte) (uint64, error) {
	return s.sendVP9(vp9, nil)
}

// SendVP9At uses a strictly increasing timestamp in milliseconds since stream start.
func (s *Stream) SendVP9At(vp9 []byte, tMS uint64) (uint64, error) {
	return s.sendVP9(vp9, &tMS)
}

func (s *Stream) recordTime(seq, tMS uint64) {
	s.lastMS = tMS
	s.timestamps[seq] = tMS
	if seq >= DefaultMaxBufferFrames {
		delete(s.timestamps, seq-DefaultMaxBufferFrames)
	}
}

func (s *Stream) sendVP9(vp9 []byte, timestamp *uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || s.state == StreamStateClosing || s.state == StreamStateClosed || s.state == StreamStateFailed {
		return 0, s.closedErrLocked()
	}
	if s.outbound.isFull() {
		return 0, fmt.Errorf("%w: outbound queue reached capacity (%d)", ErrQueueFull, MaxOutboundQueueSize)
	}
	tMS := uint64(time.Since(s.started).Milliseconds())
	if timestamp != nil {
		tMS = *timestamp
	} else if len(s.timestamps) != 0 {
		tMS = max(tMS, s.lastMS+1)
	}
	if len(s.timestamps) != 0 && tMS <= s.lastMS {
		return 0, fmt.Errorf("%w: t_ms must strictly increase", ErrInvalidConfig)
	}
	seq, err := s.replay.pushAt(vp9, tMS)
	if err != nil {
		return 0, err
	}
	s.recordTime(seq, tMS)
	encoded, err := EncodeV2FrameAt(seq, vp9, tMS)
	if err != nil {
		return 0, err
	}
	s.lastPaced = time.Now()
	s.hasLastPaced = true

	seqCopy := seq
	s.outbound.push(outboundCmd{seq: &seqCopy, encoded: encoded})
	return seq, nil
}

// SendImage queues a raw JPEG/PNG/WebP image frame for an ingress edge transcoder
// (such as span-ingress), skipping local VP9 header inspection.
func (s *Stream) SendImage(img []byte) (uint64, error) {
	if len(img) == 0 {
		return 0, fmt.Errorf("%w: image payload must not be empty", ErrInvalidConfig)
	}
	payload := make([]byte, len(img))
	copy(payload, img)

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed || s.state == StreamStateClosing || s.state == StreamStateClosed || s.state == StreamStateFailed {
		return 0, s.closedErrLocked()
	}
	if s.maxFPS != nil && s.hasLastPaced {
		if time.Since(s.lastPaced).Seconds() < (1.0 / *s.maxFPS)-1e-6 {
			return 0, ErrFrameSkipped
		}
	}
	if s.outbound.isFull() {
		return 0, fmt.Errorf("%w: outbound queue reached capacity (%d)", ErrQueueFull, MaxOutboundQueueSize)
	}
	seq := s.nextImageSeq
	s.nextImageSeq++
	s.recordTime(seq, uint64(time.Since(s.started).Milliseconds()))
	s.lastPaced = time.Now()
	s.hasLastPaced = true

	s.outbound.push(outboundCmd{seq: nil, encoded: payload})
	return seq, nil
}

// ReceiveResult waits for the next raw FrameResult from the stream.
// Returns (nil, io.EOF) once the stream has ended cleanly and all results have been read,
// (nil, ctx.Err()) if ctx expires, or (nil, err) on fatal stream error (preserved across calls).
func (s *Stream) ReceiveResult(ctx context.Context) (*FrameResult, error) {
	return s.results.recv(ctx)
}

// ReceiveEvent waits for the next filtered StreamEvent from the 8-Filter Engine.
// Returns (nil, io.EOF) once cleanly closed and drained, (nil, ctx.Err()) if ctx expires,
// or (nil, err) if the stream failed (preserved across calls).
func (s *Stream) ReceiveEvent(ctx context.Context) (*StreamEvent, error) {
	return s.events.recv(ctx)
}

// Values returns a snapshot of the current filtered watch values.
func (s *Stream) Values() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.engine.Values()
}

// Events returns a copy of all emitted semantic events recorded in timeline order (bounded at 10,000).
func (s *Stream) Events() []StreamEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.engine.Events()
}

// TimelineText returns a human- and LLM-readable timeline summary of emitted events.
func (s *Stream) TimelineText() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.engine.TimelineText()
}

// ServerAck returns the latest server-to-client ack sequence number.
func (s *Stream) ServerAck() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replay.ServerAck()
}

// DroppedFrames returns cumulative ingress image drops grouped by reason.
func (s *Stream) DroppedFrames() map[string]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make(map[string]uint64, len(s.droppedFrames))
	for reason, n := range s.droppedFrames {
		result[reason] = n
	}
	return result
}

// ClientAck returns the latest client-to-server ack sequence number.
func (s *Stream) ClientAck() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.replay.ClientAck()
}

// Close flushes accepted outbound frames, sends {"type":"end"}, drains final state_ended
// events, stops the background WebSocket goroutine, and always calls DELETE /v1/streams/{id}.
// Concurrent or subsequent Close calls wait for the first Close (including DELETE) to finish (GO1).
func (s *Stream) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	isFirst := false
	s.closeOnce.Do(func() {
		isFirst = true
		s.mu.Lock()
		if s.state != StreamStateClosed && s.state != StreamStateFailed {
			s.state = StreamStateClosing
		}
		s.closed = true
		if !s.endReqClosed {
			s.endReqClosed = true
			close(s.endReqCh)
		}
		s.mu.Unlock()
	})

	if !isFirst {
		select {
		case <-s.closeDone:
			return s.closeErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	defer close(s.closeDone)

	var waitErr error
	select {
	case <-s.workerDone:
	case <-ctx.Done():
		waitErr = ctx.Err()
	}

	// GO1 & N12: Always attempt a single fast best-effort DELETE (<= 5s, no retry loop)
	// even if the caller's drain ctx expired.
	var (
		delCtx    context.Context
		cancelDel context.CancelFunc
	)
	if ctx.Err() != nil {
		delCtx, cancelDel = context.WithTimeout(context.Background(), DefaultEndDrainTimeout)
	} else {
		delCtx, cancelDel = context.WithTimeout(ctx, DefaultEndDrainTimeout)
	}
	defer cancelDel()
	delErr := s.client.deleteStreamOnce(delCtx, s.id)
	if delErr != nil {
		s.closeErr = delErr
	} else {
		s.closeErr = waitErr
	}
	return s.closeErr
}

type wsReadEvent struct {
	msgType int
	data    []byte
	err     error
}

func startWSReader(conn *websocket.Conn, pongTimeout time.Duration, cancel <-chan struct{}) (<-chan wsReadEvent, <-chan struct{}) {
	ch := make(chan wsReadEvent, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(ch)
		for {
			mt, data, err := conn.ReadMessage()
			if err == nil && pongTimeout > 0 {
				_ = conn.SetReadDeadline(time.Now().Add(pongTimeout))
			}
			select {
			case ch <- wsReadEvent{msgType: mt, data: data, err: err}:
			case <-cancel:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return ch, done
}

func (s *Stream) runLoop(initialConn *websocket.Conn) {
	defer close(s.workerDone)

	conn := initialConn
	readerCancel := make(chan struct{})
	readCh, readerDone := startWSReader(conn, s.client.pongTimeout, readerCancel)

	closeConn := func() {
		if readerCancel != nil {
			close(readerCancel)
			readerCancel = nil
		}
		if conn != nil {
			_ = conn.Close()
			conn = nil
		}
		if readerDone != nil {
			<-readerDone
			readerDone = nil
		}
		readCh = nil
	}

	defer func() {
		closeConn()
		s.mu.Lock()
		if s.state != StreamStateFailed {
			s.state = StreamStateClosed
		}
		s.closed = true
		termErr := s.streamErr
		finalEvents := s.engine.Finish("stream_ended")
		s.mu.Unlock()
		for _, ev := range finalEvents {
			s.events.push(ev)
		}
		s.events.close(termErr)
		s.results.close(termErr)
	}()

	ackTicker := time.NewTicker(DefaultAckInterval)
	defer ackTicker.Stop()

	pingTicker := time.NewTicker(s.client.pingInterval)
	defer pingTicker.Stop()

	var (
		lastSentAck       uint64
		imageBase         uint64
		ending            bool
		endTimer          *time.Timer
		endTimerC         <-chan time.Time
		reconnecting      bool
		reconnectDeadline time.Time
		lastAttachedAt    = time.Now()
		preDropServerAck  uint64
		preDropClientAck  uint64
		hasReplayed       bool
		replayedUpTo      uint64
	)
	defer func() {
		if endTimer != nil {
			endTimer.Stop()
		}
	}()

	closeCtx, cancelClose := context.WithCancel(context.Background())
	defer cancelClose()
	go func() {
		select {
		case <-s.endReqCh:
			cancelClose()
		case <-closeCtx.Done():
		}
	}()

	holdSecs := s.created.HoldSeconds
	if holdSecs < 1 {
		holdSecs = 1
	}

	endCh := s.endReqCh

	enterReconnect := func() {
		reconnecting = true
		// N4: If the connection stayed attached and healthy for at least hold_seconds,
		// grant a fresh reconnect budget even on an idle stream without ack progress.
		if !reconnectDeadline.IsZero() && !lastAttachedAt.IsZero() &&
			time.Since(lastAttachedAt) >= time.Duration(holdSecs)*time.Second {
			reconnectDeadline = time.Time{}
		}
		if reconnectDeadline.IsZero() {
			reconnectDeadline = time.Now().Add(time.Duration(holdSecs) * time.Second)
			s.mu.Lock()
			preDropServerAck = s.replay.ServerAck()
			preDropClientAck = s.replay.ClientAck()
			s.mu.Unlock()
		}
		s.transition(StreamStateReconnecting, nil)
	}

	for {
		if reconnecting {
			closeConn()
			if ending {
				s.transition(StreamStateClosed, nil)
				return
			}
			if reconnectDeadline.IsZero() {
				reconnectDeadline = time.Now().Add(time.Duration(holdSecs) * time.Second)
				s.mu.Lock()
				preDropServerAck = s.replay.ServerAck()
				preDropClientAck = s.replay.ClientAck()
				s.mu.Unlock()
			}
			s.transition(StreamStateReconnecting, nil)

			var (
				attempt     uint
				reconnected bool
				cleanEnded  bool
				fatalErr    error
			)

			for time.Now().Before(reconnectDeadline) {
				attempt++
				shift := attempt
				if shift > 5 {
					shift = 5
				}
				backoff := time.Duration(100*(1<<shift)) * time.Millisecond
				if backoff > 3*time.Second {
					backoff = 3 * time.Second
				}
				remaining := time.Until(reconnectDeadline)
				if remaining <= 0 {
					break
				}
				if backoff > remaining {
					backoff = remaining
				}

				sleepTimer := time.NewTimer(backoff)
				select {
				case <-sleepTimer.C:
				case <-endCh:
					sleepTimer.Stop()
					ending = true
					endCh = nil
				}
				if ending || !time.Now().Before(reconnectDeadline) {
					break
				}

				s.mu.Lock()
				clientAck := s.replay.ClientAck()
				s.mu.Unlock()

				attachURL, err := buildWSAttachURL(s.created.WSURL, s.created.Token, clientAck, imageBase, uint64(time.Since(s.started).Milliseconds()))
				if err != nil {
					fatalErr = err
					break
				}

				// P12 & P17: Enforce ws_connect (15s) capped by remaining hold deadline.
				dialTimeout := DefaultWSConnectTimeout
				if rem := time.Until(reconnectDeadline); rem < dialTimeout {
					dialTimeout = rem
				}
				if dialTimeout <= 0 {
					break
				}
				dialCtx, cancelDial := context.WithTimeout(closeCtx, dialTimeout)
				newConn, resp, dialErr := dialWSWithCancel(dialCtx, s.client.dialer, attachURL)
				cancelDial()
				if dialErr != nil {
					if closeCtx.Err() != nil {
						ending = true
						endCh = nil
						break
					}
					if resp != nil {
						body, _ := io.ReadAll(resp.Body)
						_ = resp.Body.Close()
						if isFatalHTTPStatus(resp.StatusCode) {
							fatalErr = ParseHTTPError(resp.StatusCode, string(body))
							break
						}
					}
					continue
				}
				if closeCtx.Err() != nil {
					_ = newConn.Close()
					ending = true
					endCh = nil
					break
				}

				// Wait for the server's initial ack (or permanent close code).
				readWait := DefaultWSConnectTimeout
				if rem := time.Until(reconnectDeadline); rem < readWait {
					readWait = rem
				}
				if readWait <= 0 {
					_ = newConn.Close()
					break
				}
				_ = newConn.SetReadDeadline(time.Now().Add(readWait))
				stopRead := context.AfterFunc(closeCtx, func() {
					_ = newConn.SetReadDeadline(time.Now())
				})
				var (
					msg       *ServerMsg
					retryConn bool
				)
				for {
					mt, data, readErr := newConn.ReadMessage()
					if readErr != nil {
						stopRead()
						_ = newConn.Close()
						if closeCtx.Err() != nil {
							ending = true
							endCh = nil
							break
						}
						var ce *websocket.CloseError
						if errors.As(readErr, &ce) {
							action := ClassifyCloseCode(ce.Code)
							if action == CloseActionCleanEnd {
								reconnected = true
								cleanEnded = true
								break
							}
							if !action.Retryable() {
								fatalErr = closeErrorToAPIError(ce)
								break
							}
						}
						retryConn = true
						break
					}
					if mt != websocket.TextMessage {
						stopRead()
						_ = newConn.Close()
						fatalErr = fmt.Errorf("%w: expected text message on reattach, got opcode %d", ErrProtocol, mt)
						break
					}
					parsed, parseErr := ParseServerMsg(data)
					if parseErr != nil {
						stopRead()
						_ = newConn.Close()
						fatalErr = parseErr
						break
					}
					if parsed.Type == ServerMsgTypeUnknown {
						continue
					}
					msg = parsed
					stopRead()
					break
				}
				if ending || cleanEnded || fatalErr != nil {
					break
				}
				if retryConn || msg == nil {
					continue
				}
				_ = newConn.SetReadDeadline(time.Time{})

				switch msg.Type {
				case "ack":
					s.mu.Lock()
					s.replay.ApplyServerAck(msg.Seq)
					newServerAck := s.replay.ServerAck()
					frames := s.replay.FramesFrom(msg.Seq)
					s.mu.Unlock()

					var (
						maxSeq    uint64
						hasMaxSeq bool
						sendOK    = true
					)
					for _, f := range frames {
						enc, encErr := EncodeV2FrameAt(f.Seq, f.VP9, f.TMS)
						if encErr != nil {
							fatalErr = fmt.Errorf("cannot replay VP9 frame %d: %w", f.Seq, encErr)
							sendOK = false
							break
						}
						if err := writeWithDeadline(newConn, websocket.BinaryMessage, enc); err != nil {
							sendOK = false
							break
						}
						maxSeq = f.Seq
						hasMaxSeq = true
					}
					if sendOK {
						if hasMaxSeq && (!hasReplayed || maxSeq > replayedUpTo) {
							replayedUpTo = maxSeq
							hasReplayed = true
						}
						configureWSKeepalive(newConn, s.client.pongTimeout)
						conn = newConn
						readerCancel = make(chan struct{})
						readCh, readerDone = startWSReader(conn, s.client.pongTimeout, readerCancel)
						lastAttachedAt = time.Now()
						// P3: Only reset reconnectDeadline if server_ack made forward progress!
						if newServerAck > preDropServerAck {
							reconnectDeadline = time.Time{}
						}
						s.transition(StreamStateOpen, nil)
						reconnected = true
					} else {
						_ = newConn.Close()
					}
				case "ended":
					_ = newConn.Close()
					reconnected = true
					cleanEnded = true
				default:
					_ = newConn.Close()
					fatalErr = fmt.Errorf("%w: unexpected message type %q on reattach", ErrProtocol, msg.Type)
				}

				if reconnected || fatalErr != nil {
					break
				}
			}

			if ending {
				s.transition(StreamStateClosed, nil)
				return
			}
			if fatalErr != nil {
				s.transition(StreamStateFailed, fatalErr)
				return
			}
			if cleanEnded {
				s.transition(StreamStateClosed, nil)
				return
			}
			if !reconnected {
				s.transition(StreamStateFailed, fmt.Errorf("%w: failed to reconnect within hold_seconds (%ds)", ErrTransport, holdSecs))
				return
			}
			reconnecting = false
		}

		// When ending, outbound frames have already been flushed.
		var outboundNotify <-chan struct{}
		if !ending {
			outboundNotify = s.outbound.notify
		}

		select {
		case <-endCh:
			ending = true
			endCh = nil
			s.transition(StreamStateClosing, nil)

			// P11: Flush all accepted outbound frames before sending {"type":"end"}.
			if conn != nil {
				pending := s.outbound.drainAll()
				flushOK := true
				for _, cmd := range pending {
					if cmd.seq != nil && hasReplayed && *cmd.seq <= replayedUpTo {
						continue
					}
					if err := writeWithDeadline(conn, websocket.BinaryMessage, cmd.encoded); err != nil {
						flushOK = false
						break
					}
				}
				if !flushOK {
					s.transition(StreamStateFailed, fmt.Errorf("%w: failed to flush frames", ErrTransport))
					return
				}
				if payload, err := json.Marshal(NewClientEnd()); err == nil {
					if err := writeWithDeadline(conn, websocket.TextMessage, payload); err != nil {
						s.transition(StreamStateFailed, fmt.Errorf("%w: failed to send end", ErrTransport))
						return
					}
				}
			}
			if endTimer == nil {
				endTimer = time.NewTimer(DefaultEndDrainTimeout)
				endTimerC = endTimer.C
			}

		case <-endTimerC:
			s.transition(StreamStateClosed, nil)
			return

		case <-ackTicker.C:
			if ending || conn == nil {
				continue
			}
			s.mu.Lock()
			curAck := s.replay.ClientAck()
			s.mu.Unlock()
			if curAck > lastSentAck {
				payload, err := json.Marshal(NewClientAck(curAck))
				if err == nil {
					if err := writeWithDeadline(conn, websocket.TextMessage, payload); err != nil {
						enterReconnect()
					} else {
						lastSentAck = curAck
					}
				}
			}

		case <-pingTicker.C:
			if ending || conn == nil {
				continue
			}
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(DefaultWSWriteTimeout)); err != nil {
				enterReconnect()
			}

		case <-outboundNotify:
			cmd, ok := s.outbound.pop()
			if !ok || conn == nil {
				continue
			}
			// Skip queued frames already transmitted by reconnect replay.
			if cmd.seq != nil && hasReplayed && *cmd.seq <= replayedUpTo {
				continue
			}
			if cmd.seq == nil {
				imageBase++
			}
			if err := writeWithDeadline(conn, websocket.BinaryMessage, cmd.encoded); err != nil {
				enterReconnect()
			}

		case ev, ok := <-readCh:
			if !ok {
				if ending {
					s.transition(StreamStateFailed, fmt.Errorf("%w: connection lost during drain", ErrTransport))
					return
				}
				enterReconnect()
				continue
			}
			if ev.err != nil {
				if ending && !websocket.IsCloseError(ev.err, websocket.CloseNormalClosure) {
					s.transition(StreamStateFailed, fmt.Errorf("%w: connection lost during drain: %v", ErrTransport, ev.err))
					return
				}
				var ce *websocket.CloseError
				if errors.As(ev.err, &ce) {
					action := ClassifyCloseCode(ce.Code)
					if action == CloseActionCleanEnd {
						s.transition(StreamStateClosed, nil)
						return
					}
					if action.Retryable() {
						enterReconnect()
						continue
					}
					s.transition(StreamStateFailed, closeErrorToAPIError(ce))
					return
				}
				enterReconnect()
				continue
			}

			if ev.msgType != websocket.TextMessage {
				continue
			}
			// P2: Strictly validate incoming server JSON; fail stream on malformed message.
			msg, err := ParseServerMsg(ev.data)
			if err != nil {
				s.transition(StreamStateFailed, err)
				return
			}
			switch msg.Type {
			case "ack":
				s.mu.Lock()
				s.replay.ApplyServerAck(msg.Seq)
				newServerAck := s.replay.ServerAck()
				s.mu.Unlock()
				if !reconnectDeadline.IsZero() && newServerAck > preDropServerAck {
					reconnectDeadline = time.Time{}
				}
			case "dropped":
				s.mu.Lock()
				if s.droppedFrames == nil {
					s.droppedFrames = make(map[string]uint64)
				}
				s.droppedFrames[msg.Reason] += msg.Count
				s.mu.Unlock()
			case "result":
				input := msg.Seq
				if msg.ClientSeq != nil {
					input = *msg.ClientSeq
				}
				s.mu.Lock()
				tMS, haveTime := s.timestamps[input]
				s.mu.Unlock()
				if !haveTime {
					tMS = uint64(time.Since(s.started).Milliseconds())
				}
				t := float64(tMS) / 1000
				var errPtr *string
				if len(msg.Error) > 0 && string(msg.Error) != "null" {
					var sErr string
					if err := json.Unmarshal(msg.Error, &sErr); err == nil {
						errPtr = &sErr
					} else {
						raw := string(msg.Error)
						errPtr = &raw
					}
				}
				answers := msg.Answers
				if answers == nil {
					answers = []Answer{}
				}
				fr := &FrameResult{
					ClientSeq: msg.ClientSeq,
					Seq:       msg.Seq,
					T:         t,
					Answers:   answers,
					Error:     errPtr,
					LatencyMS: msg.LatencyMS,
				}

				s.mu.Lock()
				// P2: Validate every answer value type matches its declared Question Kind.
				for _, ans := range answers {
					if kindErr := s.engine.ValidateAnswerKind(ans); kindErr != nil {
						s.mu.Unlock()
						s.transition(StreamStateFailed, kindErr)
						return
					}
				}
				// P4: Drop duplicate results (seq < client_ack) BEFORE filter evaluation & delivery.
				if msg.Seq < s.replay.ClientAck() {
					s.mu.Unlock()
					continue
				}
				s.replay.RecordResultReceived(msg.Seq)
				newClientAck := s.replay.ClientAck()
				emitted := s.engine.ProcessFrame(fr)
				s.mu.Unlock()

				// P3: Reset persistent hold deadline only on genuine forward progress.
				if !reconnectDeadline.IsZero() && newClientAck > preDropClientAck {
					reconnectDeadline = time.Time{}
				}

				for _, sev := range emitted {
					s.events.push(sev)
				}
				s.results.push(fr)
			case "ended":
				if endTimer != nil {
					endTimer.Stop()
				}
				s.transition(StreamStateClosed, nil)
				return
			case ServerMsgTypeUnknown:
				// N7: Ignore forward-compatible unrecognized server message types cleanly.
			}
		}
	}
}

func isFatalHTTPStatus(status int) bool {
	return status >= 400 && !IsHTTPRetryStatus(status)
}

func closeErrorToAPIError(ce *websocket.CloseError) *APIError {
	msg := ce.Text
	if msg == "" {
		msg = fmt.Sprintf("WebSocket closed with code %d", ce.Code)
	}
	errType, retryable := ErrorTypeFromWSClose(ce.Code)
	return &APIError{
		WSCode:    ce.Code,
		Code:      ErrorCodeFromWSClose(ce.Code),
		Type:      errType,
		Message:   msg,
		retryable: retryable,
	}
}
