package openwatch

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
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
	stream, err := attachStream(ctx, c, *created, engine)
	if err != nil {
		delCtx, cancel := context.WithTimeout(context.Background(), DefaultEndDrainTimeout)
		_ = c.DeleteStream(delCtx, created.ID)
		cancel()
		return nil, err
	}
	return stream, nil
}
