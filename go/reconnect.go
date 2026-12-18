package openwatch

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gorilla/websocket"
)

// A failed attempt retains the same hold deadline until an ack advances.
func (s *Stream) resume(ctx context.Context, deadline time.Time, imageBase uint64) (*websocket.Conn, *uint64, error) {
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for delay := 200 * time.Millisecond; ctx.Err() == nil; delay = min(2*delay, 3*time.Second) {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, nil, ctx.Err()
		}
		s.mu.Lock()
		clientAck := s.log.replay.ClientAck()
		s.mu.Unlock()
		url, err := buildWSAttachURL(s.created.WSURL, s.created.Token, clientAck, imageBase, s.log.elapsedMS())
		if err != nil {
			return nil, nil, err
		}
		conn, seq, err := connectAndAwaitAck(ctx, s.client, url, true)
		if err != nil {
			var api *APIError
			if errors.As(err, &api) {
				if (api.Status != 0 && isFatalHTTPStatus(api.Status)) || (api.WSCode != 0 && !classifyCloseCode(api.WSCode).Retryable()) {
					return nil, nil, err
				}
			} else if !errors.Is(err, ErrTransport) {
				return nil, nil, err
			}
			continue
		}
		if conn == nil {
			return nil, nil, nil
		}
		last, err := s.replayFrames(ctx, conn, seq, deadline)
		if err == nil && ctx.Err() == nil {
			configureWSKeepalive(conn, s.client.pongTimeout)
			return conn, last, nil
		}
		_ = conn.Close()
		if err != nil && !errors.Is(err, ErrTransport) {
			return nil, nil, err
		}
	}
	return nil, nil, ctx.Err()
}

func (s *Stream) replayFrames(ctx context.Context, conn *websocket.Conn, seq uint64, deadline time.Time) (*uint64, error) {
	s.mu.Lock()
	s.log.replay.ApplyServerAck(seq)
	frames := s.log.replay.FramesFrom(seq)
	s.mu.Unlock()
	if len(frames) == 0 {
		return nil, nil
	}
	for _, frame := range frames {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		encoded := packFrame(frame.Seq, frame.VP9, frame.TMS)
		var err error
		writeDeadline := time.Now().Add(defaultWSWriteTimeout)
		if deadline.Before(writeDeadline) {
			writeDeadline = deadline
		}
		if err = conn.SetWriteDeadline(writeDeadline); err == nil {
			err = conn.WriteMessage(websocket.BinaryMessage, encoded)
		}
		if err != nil {
			return nil, fmt.Errorf("%w: replay write: %w", ErrTransport, err)
		}
	}
	last := frames[len(frames)-1].Seq
	return &last, nil
}

type reconnectWindow struct {
	hold                   time.Duration
	deadline, lastAttached time.Time
	server, client         uint64
}

func newReconnectWindow(seconds int64) reconnectWindow {
	return reconnectWindow{hold: time.Duration(max(1, seconds)) * time.Second, lastAttached: time.Now()}
}

func (r *reconnectWindow) begin(replay *replayBuffer) {
	if r.deadline.IsZero() || time.Since(r.lastAttached) >= r.hold {
		r.deadline = time.Now().Add(r.hold)
		r.client, r.server = replay.ClientAck(), replay.ServerAck()
	}
}

func (r *reconnectWindow) attached(server uint64) {
	r.lastAttached = time.Now()
	r.progress(0, server)
}

func (r *reconnectWindow) progress(client, server uint64) {
	if client > r.client || server > r.server {
		r.deadline = time.Time{}
	}
}
