package openwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gorilla/websocket"
)

// One worker owns the active socket, its reader and the replay watermark.
type streamWorker struct {
	*Stream
	conn         *websocket.Conn
	readerCancel chan struct{}
	readCh       <-chan wsReadEvent
	readerDone   <-chan struct{}
	imageBase    uint64
	reconnecting bool
	retryWindow  reconnectWindow
	hasReplayed  bool
	replayedUpTo uint64
}

func (w *streamWorker) detach() {
	if w.readerCancel != nil {
		close(w.readerCancel)
		w.readerCancel = nil
	}
	if w.conn != nil {
		_ = w.conn.Close()
		w.conn = nil
	}
	if w.readerDone != nil {
		<-w.readerDone
		w.readerDone = nil
	}
	w.readCh = nil
}

func (w *streamWorker) retry() {
	s := w.Stream
	w.reconnecting = true
	s.mu.Lock()
	w.retryWindow.begin(s.log.replay)
	s.mu.Unlock()
	s.transition(StreamStateReconnecting, nil)
}

func (w *streamWorker) reconnect(closeCtx context.Context) bool {
	s := w.Stream
	w.detach()
	next, last, err := s.resume(closeCtx, w.retryWindow.deadline, w.imageBase)
	if closeCtx.Err() != nil || (next == nil && err == nil) {
		if next != nil {
			_ = next.Close()
		}
		s.mu.Lock()
		pending := len(s.outbound) > 0 || s.log.replay.nextSeq > max(s.log.replay.ServerAck(), s.log.replay.ClientAck())
		s.mu.Unlock()
		if pending && closeCtx.Err() != nil {
			s.transition(StreamStateFailed, fmt.Errorf("%w: closed with undelivered frames", ErrTransport))
		} else {
			s.transition(StreamStateClosed, nil)
		}
		return false
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			err = fmt.Errorf("%w: failed to reconnect within hold_seconds (%s)", ErrTransport, w.retryWindow.hold)
		}
		s.transition(StreamStateFailed, err)
		return false
	}
	if last != nil && (!w.hasReplayed || *last > w.replayedUpTo) {
		w.replayedUpTo = *last
		w.hasReplayed = true
	}
	w.conn = next
	w.readerCancel = make(chan struct{})
	w.readCh, w.readerDone = startWSReader(w.conn, s.client.pongTimeout, w.readerCancel)
	w.retryWindow.attached(s.ServerAck())
	s.transition(StreamStateOpen, nil)
	w.reconnecting = false
	return true
}

func (w *streamWorker) write(cmd outboundCmd, deadline time.Time) error {
	if cmd.seq != nil && w.hasReplayed && *cmd.seq <= w.replayedUpTo {
		return nil
	}
	if cmd.seq == nil {
		w.imageBase++
	}
	if deadline.IsZero() {
		deadline = time.Now().Add(defaultWSWriteTimeout)
	}
	if err := w.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	return w.conn.WriteMessage(websocket.BinaryMessage, cmd.encoded)
}

func (w *streamWorker) sendEnd(deadline time.Time) error {
	if err := w.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	payload, err := json.Marshal(newClientEnd())
	if err != nil {
		return err
	}
	return w.conn.WriteMessage(websocket.TextMessage, payload)
}

func (s *Stream) runLoop(initialConn *websocket.Conn) {
	defer close(s.workerDone)
	w := streamWorker{Stream: s, conn: initialConn, readerCancel: make(chan struct{}), retryWindow: newReconnectWindow(int64(s.created.HoldSeconds))}
	w.readCh, w.readerDone = startWSReader(initialConn, s.client.pongTimeout, w.readerCancel)
	defer func() {
		w.detach()
		s.mu.Lock()
		if s.state != StreamStateFailed {
			s.state = StreamStateClosed
		}
		s.closed = true
		termErr := s.streamErr
		s.mu.Unlock()
		s.engineMu.Lock()
		finalEvents := s.engine.Finish("stream_ended")
		s.engineMu.Unlock()
		for _, ev := range finalEvents {
			s.events.push(&ev)
		}
		s.events.close(termErr)
		s.results.close(termErr)
	}()

	var lastSentAck uint64
	var endTimer *time.Timer
	var endTimerC <-chan time.Time
	var drainDeadline time.Time
	ackTicker := time.NewTicker(defaultAckInterval)
	defer ackTicker.Stop()

	pingTicker := time.NewTicker(s.client.pingInterval)
	defer pingTicker.Stop()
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

	endCh := s.endReqCh
	outbound := s.outbound
	for {
		if w.reconnecting && !w.reconnect(closeCtx) {
			return
		}
		if endTimer != nil && outbound != nil && len(outbound) == 0 {
			if err := w.sendEnd(drainDeadline); err != nil {
				s.transition(StreamStateFailed, fmt.Errorf("%w: failed to send end: %v", ErrTransport, err))
				return
			}
			outbound = nil
		}
		select {
		case <-endCh:
			endCh = nil
			drainDeadline = s.drainDeadline
			endTimer = time.NewTimer(time.Until(drainDeadline))
			endTimerC = endTimer.C
		case <-endTimerC:
			s.transition(StreamStateFailed, fmt.Errorf("%w: drain timed out", ErrTransport))
			return

		case <-ackTicker.C:
			if endTimer != nil {
				continue
			}
			s.mu.Lock()
			curAck := s.log.replay.ClientAck()
			s.mu.Unlock()
			if curAck > lastSentAck {
				payload, err := json.Marshal(newClientAck(curAck))
				if err == nil {
					if err := writeWithDeadline(w.conn, websocket.TextMessage, payload); err != nil {
						w.retry()
					} else {
						lastSentAck = curAck
					}
				}
			}

		case <-pingTicker.C:
			if endTimer != nil {
				continue
			}
			if err := w.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(defaultWSWriteTimeout)); err != nil {
				w.retry()
			}

		case cmd := <-outbound:
			if err := w.write(cmd, drainDeadline); err != nil {
				if endTimer != nil {
					s.transition(StreamStateFailed, fmt.Errorf("%w: failed to flush frame: %v", ErrTransport, err))
					return
				}
				w.retry()
			}
		case ev, ok := <-w.readCh:
			if !w.receive(ev, ok, endTimer != nil) {
				return
			}
		}
	}
}

func (w *streamWorker) receive(ev wsReadEvent, ok, ending bool) bool {
	s := w.Stream
	if !ok {
		if ending {
			s.transition(StreamStateFailed, fmt.Errorf("%w: connection lost during drain", ErrTransport))
			return false
		}
		w.retry()
		return true
	}
	if ev.err != nil {
		var ce *websocket.CloseError
		if errors.As(ev.err, &ce) {
			action := classifyCloseCode(ce.Code)
			if action == closeActionCleanEnd {
				s.transition(StreamStateClosed, nil)
				return false
			}
			if action.Retryable() && !ending {
				w.retry()
				return true
			}
			if !action.Retryable() {
				s.transition(StreamStateFailed, closeErrorToAPIError(ce))
				return false
			}
		}
		if ending {
			s.transition(StreamStateFailed, fmt.Errorf("%w: connection lost during drain: %v", ErrTransport, ev.err))
			return false
		}
		w.retry()
		return true
	}

	if ev.msgType != websocket.TextMessage {
		return true
	}
	// Strictly validate incoming server JSON; fail stream on malformed message.
	msg, err := parseServerMsg(ev.data)
	if err != nil {
		s.transition(StreamStateFailed, err)
		return false
	}
	switch msg.Type {
	case "ack":
		s.mu.Lock()
		s.log.replay.ApplyServerAck(msg.Seq)
		newServerAck := s.log.replay.ServerAck()
		s.mu.Unlock()
		w.retryWindow.progress(0, newServerAck)
	case "dropped":
		s.mu.Lock()
		if s.droppedFrames == nil {
			s.droppedFrames = make(map[string]uint64)
		}
		s.droppedFrames[msg.Reason] += msg.Count
		s.mu.Unlock()
	case "result":
		if err := w.deliver(msg); err != nil {
			s.transition(StreamStateFailed, err)
			return false
		}
	case "ended":
		s.transition(StreamStateClosed, nil)
		return false
	}
	return true
}

func (w *streamWorker) deliver(msg *serverMsg) error {
	s := w.Stream
	input := msg.Seq
	if msg.ClientSeq != nil {
		input = *msg.ClientSeq
	}
	s.mu.Lock()
	t := s.log.resultTime(input)
	s.mu.Unlock()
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
	// Validate every answer value type matches its declared Question Kind.
	for _, ans := range answers {
		if kindErr := s.engine.validateAnswerKind(ans); kindErr != nil {
			s.mu.Unlock()
			return kindErr
		}
	}
	// Drop duplicate results (seq < client_ack) BEFORE filter evaluation & delivery.
	if msg.Seq < s.log.replay.ClientAck() {
		s.mu.Unlock()
		return nil
	}
	s.log.replay.RecordResultReceived(msg.Seq)
	newClientAck := s.log.replay.ClientAck()
	s.mu.Unlock()
	s.engineMu.Lock()
	emitted := s.engine.ProcessFrame(fr)
	s.engineMu.Unlock()

	w.retryWindow.progress(newClientAck, 0)

	for _, sev := range emitted {
		s.events.push(&sev)
	}
	s.results.push(fr)
	return nil
}
