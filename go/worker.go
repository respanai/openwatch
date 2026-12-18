package openwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gorilla/websocket"
)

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

			next, last, err := s.resume(closeCtx, reconnectDeadline, imageBase)
			if closeCtx.Err() != nil || (next == nil && err == nil) {
				if next != nil {
					_ = next.Close()
				}
				s.transition(StreamStateClosed, nil)
				return
			}
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					err = fmt.Errorf("%w: failed to reconnect within hold_seconds (%ds)", ErrTransport, holdSecs)
				}
				s.transition(StreamStateFailed, err)
				return
			}
			if last != nil && (!hasReplayed || *last > replayedUpTo) {
				replayedUpTo = *last
				hasReplayed = true
			}
			conn = next
			readerCancel = make(chan struct{})
			readCh, readerDone = startWSReader(conn, s.client.pongTimeout, readerCancel)
			lastAttachedAt = time.Now()
			if s.ServerAck() > preDropServerAck {
				reconnectDeadline = time.Time{}
			}
			s.transition(StreamStateOpen, nil)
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
				s.mu.Unlock()
				s.engineMu.Lock()
				emitted := s.engine.ProcessFrame(fr)
				s.engineMu.Unlock()

				// P3: Reset persistent hold deadline only on genuine forward progress.
				if !reconnectDeadline.IsZero() && newClientAck > preDropClientAck {
					reconnectDeadline = time.Time{}
				}

				for _, sev := range emitted {
					s.events.push(&sev)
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
