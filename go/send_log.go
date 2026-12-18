package openwatch

import (
	"fmt"
	"time"
)

// The stream lock protects sequence assignment and replay insertion together.
type sendLog struct {
	replay       *replayBuffer
	nextImageSeq uint64
	started      time.Time
	lastMS       uint64
	timestamps   map[uint64]uint64
}

func newSendLog(replay *replayBuffer) sendLog {
	return sendLog{replay: replay, started: time.Now(), timestamps: make(map[uint64]uint64)}
}

func (s *sendLog) recordTime(seq, tMS uint64) {
	s.lastMS = tMS
	s.timestamps[seq] = tMS
	if seq >= defaultMaxBufferFrames {
		delete(s.timestamps, seq-defaultMaxBufferFrames)
	}
}

func (s *sendLog) vp9(vp9 []byte, timestamp *uint64) (uint64, []byte, error) {
	if s.nextImageSeq > 0 {
		return 0, nil, fmt.Errorf("%w: cannot mix images and VP9 on one stream", ErrInvalidConfig)
	}
	tMS := uint64(time.Since(s.started).Milliseconds())
	if timestamp != nil {
		tMS = *timestamp
	} else if len(s.timestamps) != 0 {
		tMS = max(tMS, s.lastMS+1)
	}
	if len(s.timestamps) != 0 && tMS <= s.lastMS {
		return 0, nil, fmt.Errorf("%w: t_ms must strictly increase", ErrInvalidConfig)
	}
	seq, err := s.replay.pushAt(vp9, tMS)
	if err != nil {
		return 0, nil, err
	}
	s.recordTime(seq, tMS)
	encoded := packFrame(seq, vp9, tMS)

	return seq, encoded, nil
}

func (s *sendLog) image() (uint64, error) {
	if s.nextImageSeq == 0 && len(s.timestamps) > 0 {
		return 0, fmt.Errorf("%w: cannot mix images and VP9 on one stream", ErrInvalidConfig)
	}
	seq := s.nextImageSeq
	s.nextImageSeq++
	s.recordTime(seq, s.elapsedMS())
	return seq, nil
}

func (s *sendLog) elapsedMS() uint64 { return uint64(time.Since(s.started).Milliseconds()) }

func (s *sendLog) resultTime(seq uint64) float64 {
	ms, ok := s.timestamps[seq]
	if !ok {
		ms = s.elapsedMS()
	}
	return float64(ms) / 1000
}
