package openwatch

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
)

// Independent mock gateway fixtures. Only the public SDK crosses the wire.
type ClientMsg struct{ Type string }
type ServerMsg struct {
	Type      string   `json:"type"`
	Seq       uint64   `json:"seq"`
	Answers   []Answer `json:"answers,omitempty"`
	LatencyMS float64  `json:"latency_ms,omitempty"`
	Reason    string   `json:"reason,omitempty"`
	DurationS float64  `json:"duration_s,omitempty"`
}

const frameHeaderBytes = 16

type v2Frame struct {
	Seq, TMS uint64
	VP9      []byte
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

func DecodeV2Frame(payload []byte) (v2Frame, error) {
	if len(payload) <= frameHeaderBytes {
		return v2Frame{}, fmt.Errorf("%w: binary frame too short (%d bytes; expected > %d)", ErrInvalidVP9, len(payload), frameHeaderBytes)
	}
	vp9 := payload[frameHeaderBytes:]
	if _, err := ParseVP9Header(vp9); err != nil {
		return v2Frame{}, err
	}
	return v2Frame{Seq: binary.BigEndian.Uint64(payload[:8]), TMS: binary.BigEndian.Uint64(payload[8:16]), VP9: vp9}, nil
}
