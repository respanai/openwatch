package openwatch

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"sync"
	"time"

	"github.com/Eyevinn/hls-m3u8/m3u8"
	"github.com/gorilla/websocket"
)

type relayUnit struct {
	data  []byte
	pts   uint64
	flags byte
}

// An explicit encoding echo separates compressed inputs from VP9. Never
// transmit a packet to a gateway which hasn't negotiated this protocol.
func (c *Client) watchCompressed(ctx context.Context, encoding string, next func() (relayUnit, error), stopInput func(), cfg StreamConfig, cb func(*FrameResult) error) error {
	created, err := c.CreateStream(ctx, cfg)
	if err != nil {
		return err
	}
	defer c.discardStream(created.ID)
	addr, err := buildWSAttachURL(created.WSURL, created.Token, 0, 0, 0)
	if err != nil {
		return err
	}
	addr += fmt.Sprintf("&encoding=%s&fps=5&res=%d", encoding, cfg.Res)
	ws, _, err := dialWSWithCancel(ctx, c.dialer, addr)
	if err != nil {
		return fmt.Errorf("%w: cannot attach compressed input", ErrTransport)
	}
	defer ws.Close()
	stop := context.AfterFunc(ctx, func() { ws.Close() })
	defer stop()
	ws.SetReadLimit(maxSegment)
	read := func() ([]byte, error) {
		ws.SetReadDeadline(time.Now().Add(c.pongTimeout))
		kind, data, err := ws.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("%w: compressed stream disconnected", ErrTransport)
		}
		if kind != websocket.TextMessage {
			return nil, fmt.Errorf("%w: expected JSON message", ErrProtocol)
		}
		return data, nil
	}
	line, err := read()
	if err != nil {
		return err
	}
	if err := validateRelayHello(line, encoding); err != nil {
		return err
	}
	return runRelay(ctx, ws, read, next, stopInput, newVideoResults(cfg, cb))
}

func validateRelayHello(line []byte, encoding string) error {
	msg, err := parseServerMsg(line)
	if err != nil {
		return err
	}
	var hello struct {
		Encoding string
		Next     *uint64 `json:"input_next"`
	}
	if msg.Type != "ack" || msg.Seq != 0 || json.Unmarshal(line, &hello) != nil || hello.Encoding != encoding || hello.Next == nil || *hello.Next != 0 {
		return fmt.Errorf("%w: gateway did not accept %s", ErrProtocol, encoding)
	}
	return nil
}

func (u relayUnit) packet(index uint64) ([]byte, error) {
	if len(u.data) == 0 || len(u.data) > maxSegment {
		return nil, fmt.Errorf("%w: invalid compressed packet size", ErrInvalidConfig)
	}
	data := make([]byte, 17+len(u.data))
	binary.BigEndian.PutUint64(data, index)
	binary.BigEndian.PutUint64(data[8:], u.pts)
	data[16] = u.flags
	copy(data[17:], u.data)
	return data, nil
}

func runRelay(ctx context.Context, ws *websocket.Conn, read func() ([]byte, error), next func() (relayUnit, error), stopInput func(), results videoResults) error {
	// Source reads may block on camera traffic or HLS refresh. Keep receiving
	// and acknowledging results independently, with one outstanding input.
	type inbound struct {
		data []byte
		err  error
	}
	type packet struct {
		unit relayUnit
		err  error
	}
	done := make(chan struct{})
	requests := make(chan struct{}, 1)
	inputs := make(chan packet, 1)
	messages := make(chan inbound)
	var wg sync.WaitGroup
	wg.Add(2)
	defer func() {
		close(done)
		stopInput()
		ws.Close()
		wg.Wait()
	}()
	go func() {
		defer wg.Done()
		for {
			data, err := read()
			select {
			case <-done:
				return
			case messages <- inbound{data, err}:
			}
			if err != nil {
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-done:
				return
			case <-requests:
			}
			unit, err := next()
			inputs <- packet{unit, err}
			if err != nil {
				return
			}
		}
	}()
	requests <- struct{}{}
	var index uint64
	var eof, pending bool
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case input := <-inputs:
			if input.err != nil && input.err != io.EOF {
				return input.err
			}
			eof = input.err == io.EOF
			ws.SetWriteDeadline(time.Now().Add(15 * time.Second))
			if eof {
				if err := ws.WriteJSON(newClientEnd()); err != nil {
					return err
				}
				continue
			}
			packet, err := input.unit.packet(index)
			if err != nil {
				return err
			}
			if err := ws.WriteMessage(websocket.BinaryMessage, packet); err != nil {
				return err
			}
			pending = true
			index++
		case response := <-messages:
			if response.err != nil {
				return response.err
			}
			msg, err := results.deliver(response.data)
			if err != nil {
				return err
			}
			if msg.Type == "ended" {
				if !eof {
					return fmt.Errorf("%w: premature stream end", ErrProtocol)
				}
				return nil
			}
			if msg.Type == "result" || msg.HasDropSeq {
				if msg.Seq == ^uint64(0) {
					return fmt.Errorf("%w: invalid result sequence", ErrProtocol)
				}
				ws.SetWriteDeadline(time.Now().Add(15 * time.Second))
				if err := ws.WriteJSON(newClientAck(msg.Seq + 1)); err != nil {
					return err
				}
			}
			if msg.Type != serverMsgTypeUnknown {
				continue
			}
			var ack struct {
				Type string
				Next json.RawMessage
			}
			if json.Unmarshal(response.data, &ack) == nil && ack.Type == "input_ack" {
				next, err := parseStrictUint64(ack.Next, "next")
				if err != nil || !pending || next != index {
					return fmt.Errorf("%w: invalid input acknowledgement", ErrProtocol)
				}
				pending = false
				requests <- struct{}{}
			}
		}
	}
}

type hlsSegment struct {
	uri   string
	flags byte
}
type hlsPlaylist struct {
	variant  string
	init     string
	seq      uint64
	segments []hlsSegment
	done     bool
	refresh  time.Duration
}

func parseHLS(data []byte) (hlsPlaylist, error) {
	var p hlsPlaylist
	bad := fmt.Errorf("%w: invalid or unsupported HLS playlist", ErrProtocol)
	parsed, _, err := m3u8.DecodeFrom(bytes.NewReader(data), true)
	if err != nil {
		return p, bad
	}
	switch list := parsed.(type) {
	case *m3u8.MasterPlaylist:
		for _, v := range list.Variants {
			if v.URI != "" && !v.Iframe {
				p.variant = v.URI
				return p, nil
			}
		}
	case *m3u8.MediaPlaylist:
		p.seq, p.done = list.SeqNo, list.Closed
		p.refresh = time.Duration(max(1, min(30, list.TargetDuration))) * time.Second / 2
		if list.Map != nil {
			if list.Map.Limit != 0 {
				return p, bad
			}
			p.init = list.Map.URI
		}
		for _, key := range list.Keys {
			if key.Method != "NONE" {
				return p, bad
			}
		}
		for _, seg := range list.GetAllSegments() {
			if seg.Gap || seg.Limit != 0 {
				return p, bad
			}
			for _, key := range seg.Keys {
				if key.Method != "NONE" {
					return p, bad
				}
			}
			if seg.Map != nil {
				if seg.Map.Limit != 0 || p.init != "" && seg.Map.URI != p.init {
					return p, bad
				}
				p.init = seg.Map.URI
			}
			var flags byte
			if seg.Discontinuity {
				flags = 4
			}
			p.segments = append(p.segments, hlsSegment{seg.URI, flags})
		}
		if len(p.segments) > 0 {
			return p, nil
		}
	}
	return p, bad
}

func (c *Client) watchHLS(ctx context.Context, base *url.URL, source io.Reader, cfg StreamConfig, cb func(*FrameResult) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	fetch := func(ref string, limit int) ([]byte, *url.URL, error) {
		u, err := base.Parse(ref)
		if err != nil || base.Scheme == "https" && u.Scheme != "https" {
			return nil, nil, fmt.Errorf("%w: invalid HLS link", ErrInvalidConfig)
		}
		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		resp, err := sourceGET(reqCtx, u)
		if err != nil {
			return nil, nil, err
		}
		defer resp.Body.Close()
		data, err := readLimited(resp.Body, limit)
		return data, u, err
	}
	data, err := readLimited(source, 1<<20)
	if err != nil {
		return err
	}
	p, err := parseHLS(data)
	if err != nil {
		return err
	}
	if p.variant != "" {
		data, base, err = fetch(p.variant, 1<<20)
		if err != nil {
			return err
		}
		p, err = parseHLS(data)
		if err != nil || p.variant != "" {
			return fmt.Errorf("%w: invalid HLS variant", ErrProtocol)
		}
	}
	encoding := "mpegts"
	if p.init != "" {
		encoding = "fmp4"
	}
	var init string
	seq := p.seq
	next := func() (relayUnit, error) {
		for {
			if p.init != init {
				data, _, err := fetch(p.init, maxSegment)
				init = p.init
				return relayUnit{data: data, flags: 2}, err
			}
			if seq < p.seq {
				return relayUnit{}, fmt.Errorf("%w: HLS segment gap", ErrProtocol)
			}
			if i := seq - p.seq; i < uint64(len(p.segments)) {
				segment := p.segments[i]
				seq++
				data, _, err := fetch(segment.uri, maxSegment)
				return relayUnit{data: data, flags: segment.flags}, err
			}
			if p.done {
				return relayUnit{}, io.EOF
			}
			select {
			case <-ctx.Done():
				return relayUnit{}, ctx.Err()
			case <-time.After(p.refresh):
			}
			data, _, err := fetch("", 1<<20)
			if err != nil {
				return relayUnit{}, err
			}
			p, err = parseHLS(data)
			if err != nil {
				return relayUnit{}, err
			}
			if p.variant != "" || (p.init != "") != (encoding == "fmp4") {
				return relayUnit{}, fmt.Errorf("%w: HLS encoding changed", ErrProtocol)
			}
		}
	}
	return c.watchCompressed(ctx, encoding, next, cancel, cfg, cb)
}
