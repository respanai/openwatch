package openwatch

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// VP9SourceOptions configures a local file or RTSP encoder. Zero values select defaults.
type VP9SourceOptions struct {
	Backend string // auto (default), gstreamer, ffmpeg
	FPS     int    // 5
	Res     int    // maximum edge in pixels, 640
	Keyint  int    // two seconds
}

// VP9Source yields raw VP9 frames in order. Use one reader and defer Close.
// Cancel the context passed to NewVP9Source to interrupt a pending read.
type VP9Source struct {
	cmd     *exec.Cmd
	output  io.ReadCloser
	first   []byte
	backend string
}

// NewVP9Source opens the encoder and checks its first frame before committing to it.
func NewVP9Source(ctx context.Context, input string, opts VP9SourceOptions) (*VP9Source, error) {
	if opts.FPS == 0 {
		opts.FPS = 5
	}
	if opts.Res == 0 {
		opts.Res = 640
	}
	if opts.Keyint == 0 {
		opts.Keyint = 2 * opts.FPS
	}
	if input == "" || strings.ContainsRune(input, 0) || opts.FPS < 1 || opts.FPS > 240 ||
		opts.Res < 64 || opts.Res > 8192 || opts.Keyint < 1 || opts.Keyint > 65535 {
		return nil, errors.New("invalid VP9 source or capture settings")
	}
	switch opts.Backend {
	case "", "auto", "gstreamer", "ffmpeg":
	default:
		return nil, errors.New("invalid VP9 source backend")
	}
	fps, res, gop := strconv.Itoa(opts.FPS), strconv.Itoa(opts.Res), strconv.Itoa(opts.Keyint)
	var gstErr error
	if opts.Backend != "ffmpeg" {
		worker := os.Getenv("OPENWATCH_MEDIA_BIN")
		if worker == "" {
			worker = "openwatch-gst-vp9"
		}
		cmd := exec.CommandContext(ctx, worker, fps, res, gop, input)
		src, err := startVP9Source(cmd, "gstreamer")
		if err == nil || opts.Backend == "gstreamer" {
			return src, err
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		gstErr = err
	}
	args := []string{"-nostdin", "-v", "error"}
	if strings.HasPrefix(input, "rtsp://") || strings.HasPrefix(input, "rtsps://") {
		args = append(args, "-rtsp_transport", "tcp", "-timeout", "15000000", "-i", input)
	} else {
		args = append(args, "-i", "file:"+input)
	}
	scale := fmt.Sprintf("fps=%s,scale='min(%s,iw)':'min(%s,ih)':force_original_aspect_ratio=decrease:force_divisible_by=2", fps, res, res)
	args = append(args, "-an", "-vf", scale, "-pix_fmt", "yuv420p", "-c:v", "libvpx-vp9", "-g", gop,
		"-deadline", "realtime", "-cpu-used", "8", "-lag-in-frames", "0", "-auto-alt-ref", "0", "-flush_packets", "1", "-f", "ivf", "pipe:1")
	src, err := startVP9Source(exec.CommandContext(ctx, "ffmpeg", args...), "ffmpeg")
	if err != nil {
		return nil, errors.Join(gstErr, err)
	}
	return src, nil
}

func startVP9Source(cmd *exec.Cmd, backend string) (*VP9Source, error) {
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err = cmd.Start(); err != nil {
		out.Close()
		return nil, fmt.Errorf("start %s: %w", backend, err)
	}
	src := &VP9Source{cmd: cmd, output: out, backend: backend}
	var header [32]byte
	if _, err = io.ReadFull(out, header[:]); err == nil && string(header[:12]) == "DKIF\x00\x00\x20\x00VP90" {
		src.first, err = src.readFrame(true)
		if err == nil {
			return src, nil
		}
	}
	src.Close()
	return nil, fmt.Errorf("%s failed to produce an initial VP9 keyframe", backend)
}

func (s *VP9Source) readFrame(first bool) ([]byte, error) {
	var packet [12]byte
	if _, err := io.ReadFull(s.output, packet[:]); err != nil {
		return nil, err
	}
	size := binary.LittleEndian.Uint32(packet[:4])
	if size == 0 || size > MaxVP9FrameBytes {
		return nil, errors.New("invalid VP9 IVF frame size")
	}
	frame := make([]byte, size)
	if _, err := io.ReadFull(s.output, frame); err != nil {
		return nil, io.ErrUnexpectedEOF
	}
	info, err := ParseVP9Header(frame)
	if err != nil {
		return nil, err
	}
	if first && !info.IsKeyframe {
		return nil, errors.New("expected initial VP9 keyframe")
	}
	return frame, nil
}

// Backend reports which encoder produced the initial keyframe.
func (s *VP9Source) Backend() string { return s.backend }

// Next returns one frame, or io.EOF when a file ends normally.
func (s *VP9Source) Next() ([]byte, error) {
	if s.cmd == nil {
		return nil, io.EOF
	}
	if s.first != nil {
		frame := s.first
		s.first = nil
		return frame, nil
	}
	frame, err := s.readFrame(false)
	if err == io.EOF {
		cmd := s.cmd
		s.cmd = nil
		if exit := cmd.Wait(); exit != nil {
			return nil, fmt.Errorf("%s capture failed: %w", s.backend, exit)
		}
	} else if err != nil {
		s.Close()
	}
	return frame, err
}

// Close stops the local encoder and reaps it, including after early loop exit.
func (s *VP9Source) Close() error {
	if s.cmd != nil {
		_ = s.cmd.Process.Kill()
		_ = s.cmd.Wait()
		s.cmd = nil
	}
	return nil
}
