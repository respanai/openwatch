// Pipe FFmpeg's VP9 IVF output to stdin. See docs/local-vp9.md.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	openwatch "github.com/respanai/openwatch/go"
)

func main() {
	if err := run(context.Background(), os.Stdin); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, input io.Reader) error {
	key := os.Getenv("RESPAN_API_KEY")
	if key == "" {
		return errors.New("set RESPAN_API_KEY")
	}
	var header [32]byte
	if _, err := io.ReadFull(input, header[:]); err != nil {
		return fmt.Errorf("reading IVF header: %w", err)
	}
	if string(header[:12]) != "DKIF\x00\x00\x20\x00VP90" {
		return errors.New("expected VP9 in a standard IVF stream")
	}

	client, err := openwatch.NewClient(key, os.Getenv("OPENWATCH_BASE_URL"))
	if err != nil {
		return err
	}
	cfg := openwatch.NewStreamConfig(openwatch.Question{
		ID: "door", Text: "Is the door open?", Kind: openwatch.KindYesNo(),
	})
	cfg.FPS, cfg.Res = 5, 640
	stream, err := client.Connect(ctx, cfg, nil)
	if err != nil {
		return err
	}

	// Results may arrive later or less often than frames.
	done := make(chan error, 1)
	go func() {
		out := json.NewEncoder(os.Stdout)
		for {
			result, err := stream.ReceiveResult(ctx)
			if errors.Is(err, io.EOF) {
				done <- nil
				return
			}
			if err == nil {
				err = out.Encode(result)
			}
			if err != nil {
				done <- err
				return
			}
		}
	}()
	sendErr := sendFrames(input, stream)
	closeErr := stream.Close(ctx)
	return errors.Join(sendErr, closeErr, <-done)
}

func sendFrames(input io.Reader, stream *openwatch.Stream) error {
	var packet [12]byte // little-endian frame length followed by an 8-byte timestamp
	for {
		if _, err := io.ReadFull(input, packet[:]); err == io.EOF {
			return nil
		} else if err != nil {
			return fmt.Errorf("reading IVF packet header: %w", err)
		}
		size := binary.LittleEndian.Uint32(packet[:4])
		if size == 0 || size > openwatch.MaxVP9FrameBytes {
			return fmt.Errorf("invalid IVF packet size %d", size)
		}
		frame := make([]byte, size)
		if _, err := io.ReadFull(input, frame); err != nil {
			return fmt.Errorf("reading VP9 frame: %w", err)
		}
		if _, err := stream.SendVP9(frame); err != nil {
			return err
		}
	}
}
