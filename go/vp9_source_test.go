package openwatch_test

import (
	"context"
	"io"
	"os"
	"testing"

	openwatch "github.com/respanai/openwatch/go"
)

func TestVP9SourceInvalid(t *testing.T) {
	if _, err := openwatch.NewVP9Source(context.Background(), "input", openwatch.VP9SourceOptions{FPS: -1}); err == nil {
		t.Fatal("negative fps accepted")
	}
}

func TestVP9SourceFile(t *testing.T) {
	path := os.Getenv("OPENWATCH_TEST_VIDEO")
	if path == "" {
		t.Skip("optional media integration fixture")
	}
	for _, mode := range []string{"auto", "gstreamer", "ffmpeg"} {
		t.Run(mode, func(t *testing.T) {
			s, err := openwatch.NewVP9Source(context.Background(), path, openwatch.VP9SourceOptions{Backend: mode})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if (mode == "ffmpeg") != (s.Backend() == "ffmpeg") {
				t.Fatal(s.Backend())
			}
			count := 0
			for {
				f, err := s.Next()
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if count == 0 {
					if ok, _ := openwatch.IsVP9Keyframe(f); !ok {
						t.Fatal("expected keyframe")
					}
				}
				count++
			}
			if count != 10 {
				t.Fatalf("got %d frames", count)
			}
		})
	}
}
