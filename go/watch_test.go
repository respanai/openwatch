package openwatch

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestMultipartPartRetry(t *testing.T) {
	const payload = "sample-file"
	filename := t.TempDir() + "/sample.mp4"
	if err := os.WriteFile(filename, []byte(payload), 0600); err != nil {
		t.Fatal(err)
	}
	attempts := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Error("missing authorization")
		}
		switch r.URL.Path {
		case "/v1/streams/videos":
			w.WriteHeader(413)
		case "/v1/streams/videos/uploads":
			fmt.Fprint(w, `{"id":"test","min_part_bytes":6,"max_parts":2}`)
		case "/v1/streams/videos/uploads/test/parts/1", "/v1/streams/videos/uploads/test/parts/2":
			data, err := io.ReadAll(r.Body)
			if err != nil || int64(len(data)) != r.ContentLength {
				t.Errorf("bad part %s: %v", r.URL.Path, err)
			}
			attempts = append(attempts, string(data))
			if len(attempts) == 1 {
				w.WriteHeader(400)
				fmt.Fprint(w, `{"error":"part_failed"}`)
				return
			}
			fmt.Fprint(w, "{}")
		case "/v1/streams/videos/uploads/test:complete":
			fmt.Fprint(w, `{"status":"processing"}`)
		case "/v1/streams/videos/test":
			fmt.Fprint(w, `{"status":"done"}`)
		case "/v1/streams/videos/test/results":
			fmt.Fprint(w, `{"data":[],"next_after":0,"has_more":false}`)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c, err := NewClient("test-key", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg := NewStreamConfig(Question{ID: "a", Text: "Is it open?", Kind: KindYesNo()})
	if err = c.Watch(context.Background(), filename, cfg, func(*FrameResult) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(attempts, ","); got != "sample,sample,-file" {
		t.Errorf("replayed %s", got)
	}
}

func TestWatchRejectSourceRedirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("source received API key")
		}
		if r.URL.Path != "/clip" {
			t.Error("redirect followed")
		}
		http.Redirect(w, r, "/other", 307)
	}))
	defer server.Close()
	c, err := NewClient("secret", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg := NewStreamConfig(Question{ID: "a", Text: "Is it open?", Kind: KindYesNo()})
	err = c.Watch(context.Background(), server.URL+"/clip", cfg, func(*FrameResult) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "307") {
		t.Fatalf("unexpected redirect response: %v", err)
	}
}

func TestWatchFileSkipsDroppedFrame(t *testing.T) {
	const payload = `{"type":"result","seq":0,"video_ms":0,"answers":[]}
{"type":"dropped","seq":1,"count":1,"reason":"backpressure"}
{"type":"result","seq":2,"video_ms":400,"answers":[]}
{"type":"ended"}
`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, payload)
	}))
	defer server.Close()
	c, err := NewClient("test", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	filename := t.TempDir() + "/clip.mp4"
	if err = os.WriteFile(filename, []byte("clip"), 0600); err != nil {
		t.Fatal(err)
	}
	var seq []uint64
	err = c.Watch(context.Background(), filename, "Visible?", func(result *FrameResult) error {
		seq = append(seq, result.Seq)
		return nil
	})
	if err != nil || len(seq) != 2 || seq[0] != 0 || seq[1] != 2 {
		t.Fatalf("delivery after a dropped frame: %v, %v", seq, err)
	}
}
