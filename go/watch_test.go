package openwatch

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRelayHello(t *testing.T) {
	const valid = `{"type":"ack","seq":0,"encoding":"h264","input_next":0}`
	if err := validateRelayHello([]byte(valid), "h264"); err != nil {
		t.Fatal(err)
	}
	if err := validateRelayHello([]byte(valid), "h265"); err == nil {
		t.Fatal("wrong codec accepted")
	}
	for _, value := range []string{"", `,"input_next":null`, `,"input_next":1`, `,"input_next":false`, `,"input_next":-1`} {
		data := strings.Replace(valid, `,"input_next":0`, value, 1)
		if err := validateRelayHello([]byte(data), "h264"); err == nil {
			t.Errorf("accepted invalid cursor in %s", data)
		}
	}
}

func TestMultipartPartRetry(t *testing.T) {
	const payload = "sample-file"
	attempts := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Error("missing authorization")
		}
		switch r.URL.Path {
		case "/v1/videos/uploads":
			fmt.Fprint(w, `{"id":"test","min_part_bytes":6,"max_parts":2}`)
		case "/v1/videos/uploads/test/parts/1", "/v1/videos/uploads/test/parts/2":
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
		case "/v1/videos/uploads/test:complete":
			fmt.Fprint(w, `{"status":"processing"}`)
		case "/v1/videos/test":
			fmt.Fprint(w, `{"status":"done"}`)
		case "/v1/videos/test/results":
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
	if err = c.uploadVideo(context.Background(), strings.NewReader(payload), cfg, func(*FrameResult) error { return nil }); err != nil {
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
