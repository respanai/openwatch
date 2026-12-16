# OpenWatch Go SDK

Pure Go (zero CGo) client SDK for the OpenWatch Span-03 v3 streaming perception API.

Includes:
- VP9 uncompressed header inspection and Span-03 v3 binary framing (`seq:u64 | vp9`)
- Keyframe-aligned VP9 replay buffer with bidirectional acks and automatic reconnect/resume
- Direct raw image ingestion (`SendImage`) for `span-ingress` edge transcoding
- Complete 8-filter client engine (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`, `min_conf`) with semantic events, current values, and timeline summaries

For RTSP cameras or files, see the [VP9 source guide](https://github.com/respanai/openwatch/blob/main/media/README.md)
for the optional native GStreamer worker and FFmpeg fallback.

Extract the matching [media archive](https://github.com/respanai/openwatch/releases/tag/v0.1.0-alpha.5) and add its `bin` directory to PATH, or point `OPENWATCH_MEDIA_BIN` at the executable.

## Installation

```bash
go get github.com/respanai/openwatch/go@v0.1.0-alpha.5
```

## Quickstart: Direct VP9 Stream (`SendVP9`)

`openwatch.NewClient(key, "")` reads `OPENWATCH_BASE_URL`
and defaults to `https://gateway.respan.ai`. A nonblank URL passed as the second argument takes precedence.

To stream a file or camera, run the [FFmpeg example](examples/vp9/main.go) with the [local VP9 guide](../docs/local-vp9.md).

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	openwatch "github.com/respanai/openwatch/go"
)

func main() {
	ctx := context.Background()

	client, err := openwatch.NewClient(os.Getenv("OPENWATCH_API_KEY"), "")
	if err != nil {
		log.Fatal(err)
	}

	cfg := openwatch.NewStreamConfig(
		openwatch.Question{ID: "door", Text: "Is the door open?", Kind: openwatch.KindYesNo()},
		openwatch.Question{ID: "people", Text: "How many people are visible?", Kind: openwatch.KindCount()},
		openwatch.Question{ID: "spill", Text: "Did a spill happen?", Kind: openwatch.KindMoment()},
	)

	filters := map[string]openwatch.FilterOptions{
		"door": {
			Debounce:   openwatch.DebouncePair(0.6, 1.0),
			Hysteresis: openwatch.NewHysteresis(0.75, 0.35),
		},
	}

	stream, err := client.Connect(ctx, cfg, filters)
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Close(ctx)

	// Push raw VP9 frames (frame 0 must be a keyframe).
	if _, err := stream.SendVP9(vp9KeyframeBytes); err != nil {
		log.Fatal(err)
	}
	if _, err := stream.SendVP9(vp9DeltaBytes); err != nil {
		log.Fatal(err)
	}

	res, err := stream.ReceiveResult(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("seq=%d t=%.2fs answers=%d\n", res.Seq, res.T, len(res.Answers))
	fmt.Println("values:", stream.Values())
	fmt.Println(stream.TimelineText())
}
```

## Quickstart: Raw JPEG via `span-ingress` (`SendImage`)

When connecting through an edge ingress transcoder (`span-ingress`), send raw JPEG/PNG/WebP frames directly with `SendImage`. The SDK skips local VP9 header validation and runs all returned answers through the same 8-filter engine:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	openwatch "github.com/respanai/openwatch/go"
)

func main() {
	ctx := context.Background()

	client, err := openwatch.NewClient(os.Getenv("OPENWATCH_API_KEY"), "https://ingress.example.com")
	if err != nil {
		log.Fatal(err)
	}

	cfg := openwatch.NewStreamConfig(
		openwatch.Question{ID: "helmet", Text: "Is the worker wearing a helmet?", Kind: openwatch.KindYesNo()},
	)

	stream, err := client.Connect(ctx, cfg, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer stream.Close(ctx)

	jpegBytes, err := os.ReadFile("frame.jpg")
	if err != nil {
		log.Fatal(err)
	}

	if _, err := stream.SendImage(jpegBytes); err != nil {
		log.Fatal(err)
	}

	res, err := stream.ReceiveResult(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("seq=%d values=%v\n", res.Seq, stream.Values())
}
```

## Running Tests

```bash
go vet ./...
go test -v -race ./...
```
