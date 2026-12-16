# OpenWatch Go SDK

Pure Go (no cgo) SDK for streaming VP9 video to Span-03, Respan's real-time video understanding model. It handles the v3 WebSocket protocol, keyframe-aligned replay and reconnects, and turns answers into filtered events, current values and a timeline.

> **Status:** alpha pre-release (`v0.1.0-alpha.4`). The API is stabilizing.

## Install

```bash
go get github.com/respanai/openwatch/go@v0.1.0-alpha.4
```

## Quickstart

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

## Documentation

- [Full Go guide](https://openwatch.dev/docs/sdks/go/): every option, input and example
- [Quickstart](https://openwatch.dev/docs/quickstart/), [Watches](https://openwatch.dev/docs/concepts/watches/), [Events and values](https://openwatch.dev/docs/concepts/events/) and [Filters](https://openwatch.dev/docs/concepts/filters/)
- [Capture RTSP cameras and files with Vp9Source](https://openwatch.dev/docs/guides/vp9-source/)
- Source of these docs: [`docs/`](https://github.com/respanai/openwatch/tree/main/docs) in respanai/openwatch

## Development

```bash
go vet ./...
go test -v -race ./...
```

## License

Apache-2.0
