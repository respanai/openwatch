# OpenWatch Go SDK

For files and RTSP cameras, use [`client.Watch()` with OpenWatch Media](../quickstart.md#go). Use the lower-level API below for custom frame handling.

Pure Go (zero CGo) client SDK for the OpenWatch Span-03 protocol v2 streaming perception API.

Includes:
- VP9 uncompressed header inspection and Span-03 protocol v2 binary framing (`seq:u64 | t_ms:u64 | vp9`)
- Keyframe-aligned VP9 replay buffer with bidirectional acks and automatic reconnect/resume
- Direct raw image ingestion (`SendImage`) for gateway transcoding
- Complete 8-filter client engine (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`, `min_conf`) with semantic events, current values, and timeline summaries

For local VP9 on an existing stream, use [`NewVP9Source`](../guides/vp9-source.md#go). It tries the native GStreamer worker first and falls back to FFmpeg if needed before the first frame.

See [runtime setup](../guides/vp9-source.md#install-openwatch-media) for automatic installation, supported platforms and offline builds. The SDK forwards original video files by default. Compressed live forwarding requires gateway support.

## Installation

```bash
go get github.com/respanai/openwatch/go@v0.1.0-alpha.12
```

## Ask questions with Watch

Set `RESPAN_API_KEY` and save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory.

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
	client, err := openwatch.NewClient(os.Getenv("RESPAN_API_KEY"), "")
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	source := "wildlife.mp4"
	onResult := func(r *openwatch.FrameResult) error {
		fmt.Println(r.T, r.Answers)
		return nil
	}
	if err := client.Watch(ctx, source, "Is an animal visible?", onResult); err != nil {
		log.Fatal(err)
	}
}
```

The string asks a yes/no question with ID `q1`. Each result carries the time in seconds in `T` and typed answers in `Answers`. Match `answer.Question` to the question ID. Cancel the context or return an error from the callback to stop.

For several questions, use a slice with distinct IDs. Replace the final `if` statement in the program above with this block. Here `answer.Question` distinguishes the two counts.

```go
questions := []openwatch.Question{
    openwatch.Count("How many people are visible?").WithID("people"),
    openwatch.Count("How many cars are visible?").WithID("cars"),
}
if err := client.Watch(ctx, source, questions, onResult); err != nil {
    log.Fatal(err)
}
```

You can also pass a single `openwatch.Count("How many people?")`. The six helpers are `YesNo`, `Count`, `Moment`, `Choice`, `Points` and `Boxes`. IDs default to `q1`, `q2`, and so on in question order, skipping all explicit IDs, including those later in the slice. Duplicate IDs and blank questions fail validation. Use 2–32 distinct, nonblank options for `Choice`. Heatmaps are off by default for `Points` and `Boxes`.

`WatchImages` and `WatchWithOptions` accept the same inputs, including `[]string` for several yes/no questions. A full `StreamConfig` still requires explicit question IDs.

## Quickstart: Direct VP9 Stream (`SendVP9`)

`openwatch.NewClient(key, "")` reads `OPENWATCH_BASE_URL`
and defaults to `https://gateway.respan.ai`. A nonblank URL passed as the second argument takes precedence.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	openwatch "github.com/respanai/openwatch/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := openwatch.NewClient(os.Getenv("RESPAN_API_KEY"), "")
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

	source, err := openwatch.NewVP9Source(ctx, "wildlife.mp4", openwatch.VP9SourceOptions{})
	if err != nil { log.Fatal(err) }
	defer source.Close()
	vp9KeyframeBytes, err := source.Next()
	if err != nil { log.Fatal(err) }
	if _, err := stream.SendVP9(vp9KeyframeBytes); err != nil {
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

## Quickstart: Raw JPEG via gateway (`SendImage`)

Save a JPEG as `door.jpg` in the working directory. To use the gateway, send raw JPEG/PNG/WebP frames directly with `SendImage`. Configure filters explicitly if you also want events or stable values.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	openwatch "github.com/respanai/openwatch/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := openwatch.NewClient(os.Getenv("RESPAN_API_KEY"), "")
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

	jpegBytes, err := os.ReadFile("door.jpg")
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
	fmt.Printf("seq=%d answers=%v\n", res.Seq, res.Answers)
}
```

## Running Tests

```bash
go vet ./...
go test -v -race ./...
```
