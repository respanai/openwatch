# OpenWatch Go SDK

OpenWatch streams video to Span-03 and returns answers to your questions. The Go SDK runs without cgo. Use `Watch` and `WatchImages` for standard sources, or supply your own frames with the lower-level stream API.

> **Status:** alpha pre-release (`v0.1.0-alpha.10`). The API is stabilizing.

## Install

```bash
go get github.com/respanai/openwatch/go@v0.1.0-alpha.10
```

## Ask a question

```go
err := client.Watch(ctx, "entrance.mp4", "Is anyone here?", func(r *openwatch.FrameResult) error {
    fmt.Println(r.T, r.Answers)
    return nil
})
```

A string asks a yes/no question with ID `q1`. For a count, replace it with `openwatch.Count("How many people?").WithID("people")`. Pass `[]openwatch.Question` to ask several questions together.

## Watch a file or camera

Both questions return counts. Match each answer to its ID using `answer.Question`.

```go
cfg := openwatch.NewStreamConfig(
    openwatch.Question{ID: "people", Text: "How many people are visible?", Kind: openwatch.KindCount()},
    openwatch.Question{ID: "cars", Text: "How many cars are visible?", Kind: openwatch.KindCount()},
)
show := func(r *openwatch.FrameResult) error {
    fmt.Println(r.T, r.Answers)
    return nil
}
err := client.Watch(ctx, "entrance.mp4", cfg, show)
```

Replace the path with a local image, HTTP(S) URL, or RTSP(S) camera URL. Cancel `ctx` or return an error from `show` to stop. `WatchImages(ctx, next, cfg, show)` accepts a lazy `func() ([]byte, error)` that returns one encoded image at a time and `io.EOF` when finished.

- Recordings upload unchanged, including animated GIFs. Large and unknown-length recordings use multipart uploads. Results arrive as the gateway processes the recording.
- The SDK reads HTTP sources locally without following redirects. It supports multipart MJPEG, continuous MPEG-TS (`video/mp2t`), and unencrypted HLS with complete TS or fragmented MP4 segments. Byte-range HLS and partial-only playlists are unsupported.
- For RTSP(S), a local worker extracts H.264, H.265 or MJPEG without re-encoding. The gateway must acknowledge compressed stream support before the SDK sends H.264, H.265 or HLS segments.
- To encode a file or camera locally at 5 fps, use `client.WatchWithOptions(ctx, input, cfg, openwatch.WatchOptions{EncodeLocally: true}, show)`.

Only RTSP(S) and local encoding need a worker. The SDK looks for `OPENWATCH_MEDIA_BIN`, then `openwatch-gst-vp9` on PATH, then its user cache. On a cache miss it downloads the matching macOS, Linux, or Windows release for x64 or arm64 and checks its SHA-256 against the release manifest. Set `OPENWATCH_MEDIA_OFFLINE=1` to prevent downloads.

## Lower-level stream API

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
