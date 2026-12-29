# OpenWatch Go SDK

OpenWatch streams video to Span-03 and returns answers to your questions. The Go SDK runs without cgo. Use `Watch` and `WatchImages` for standard sources, or supply your own frames with the lower-level stream API.

> **Status:** alpha pre-release (`v0.1.0-alpha.12`). The API is stabilizing.

## Install

```bash
go get github.com/respanai/openwatch/go@v0.1.0-alpha.12
```

OpenWatch alpha.12 uses the Respan SDK for Span-03 requests. The package manager resolves this dependency automatically. `watch()` uploads the original file to `/v1/streams/videos` by default. Set `RESPAN_API_KEY` on the server.

## Ask questions with Watch

Save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory.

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

[Full Go guide](https://openwatch.dev/docs/sdks/go/) · [Multiple questions](https://openwatch.dev/docs/quickstart/#ask-several-questions-at-once) · [Media setup](https://openwatch.dev/docs/guides/vp9-source/) · [Migration guide](https://openwatch.dev/docs/quickstart/#upgrading-to-alpha12)

## Development

```bash
go vet ./...
go test -v -race ./...
```

## License

Apache-2.0
