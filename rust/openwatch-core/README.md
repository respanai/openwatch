# OpenWatch Rust SDK

OpenWatch streams video to Span-03 and returns answers to your questions. Use `watch` and `watch_images` for standard sources, or supply your own frames with the lower-level stream API.

> **Status:** alpha pre-release (`0.1.0-alpha.12`). The API is stabilizing.

## Install

```bash
cargo add openwatch@=0.1.0-alpha.12
cargo add tokio --features full
```

The source crate delegates Span-03 to `respanai`. OpenWatch re-exports the same question, result, error and stream types. Keep using `OpenWatchClient` and `OPENWATCH_BASE_URL` for OpenWatch configuration.

OpenWatch alpha.12 uses the Respan SDK for Span-03 requests. The package manager resolves this dependency automatically. `watch()` uploads the original file to `/v1/streams/videos` by default. Set `RESPAN_API_KEY` on the server.

## Ask questions with watch

Save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory.

```rust
use openwatch::{FrameResult, OpenWatchClient};

#[tokio::main]
async fn main() -> openwatch::Result<()> {
    let key = std::env::var("RESPAN_API_KEY").unwrap_or_default();
    let client = OpenWatchClient::new(key, None)?;
    let source = "wildlife.mp4";
    let on_result = |r: FrameResult| {
        println!("{} {:?}", r.t, r.answers);
        true
    };
    client.watch(source, "Is an animal visible?", on_result).await?;
    Ok(())
}
```

[Full Rust guide](https://openwatch.dev/docs/sdks/rust/) · [Multiple questions](https://openwatch.dev/docs/quickstart/#ask-several-questions-at-once) · [Media setup](https://openwatch.dev/docs/guides/vp9-source/) · [Migration guide](https://openwatch.dev/docs/quickstart/#upgrading-to-alpha12)

## Development

```bash
cd rust
cargo test --workspace
```

## License

Apache-2.0
