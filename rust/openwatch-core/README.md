# OpenWatch Rust SDK

OpenWatch streams video to Span-03 and returns answers to your questions. Use `watch` and `watch_images` for standard sources, or supply your own frames with the lower-level stream API.

> **Status:** alpha pre-release (`0.1.0-alpha.10`). The API is stabilizing.

## Install

```bash
cargo add openwatch@=0.1.0-alpha.10
cargo add tokio --features full
```

The source crate delegates Span-03 to `respanai`. OpenWatch re-exports the same question, result, error and stream types. Keep using `OpenWatchClient` and `OPENWATCH_BASE_URL` for OpenWatch configuration.

## Ask a question

```rust
client.watch("entrance.mp4", "Is anyone here?", |r| {
    println!("{} {:?}", r.t, r.answers);
    true
}).await?;
```

A string asks a yes/no question with ID `q1`. For a count, replace it with `openwatch::Question::count("How many people?").with_id("people")`. Pass a `Vec<Question>` to ask several questions together.

## Watch a file or camera

Both questions return counts. Match each answer to its ID using `answer.question`.

```rust
let config = StreamConfig {
    questions: vec![
        Question { id: "people".into(), text: "How many people are visible?".into(), kind: Kind::Count },
        Question { id: "cars".into(), text: "How many cars are visible?".into(), kind: Kind::Count },
    ],
    ..Default::default()
};
client.watch("entrance.mp4", config, |result| {
    println!("{} {:?}", result.t, result.answers);
    true
}).await?;
```

Replace the path with a local image, HTTP(S) URL, or RTSP(S) camera URL. Return `false` to stop. `client.watch_images(images, config, callback).await` accepts an iterator of encoded images (`Vec<u8>`) and waits for a result before requesting another image.

- Recordings upload unchanged, including animated GIFs. Large and unknown-length recordings use multipart uploads. Results arrive as the gateway processes the recording.
- The SDK reads HTTP sources locally without following redirects. It supports multipart MJPEG, continuous MPEG-TS (`video/mp2t`), and unencrypted HLS with complete TS or fragmented MP4 segments. Byte-range HLS and partial-only playlists are unsupported.
- For RTSP(S), a local worker extracts H.264, H.265 or MJPEG without re-encoding. The gateway must acknowledge compressed stream support before the SDK sends H.264, H.265 or HLS segments.
- To encode a file or camera locally at 5 fps, use `client.watch_with_options(input, config, openwatch::WatchOptions { encode_locally: true }, callback).await`.

Only RTSP(S) and local encoding need a worker. The SDK looks for `OPENWATCH_MEDIA_BIN`, then `openwatch-gst-vp9` on PATH, then its user cache. On a cache miss it downloads the matching macOS, Linux, or Windows release for x64 or arm64 and checks its SHA-256 against the release manifest. Set `OPENWATCH_MEDIA_OFFLINE=1` to prevent downloads.

## Lower-level stream API

```rust
use std::collections::BTreeMap;
use std::time::Duration;

use openwatch::{
    DebounceSpec, FilterOptions, Kind, OpenWatchClient, Question, StreamConfig,
};

#[tokio::main]
async fn main() -> openwatch::Result<()> {
    let api_key = std::env::var("RESPAN_API_KEY").unwrap_or_default();
    let client = OpenWatchClient::new(api_key, None)?;

    let config = StreamConfig {
        model: "span-03".to_string(),
        res: 640,
        questions: vec![
            Question {
                id: "door".to_string(),
                text: "Is the door open?".to_string(),
                kind: Kind::YesNo,
            },
            Question {
                id: "people".to_string(),
                text: "How many people are visible?".to_string(),
                kind: Kind::Count,
            },
        ],
        ..Default::default()
    };

    let mut filters = BTreeMap::new();
    filters.insert(
        "door".to_string(),
        FilterOptions {
            debounce: Some(DebounceSpec::Scalar(0.5)),
            ..Default::default()
        },
    );

    let stream = client.connect(config, filters).await?;

    // Frame 0 must be a raw VP9 keyframe; subsequent frames can be keyframes or deltas.
    let vp9_keyframe: Vec<u8> = load_vp9_keyframe();
    stream.send_vp9(vp9_keyframe)?;

    if let Some(result) = stream.receive_result(Some(Duration::from_secs(5))).await? {
        println!("seq={} answers={:?}", result.seq, result.answers);
    }

    println!("values={:?}", stream.values());
    println!("{}", stream.timeline_text());

    stream.close().await?;
    Ok(())
}
```

## Documentation

- [Full Rust guide](https://openwatch.dev/docs/sdks/rust/): every option, input and example
- [Quickstart](https://openwatch.dev/docs/quickstart/), [Watches](https://openwatch.dev/docs/concepts/watches/), [Events and values](https://openwatch.dev/docs/concepts/events/) and [Filters](https://openwatch.dev/docs/concepts/filters/)
- [Capture RTSP cameras and files with Vp9Source](https://openwatch.dev/docs/guides/vp9-source/)
- Source of these docs: [`docs/`](https://github.com/respanai/openwatch/tree/main/docs) in respanai/openwatch

## Development

```bash
cd rust
cargo test --workspace
```

## License

Apache-2.0
