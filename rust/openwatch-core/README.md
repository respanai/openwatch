# OpenWatch Rust SDK

Async Rust SDK for streaming VP9 video to Span-03, Respan's real-time video understanding model. It handles the v3 WebSocket protocol, keyframe-aligned replay and reconnects, and turns answers into filtered events, current values and a timeline.

> **Status:** alpha pre-release (`0.1.0-alpha.5`). The API is stabilizing.

## Install

```bash
cargo add openwatch@0.1.0-alpha.5
cargo add tokio --features full
```

## Quickstart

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
        fps: 5,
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
        answers_per_s: 0,
        metadata: BTreeMap::new(),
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
