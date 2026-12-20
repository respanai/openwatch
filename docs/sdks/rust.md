# OpenWatch Rust SDK (`openwatch`)

For files and RTSP cameras, try [`client.watch()` with OpenWatch Media](../quickstart.md#rust) in the development checkout. The published alpha.8 package uses the lower-level stream API.

Pure Rust async SDK for the **Span-03 protocol v2** real-time video intelligence API (`/v1/streams`).

For RTSP cameras or files, use [`Vp9Source`](../guides/vp9-source.md#rust). It tries the native GStreamer worker first and falls back to FFmpeg if needed before the first frame.

See [runtime setup](../guides/vp9-source.md#install-openwatch-media) for automatic installation, supported platforms and offline builds. The development SDK forwards original video files by default. Compressed live forwarding requires gateway support.

## Features

- **Span-03 protocol v2 HTTP & WebSocket transport**: creates streams via `POST /v1/streams`, streams 16-byte big-endian `seq:u64 | t_ms:u64 | vp9` binary frames, and exchanges bidirectional acks.
- **VP9 bitstream validation & keyframe-aligned replay buffer**: parses raw VP9 uncompressed headers (`parse_vp9_header`), enforces keyframe-first framing, and automatically reconnects and replays from the preceding keyframe on retryable disconnects (`1001`, `1006`, `1011`).
- **Ingress image mode (`send_image`)**: sends raw JPEG/PNG/WebP frames directly to a `span-ingress` edge transcoder without local VP9 encoding.
- **Client-side filter & event engine**: full conformance with all 50 shared `spec/signals/*.json` cases (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`, `min_conf`), live `stream.values()`, and `stream.timeline_text()`.

## Quick Start

`OpenWatchClient::new(key, None)` reads `OPENWATCH_BASE_URL`
and defaults to `https://gateway.respan.ai`. A nonblank URL passed as the second argument takes precedence.

### 1. Streaming raw VP9 frames (`send_vp9`)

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

### 2. Streaming JPEG/PNG/WebP images via `span-ingress` (`send_image`)

When connecting to an edge ingress transcoder (`span-ingress`), push raw image bytes directly and let the edge handle VP9 transcoding and upstream buffering:

```rust
use std::collections::BTreeMap;
use std::time::Duration;

use openwatch::{Kind, OpenWatchClient, Question, StreamConfig};

#[tokio::main]
async fn main() -> openwatch::Result<()> {
    let api_key = std::env::var("RESPAN_API_KEY").unwrap_or_default();
    let client = OpenWatchClient::new(api_key, Some("https://ingress.example.com"))?;

    let config = StreamConfig {
        model: "span-03".to_string(),
        res: 640,
        questions: vec![Question {
            id: "door".to_string(),
            text: "Is the door open?".to_string(),
            kind: Kind::YesNo,
        }],
        ..Default::default()
    };

    let stream = client.connect(config, BTreeMap::new()).await?;

    let jpeg_bytes = std::fs::read("frame.jpg").expect("read JPEG frame");
    stream.send_image(jpeg_bytes)?;

    if let Some(result) = stream.receive_result(Some(Duration::from_secs(5))).await? {
        println!("seq={} answers={:?}", result.seq, result.answers);
    }

    stream.close().await?;
    Ok(())
}
```

## Running Tests

```bash
cd rust
cargo test --workspace
```

This runs:
- `spec_conformance`: all 50 shared signal filter vectors (`spec/signals/*.json`) through `FilterEngine`
- `protocol_conformance`: auto-discovers and verifies all 6 `spec/protocol/*.json` files (`vp9`, `replay_buffer`, `close_codes`, `http_errors`, `questions`, `state_machine`)
- `integration_v2`: end-to-end tests including real `libvpx-vp9` parsing, reconnect/replay, concurrent sender ordering, and shared `spec/mock-server/server.mjs` scenario tests

### Migrating image result handlers

If you construct `FrameResult` directly, set `client_seq` to `None` when the input index is unknown. See the [image result
contract](../reference/spec.md#matching-results-to-input-images) for reconnect behavior.
