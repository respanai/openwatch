# OpenWatch Rust SDK (`openwatch`)

For files and RTSP cameras, use [`client.watch()` with OpenWatch Media](../quickstart.md#rust). Use the lower-level API below for custom frame handling.

Pure Rust async SDK for the **Span-03 protocol v2** real-time video intelligence API (`/v1/streams`).

For local VP9 on an existing stream, use [`Vp9Source`](../guides/vp9-source.md#rust). It tries the native GStreamer worker first and falls back to FFmpeg if needed before the first frame.

See [runtime setup](../guides/vp9-source.md#install-openwatch-media) for automatic installation, supported platforms and offline builds. The SDK forwards original video files by default. Compressed live forwarding requires gateway support.

## Features

- **Span-03 protocol v2 HTTP & WebSocket transport**: creates streams via `POST /v1/streams`, streams 16-byte big-endian `seq:u64 | t_ms:u64 | vp9` binary frames, and exchanges bidirectional acks.
- **VP9 bitstream validation & keyframe-aligned replay buffer**: parses raw VP9 uncompressed headers (`parse_vp9_header`), enforces keyframe-first framing, and automatically reconnects and replays from the preceding keyframe on retryable disconnects (`1001`, `1006`, `1011`).
- **Ingress image mode (`send_image`)**: sends raw JPEG/PNG/WebP frames directly to the gateway without local VP9 encoding.
- **Client-side filter & event engine**: full conformance with all 50 shared `spec/signals/*.json` cases (`debounce`, `hysteresis`, `throttle`, `timeout`, `window`, `deadband`, `integer`, `min_conf`), live `stream.values()`, and `stream.timeline_text()`.

## Installation

```bash
cargo add openwatch@=0.1.0-alpha.12
cargo add tokio --features macros,rt-multi-thread
```

## Ask questions with watch

Set `RESPAN_API_KEY` and save the [sample clip](https://www.respan.ai/blog/span-03-feed.mp4) as `wildlife.mp4` in your working directory.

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

The string asks a yes/no question with ID `q1`. Each result carries the time in seconds in `t` and typed answers in `answers`. Match `answer.question` to the question ID. Return `false` from the callback to stop.

For several questions, use a vector with distinct IDs. Replace the watch call in the program above with the following block. Here `answer.question` distinguishes the two counts.

```rust
use openwatch::Question;

let questions = vec![
    Question::count("How many people are visible?").with_id("people"),
    Question::count("How many cars are visible?").with_id("cars"),
];
client.watch(source, questions, on_result).await?;
```

You can also pass a single `openwatch::Question::count("How many people?")`. The six helpers are `yes_no`, `count`, `moment`, `choice`, `points` and `boxes`. IDs default to `q1`, `q2`, and so on in question order, skipping all explicit IDs, including those later in the vector. Duplicate IDs and blank questions fail validation. Use 2–32 distinct, nonblank options for `choice`. Heatmaps are off by default for `points` and `boxes`.

`watch_images` and `watch_with_options` accept the same inputs. A full `StreamConfig` still requires explicit question IDs.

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
async fn main() -> Result<(), Box<dyn std::error::Error>> {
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
    let mut source = openwatch::Vp9Source::open("wildlife.mp4", Default::default()).await?;
    let vp9_keyframe = source.next_frame().await?.expect("empty video");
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

### 2. Streaming JPEG/PNG/WebP images via gateway (`send_image`)

When connecting to an edge ingress transcoder (gateway), push raw image bytes directly and let the edge handle VP9 transcoding and upstream buffering:

```rust
use std::collections::BTreeMap;
use std::time::Duration;

use openwatch::{Kind, OpenWatchClient, Question, StreamConfig};

#[tokio::main]
async fn main() -> openwatch::Result<()> {
    let api_key = std::env::var("RESPAN_API_KEY").unwrap_or_default();
    let client = OpenWatchClient::new(api_key, None)?;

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

    let jpeg_bytes = std::fs::read("door.jpg").expect("read JPEG frame");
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
- `protocol_conformance`: auto-discovers and verifies the shared `spec/protocol/*.json` fixtures, including image resend cases
- `integration_v2`: end-to-end tests including real `libvpx-vp9` parsing, reconnect/replay, concurrent sender ordering, and shared `spec/mock-server/server.mjs` scenario tests

### Migrating image result handlers

If you construct `FrameResult` directly, set `client_seq` to `None` when the input index is unknown. See the [image result
contract](../reference/spec.md#matching-results-to-input-images) for reconnect behavior.
