//! OpenWatch streaming and filtering API backed by Respan's Span-03 client.

use respan::span03::SpanClient;
use std::collections::BTreeMap;

pub use respan::span03::{
    is_vp9_keyframe, parse_vp9_header, Answer, CreateStreamResponse, DebounceSpec, ErrorCode,
    FilterEngine, FilterOptions, FrameResult, Heatmap, Kind, LiveStream, Point, Question, Rect,
    Result, SpanError as OpenWatchError, StreamConfig, StreamEvent, StreamState, StreamStatus,
    Value, Vp9Backend, Vp9FrameInfo, Vp9Source, Vp9SourceOptions, WatchOptions, WhereLoc,
    DEFAULT_BASE_URL, DEFAULT_MODEL,
};

/// HTTP and WebSocket client for Span-03.
#[derive(Clone)]
pub struct OpenWatchClient(SpanClient);

impl std::fmt::Debug for OpenWatchClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenWatchClient").finish_non_exhaustive()
    }
}

impl OpenWatchClient {
    /// A missing or blank base URL uses OPENWATCH_BASE_URL, then the public gateway.
    pub fn new(api_key: impl Into<String>, base_url: Option<&str>) -> Result<Self> {
        let env_base = std::env::var("OPENWATCH_BASE_URL").ok();
        let base = base_url
            .into_iter()
            .chain(env_base.as_deref())
            .map(str::trim)
            .find(|url| !url.is_empty())
            .unwrap_or(DEFAULT_BASE_URL);
        SpanClient::new(api_key, Some(base)).map(Self)
    }

    pub fn base_url(&self) -> &str {
        self.0.base_url()
    }

    pub async fn create_stream(&self, config: &StreamConfig) -> Result<CreateStreamResponse> {
        self.0.create_stream(config).await
    }

    pub async fn get_stream(&self, stream_id: &str) -> Result<StreamStatus> {
        self.0.get_stream(stream_id).await
    }

    pub async fn delete_stream(&self, stream_id: &str) -> Result<()> {
        self.0.delete_stream(stream_id).await
    }

    /// Create a stream and attach to its WebSocket.
    pub async fn connect(
        &self,
        config: StreamConfig,
        filters: BTreeMap<String, FilterOptions>,
    ) -> Result<LiveStream> {
        self.0.connect(config, filters).await
    }

    /// Forward a media source. Return false from the callback to stop early.
    pub async fn watch(
        &self,
        input: &str,
        config: impl Into<StreamConfig>,
        on_result: impl FnMut(FrameResult) -> bool,
    ) -> Result<()> {
        self.0.watch(input, config, on_result).await
    }

    /// Watch a file or RTSP camera with optional local VP9 encoding.
    pub async fn watch_with_options(
        &self,
        input: &str,
        config: impl Into<StreamConfig>,
        options: WatchOptions,
        on_result: impl FnMut(FrameResult) -> bool,
    ) -> Result<()> {
        self.0
            .watch_with_options(input, config, options, on_result)
            .await
    }

    /// Send an image sequence while receiving results concurrently.
    pub async fn watch_images(
        &self,
        images: impl IntoIterator<Item = Vec<u8>>,
        config: impl Into<StreamConfig>,
        on_result: impl FnMut(FrameResult) -> bool,
    ) -> Result<()> {
        self.0.watch_images(images, config, on_result).await
    }
}

#[cfg(test)]
fn shared_spec_dir(suite: &str) -> Option<std::path::PathBuf> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    // A standalone Cargo archive cannot include the repository-level fixtures.
    if root.join("Cargo.toml.orig").is_file() {
        eprintln!("spec/{suite} conformance requires the OpenWatch repository");
        return None;
    }
    Some(root.join("../../spec").join(suite))
}

#[cfg(test)]
#[path = "../tests/support/vp9.rs"]
mod fixtures;
#[cfg(test)]
#[path = "../tests/internal/wire.rs"]
mod wire;
#[cfg(test)]
use wire::V2Frame;
#[cfg(test)]
#[path = "../tests/internal/integration_v2.rs"]
mod integration_v2;
#[cfg(test)]
#[path = "../tests/internal/protocol_conformance.rs"]
mod protocol_conformance;
#[cfg(test)]
#[path = "../tests/internal/spec_conformance.rs"]
mod spec_conformance;
