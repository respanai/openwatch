//! Pure Rust SDK for OpenWatch (Span-03 protocol v2 real-time video intelligence).
//!
//! Provides:
//! * Span-03 protocol v2 HTTP & WebSocket wire protocol (`/v1/streams`, `questions`, `res`, 16-byte `seq:u64 | t_ms:u64 | vp9`)
//! * Real VP9 uncompressed header parsing (keyframe/profile/dimensions)
//! * Keyframe-aligned 5-minute VP9 replay buffer & bidirectional acks
//! * Canonical WebSocket close-code classification (`CloseAction`, `classify_close_code`)
//! * Client-side 8-filter state machines (`debounce`, `hysteresis`, `throttle`, `timeout`,
//!   `window`, `deadband`, `integer`, `min_conf`), Events, `stream.values`, and `Timeline`

pub mod client;
pub mod engine;
pub mod error;
#[cfg(any(test, feature = "test-utils"))]
pub mod mock;
pub mod protocol;
pub mod replay_buffer;
pub mod vp9;
pub mod vp9_source;

pub use client::{LiveStream, OpenWatchClient};
pub use engine::{DebounceSpec, FilterEngine, FilterOptions, StreamEvent};
pub use error::{error_from_http, ErrorCode, OpenWatchError, Result};
pub use protocol::{
    classify_close_code, Answer, ClientMsg, CloseAction, CreateStreamResponse, FrameResult,
    Heatmap, Kind, Point, Question, Rect, ServerMsg, StreamConfig, StreamState, StreamStatus,
    Value, ACK_INTERVAL_S, DEFAULT_BASE_URL, DEFAULT_HOLD_SECONDS, DEFAULT_MODEL,
    END_DRAIN_TIMEOUT_S, HTTP_REQUEST_TIMEOUT_S, HTTP_RETRY_STATUSES, MAX_EVENT_QUEUE,
    MAX_OUTBOUND_QUEUE, MAX_RESULT_QUEUE, WS_CONNECT_TIMEOUT_S,
};
pub use replay_buffer::{BufferedFrame, ReplayBuffer};
pub use vp9::{
    decode_v3_frame, encode_v3_frame, encode_v3_frame_at, is_vp9_keyframe, parse_vp9_header,
    synthetic_vp9_delta, synthetic_vp9_keyframe, Vp9FrameInfo, FRAME_HEADER_BYTES,
};
pub use vp9_source::{Vp9Backend, Vp9Source, Vp9SourceOptions};
