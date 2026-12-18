//! Span-03 protocol v2 HTTP & WebSocket wire protocol types.
//!
//! Protocol v2 uses per-frame elapsed time on the existing streams endpoint.

use std::collections::BTreeMap;

use base64::Engine as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::{OpenWatchError, Result};

pub const DEFAULT_BASE_URL: &str = "https://gateway.respan.ai";
pub const DEFAULT_MODEL: &str = "span-03";
pub const MIN_CHOICE_OPTIONS: usize = 2;
pub const MAX_CHOICE_OPTIONS: usize = 32;

// Canonical timeouts, queue limits, and HTTP retry statuses from `spec/protocol/state_machine.json`.
pub const HTTP_REQUEST_TIMEOUT_S: u64 = 30;
pub const WS_CONNECT_TIMEOUT_S: u64 = 15;
pub const WS_PING_INTERVAL_S: u64 = 15;
pub const WS_READ_TIMEOUT_S: u64 = 30;
pub const WS_WRITE_TIMEOUT_S: u64 = 10;
pub const END_DRAIN_TIMEOUT_S: u64 = 5;
pub const ACK_INTERVAL_S: u64 = 1;
pub const DEFAULT_HOLD_SECONDS: u64 = 60;
pub const MAX_RESULT_QUEUE: usize = 1024;
pub const MAX_EVENT_QUEUE: usize = 1024;
pub const MAX_OUTBOUND_QUEUE: usize = 1024;
pub const HTTP_RETRY_STATUSES: &[u16] = &[429, 500, 502, 503, 504];

/// Canonical Span-03 protocol v2 client connection state (`spec/protocol/state_machine.json`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamState {
    Connecting,
    Open,
    Reconnecting,
    Closing,
    Closed,
    Failed,
}

impl StreamState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Connecting => "connecting",
            Self::Open => "open",
            Self::Reconnecting => "reconnecting",
            Self::Closing => "closing",
            Self::Closed => "closed",
            Self::Failed => "failed",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Closed | Self::Failed)
    }
}

/// One question declared in `POST /v1/streams`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Question {
    pub id: String,
    pub text: String,
    #[serde(rename = "type")]
    pub kind: Kind,
}

/// Answer shape requested for a [`Question`] (externally-tagged enum matching `span03-protocol`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    YesNo,
    Count,
    Choice(Vec<String>),
    Points {
        #[serde(default)]
        heatmap: bool,
    },
    Boxes {
        #[serde(default)]
        heatmap: bool,
    },
    Moment,
}

impl Question {
    pub fn validate(&self) -> Result<()> {
        if self.id.trim().is_empty() {
            return Err(OpenWatchError::InvalidConfig(
                "question id must not be empty".to_string(),
            ));
        }
        if self.text.trim().is_empty() {
            return Err(OpenWatchError::InvalidConfig(format!(
                "question '{}' text must not be empty",
                self.id
            )));
        }
        if let Kind::Choice(ref opts) = self.kind {
            if opts.len() < MIN_CHOICE_OPTIONS
                || opts.len() > MAX_CHOICE_OPTIONS
                || opts.iter().any(|o| o.trim().is_empty())
            {
                return Err(OpenWatchError::InvalidConfig(format!(
                    "choice question '{}' requires {}..={} non-empty options",
                    self.id, MIN_CHOICE_OPTIONS, MAX_CHOICE_OPTIONS
                )));
            }
            let mut seen = std::collections::HashSet::new();
            for opt in opts {
                if !seen.insert(opt.as_str()) {
                    return Err(OpenWatchError::InvalidConfig(format!(
                        "choice question '{}' contains duplicate option '{opt}'",
                        self.id
                    )));
                }
            }
        }
        Ok(())
    }
}

/// `POST /v1/streams` request payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamConfig {
    #[serde(default = "default_model")]
    pub model: String,
    #[serde(default = "default_res")]
    pub res: u16,
    pub questions: Vec<Question>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[doc(hidden)]
    pub answers_per_s: BTreeMap<String, u8>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, serde_json::Value>,
}

fn default_model() -> String {
    DEFAULT_MODEL.to_string()
}

fn default_res() -> u16 {
    640
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            model: default_model(),
            res: default_res(),
            questions: Vec::new(),
            answers_per_s: Default::default(),
            metadata: BTreeMap::new(),
        }
    }
}

impl StreamConfig {
    pub fn validate(&self) -> Result<()> {
        if self.model.trim().is_empty() {
            return Err(OpenWatchError::InvalidConfig(
                "model must not be empty".to_string(),
            ));
        }
        if self.answers_per_s.keys().any(|key| {
            !matches!(
                key.as_str(),
                "yes_no" | "count" | "choice" | "points" | "boxes" | "moment"
            )
        }) {
            return Err(OpenWatchError::InvalidConfig("invalid rate kind".into()));
        }
        if self.res == 0 {
            return Err(OpenWatchError::InvalidConfig("res must be > 0".to_string()));
        }
        if self.questions.is_empty() {
            return Err(OpenWatchError::InvalidConfig(
                "at least one question is required".to_string(),
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for q in &self.questions {
            q.validate()?;
            if !seen.insert(q.id.as_str()) {
                return Err(OpenWatchError::InvalidConfig(format!(
                    "duplicate question id '{}'",
                    q.id
                )));
            }
        }
        Ok(())
    }
}

/// `POST /v1/streams` HTTP 201 response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateStreamResponse {
    pub id: String,
    pub ws_url: String,
    pub token: String,
    #[serde(default = "default_hold_seconds")]
    pub hold_seconds: u64,
}

fn default_hold_seconds() -> u64 {
    DEFAULT_HOLD_SECONDS
}

/// `GET /v1/streams/{id}` response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamStatus {
    pub id: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub last_seq_in: Option<u64>,
    #[serde(default)]
    pub last_result_out: Option<u64>,
    #[serde(default)]
    pub delay_ms: Option<f64>,
    #[serde(default)]
    pub elapsed_s: Option<f64>,
}

/// Normalized `[0..1]` 2D point with confidence score.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Point {
    pub x: f32,
    pub y: f32,
    pub score: f32,
}

/// Normalized `[0..1]` bounding box with confidence score.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Rect {
    pub x0: f32,
    pub y0: f32,
    pub x1: f32,
    pub y1: f32,
    pub score: f32,
}

/// Patch heatmap grid (`w * h` bytes, row-major, base64-encoded on the JSON wire).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Heatmap {
    pub w: u16,
    pub h: u16,
    #[serde(
        serialize_with = "serialize_base64",
        deserialize_with = "deserialize_base64"
    )]
    pub cells: Vec<u8>,
}

fn serialize_base64<S: Serializer>(
    bytes: &[u8],
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
    serializer.serialize_str(&encoded)
}

fn deserialize_base64<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<u8>, D::Error> {
    let s = String::deserialize(deserializer)?;
    base64::engine::general_purpose::STANDARD
        .decode(s.as_bytes())
        .map_err(serde::de::Error::custom)
}

/// Tagged answer value matching [`Kind`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Value {
    YesNo(bool),
    Count(f64),
    Choice(String),
    Points(Vec<Point>),
    Boxes(Vec<Rect>),
    Moment(bool),
}

impl Value {
    /// Returns `true` when this answer value variant matches the declared [`Kind`].
    pub fn matches_kind(&self, kind: &Kind) -> bool {
        matches!(
            (self, kind),
            (Self::YesNo(_), Kind::YesNo)
                | (Self::Count(_), Kind::Count)
                | (Self::Choice(_), Kind::Choice(_))
                | (Self::Points(_), Kind::Points { .. })
                | (Self::Boxes(_), Kind::Boxes { .. })
                | (Self::Moment(_), Kind::Moment)
        )
    }
}

/// One question's answer on a single frame.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Answer {
    pub question: String,
    pub value: Value,
    pub confidence: f32,
    #[serde(default)]
    pub heatmap: Option<Heatmap>,
}

/// Client-to-server JSON WebSocket control message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    Ack { seq: u64 },
    End,
}

/// Server-to-client JSON WebSocket message.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMsg {
    Error {
        code: String,
        message: String,
    },
    Ack {
        seq: u64,
    },
    Dropped {
        count: u64,
        reason: String,
    },
    Result {
        seq: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        client_seq: Option<u64>,
        #[serde(default)]
        answers: Option<Vec<Answer>>,
        #[serde(default)]
        error: Option<serde_json::Value>,
        #[serde(default)]
        latency_ms: f64,
    },
    Ended {
        reason: String,
        #[serde(default)]
        duration_s: f64,
    },
    /// Forward-compatible catch-all for unrecognized server message types (e.g. `"stats"`, `"status"`).
    Unknown {
        #[serde(rename = "unknown_type")]
        msg_type: String,
    },
}

impl<'de> Deserialize<'de> for ServerMsg {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct AckPayload {
            seq: u64,
        }
        #[derive(Deserialize)]
        struct ResultPayload {
            seq: u64,
            client_seq: Option<u64>,
            #[serde(default)]
            answers: Option<Vec<Answer>>,
            #[serde(default)]
            error: Option<serde_json::Value>,
            #[serde(default)]
            latency_ms: f64,
        }
        #[derive(Deserialize)]
        struct EndedPayload {
            reason: String,
            #[serde(default)]
            duration_s: f64,
        }

        let value = serde_json::Value::deserialize(deserializer)?;
        let Some(obj) = value.as_object() else {
            return Err(serde::de::Error::custom(
                "expected JSON object for server message",
            ));
        };
        let Some(msg_type) = obj.get("type").and_then(serde_json::Value::as_str) else {
            return Err(serde::de::Error::custom(
                "server message missing string 'type' field",
            ));
        };
        if msg_type.is_empty() {
            return Err(serde::de::Error::custom(
                "server message 'type' field must not be empty",
            ));
        }

        match msg_type {
            "error" => Ok(Self::Error {
                code: obj
                    .get("code")
                    .and_then(|v| v.as_str())
                    .unwrap_or("protocol_error")
                    .to_owned(),
                message: obj
                    .get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("server error")
                    .to_owned(),
            }),
            "ack" => {
                let p: AckPayload =
                    serde_json::from_value(value).map_err(serde::de::Error::custom)?;
                Ok(Self::Ack { seq: p.seq })
            }
            "dropped" => {
                let count = obj.get("count").and_then(|n| n.as_u64()).filter(|&n| n > 0);
                let reason = obj.get("reason").and_then(|r| r.as_str());
                match (count, reason) {
                    (Some(count), Some(reason)) => Ok(Self::Dropped {
                        count,
                        reason: reason.to_owned(),
                    }),
                    _ => Err(serde::de::Error::custom("invalid dropped notification")),
                }
            }
            "result" => {
                let p: ResultPayload =
                    serde_json::from_value(value).map_err(serde::de::Error::custom)?;
                Ok(Self::Result {
                    seq: p.seq,
                    client_seq: p.client_seq,
                    answers: p.answers,
                    error: p.error,
                    latency_ms: p.latency_ms,
                })
            }
            "ended" => {
                let p: EndedPayload =
                    serde_json::from_value(value).map_err(serde::de::Error::custom)?;
                Ok(Self::Ended {
                    reason: p.reason,
                    duration_s: p.duration_s,
                })
            }
            other => Ok(Self::Unknown {
                msg_type: other.to_string(),
            }),
        }
    }
}

/// One received frame result exposed to callers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrameResult {
    pub seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_seq: Option<u64>,
    pub t: f64,
    pub answers: Vec<Answer>,
    pub error: Option<String>,
    pub latency_ms: f64,
}

/// Canonical Span-03 protocol v2 WebSocket close code policy shared across all six OpenWatch SDKs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CloseAction {
    CleanEnd,
    Reconnect,
    FatalAuth,
    FatalNotFound,
    FatalConflict,
    FatalProtocol,
    FatalCredits,
}

#[cfg(test)]
impl CloseAction {
    /// Returns `true` when the client should automatically reconnect and replay unacked frames.
    pub const fn is_retryable(self) -> bool {
        matches!(self, Self::Reconnect)
    }

    /// Canonical snake_case action string matching `spec/protocol/close_codes.json`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CleanEnd => "clean_end",
            Self::Reconnect => "reconnect",
            Self::FatalAuth => "fatal_auth",
            Self::FatalNotFound => "fatal_not_found",
            Self::FatalConflict => "fatal_conflict",
            Self::FatalProtocol => "fatal_protocol",
            Self::FatalCredits => "fatal_credits",
        }
    }
}

/// Classify a Span-03 protocol v2 WebSocket close code into a [`CloseAction`].
pub const fn classify_close_code(code: u16) -> CloseAction {
    match code {
        1000 => CloseAction::CleanEnd,
        1001 | 1005 | 1006 | 1011 | 1012 | 1013 => CloseAction::Reconnect,
        4001 => CloseAction::FatalAuth,
        4004 => CloseAction::FatalNotFound,
        4009 => CloseAction::FatalConflict,
        4400 => CloseAction::FatalProtocol,
        4402 => CloseAction::FatalCredits,
        _ => CloseAction::FatalProtocol,
    }
}
