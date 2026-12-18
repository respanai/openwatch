//! Async Span-03 v2 HTTP + WebSocket client with keyframe-aligned VP9 replay buffer,
//! bidirectional acks, reconnect/resume, bounded queues, and integrated [`FilterEngine`].

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio_tungstenite::tungstenite::Message;
use url::Url;

use crate::engine::{FilterEngine, FilterOptions, StreamEvent};
use crate::error::{error_from_http, ErrorCode, OpenWatchError, Result};
use crate::protocol::{
    classify_close_code, ClientMsg, CloseAction, CreateStreamResponse, FrameResult, Kind,
    ServerMsg, StreamConfig, StreamState, StreamStatus, ACK_INTERVAL_S, DEFAULT_BASE_URL,
    END_DRAIN_TIMEOUT_S, HTTP_REQUEST_TIMEOUT_S, HTTP_RETRY_STATUSES, MAX_EVENT_QUEUE,
    MAX_OUTBOUND_QUEUE, MAX_RESULT_QUEUE, WS_CONNECT_TIMEOUT_S,
};
use crate::replay_buffer::ReplayBuffer;
use crate::vp9::{encode_v2_frame_at, parse_vp9_header};

const PING_INTERVAL: Duration = Duration::from_secs(15);
const READ_TIMEOUT: Duration = Duration::from_secs(30);

fn handshake_error(error: tokio_tungstenite::tungstenite::Error) -> OpenWatchError {
    if let tokio_tungstenite::tungstenite::Error::Http(response) = error {
        let body = response.body().as_deref().unwrap_or_default();
        return error_from_http(response.status().as_u16(), &String::from_utf8_lossy(body));
    }
    OpenWatchError::Transport(format!("WebSocket connect failed: {error}"))
}

const MAX_HTTP_ATTEMPTS: usize = 4;
const CREATE_STREAM_RETRY_STATUSES: &[u16] = &[429, 503];
const DELETE_CLEANUP_TIMEOUT_S: u64 = 5;

fn next_idempotency_key() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("ow-{pid:x}-{nanos:x}-{seq:x}")
}

/// Bounded async queue that drops oldest non-critical items on overflow so terminal
/// errors and `state_ended` events are never silently lost.
struct BoundedQueue<T> {
    inner: Mutex<QueueInner<T>>,
    notify: Notify,
}

struct QueueInner<T> {
    items: VecDeque<T>,
    capacity: usize,
    closed: bool,
}

impl<T> BoundedQueue<T> {
    fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(QueueInner {
                items: VecDeque::with_capacity(capacity.min(64)),
                capacity: capacity.max(1),
                closed: false,
            }),
            notify: Notify::new(),
        }
    }

    fn push_preserving<F>(&self, item: T, is_critical: F)
    where
        F: Fn(&T) -> bool,
    {
        let mut inner = self.inner.lock().unwrap();
        if inner.items.len() >= inner.capacity {
            if let Some(pos) = inner
                .items
                .iter()
                .position(|existing| !is_critical(existing))
            {
                inner.items.remove(pos);
            } else {
                inner.items.pop_front();
            }
        }
        inner.items.push_back(item);
        drop(inner);
        self.notify.notify_one();
    }

    fn close(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.closed = true;
        drop(inner);
        self.notify.notify_waiters();
    }

    async fn recv(&self) -> Option<T> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            {
                let mut inner = self.inner.lock().unwrap();
                if let Some(item) = inner.items.pop_front() {
                    return Some(item);
                }
                if inner.closed {
                    return None;
                }
                notified.as_mut().enable();
            }
            notified.await;
        }
    }
}

/// HTTP + WebSocket client for the Span-03 v2 API (`/v1/streams`).
#[derive(Debug, Clone)]
pub struct OpenWatchClient {
    api_key: String,
    base_url: String,
    http: reqwest::Client,
}

impl OpenWatchClient {
    /// A missing or blank base URL uses `OPENWATCH_BASE_URL`, then the public gateway.
    pub fn new(api_key: impl Into<String>, base_url: Option<&str>) -> Result<Self> {
        let key = api_key.into();
        let env_base = std::env::var("OPENWATCH_BASE_URL").ok();
        let base = base_url
            .into_iter()
            .chain(env_base.as_deref())
            .map(str::trim)
            .find(|url| !url.is_empty())
            .unwrap_or(DEFAULT_BASE_URL)
            .trim_end_matches('/')
            .to_string();
        if !base.starts_with("http://") && !base.starts_with("https://") {
            return Err(OpenWatchError::InvalidConfig(format!(
                "base_url must start with http:// or https://, got '{base}'"
            )));
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(HTTP_REQUEST_TIMEOUT_S))
            .build()
            .map_err(|e| OpenWatchError::Transport(e.to_string()))?;
        Ok(Self {
            api_key: key,
            base_url: base,
            http,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn auth_header(&self) -> String {
        format!("Bearer {}", self.api_key)
    }

    async fn send_http_with_policy<F>(
        &self,
        retry_statuses: &[u16],
        retry_transport: bool,
        mut build_req: F,
    ) -> Result<(u16, String)>
    where
        F: FnMut() -> reqwest::RequestBuilder,
    {
        for attempt in 1..=MAX_HTTP_ATTEMPTS {
            let mut req = build_req();
            if !self.api_key.is_empty() {
                req = req.header("Authorization", self.auth_header());
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let retry_after = resp
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok());
                    let text = resp
                        .text()
                        .await
                        .map_err(|e| OpenWatchError::Transport(e.to_string()))?;
                    if retry_statuses.contains(&status) && attempt < MAX_HTTP_ATTEMPTS {
                        let delay = retry_after
                            .map(|s| Duration::from_secs(s.min(5)))
                            .unwrap_or_else(|| {
                                Duration::from_millis((200u64 * (1u64 << (attempt - 1))).min(2_000))
                            });
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Ok((status, text));
                }
                Err(e) => {
                    if retry_transport && attempt < MAX_HTTP_ATTEMPTS {
                        let delay =
                            Duration::from_millis((200u64 * (1u64 << (attempt - 1))).min(2_000));
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(OpenWatchError::Transport(e.to_string()));
                }
            }
        }
        Err(OpenWatchError::Transport(
            "HTTP request exhausted retries".to_string(),
        ))
    }

    /// Best-effort single-attempt `DELETE /v1/streams/{id}` with a short timeout (`<= 5s`)
    /// used during `close()` and failed-attach cleanup so teardown never stalls on retries.
    async fn delete_stream_best_effort(&self, stream_id: &str) {
        let url = format!("{}/v1/streams/{stream_id}", self.base_url);
        let timeout = Duration::from_secs(DELETE_CLEANUP_TIMEOUT_S);
        let mut req = self.http.delete(&url).timeout(timeout);
        if !self.api_key.is_empty() {
            req = req.header("Authorization", self.auth_header());
        }
        let _ = tokio::time::timeout(timeout, req.send()).await;
    }

    /// `POST /v1/streams` — create a v2 stream and obtain its WebSocket URL and token.
    pub async fn create_stream(&self, config: &StreamConfig) -> Result<CreateStreamResponse> {
        config.validate()?;
        let url = format!("{}/v1/streams", self.base_url);
        let idempotency_key = next_idempotency_key();
        let (status, text) = self
            .send_http_with_policy(CREATE_STREAM_RETRY_STATUSES, false, || {
                self.http
                    .post(&url)
                    .header("Idempotency-Key", &idempotency_key)
                    .json(config)
            })
            .await?;
        if status >= 400 {
            return Err(error_from_http(status, &text));
        }
        serde_json::from_str::<CreateStreamResponse>(&text)
            .map_err(|e| OpenWatchError::Protocol(format!("invalid create_stream JSON: {e}")))
    }

    /// `GET /v1/streams/{id}` — inspect stream status, last seq in/out, and delay.
    pub async fn get_stream(&self, stream_id: &str) -> Result<StreamStatus> {
        let url = format!("{}/v1/streams/{stream_id}", self.base_url);
        let (status, text) = self
            .send_http_with_policy(HTTP_RETRY_STATUSES, true, || self.http.get(&url))
            .await?;
        if status >= 400 {
            return Err(error_from_http(status, &text));
        }
        serde_json::from_str::<StreamStatus>(&text)
            .map_err(|e| OpenWatchError::Protocol(format!("invalid get_stream JSON: {e}")))
    }

    /// `DELETE /v1/streams/{id}` — end the stream.
    pub async fn delete_stream(&self, stream_id: &str) -> Result<()> {
        let url = format!("{}/v1/streams/{stream_id}", self.base_url);
        let (status, text) = self
            .send_http_with_policy(HTTP_RETRY_STATUSES, true, || self.http.delete(&url))
            .await?;
        if status >= 400 && status != 404 {
            return Err(error_from_http(status, &text));
        }
        Ok(())
    }

    /// Create a stream via `POST /v1/streams` and attach to its v2 WebSocket.
    ///
    /// Waits for the server's initial `{"type":"ack","seq":...}` before returning. If attach
    /// fails, deletes the created stream and returns the error.
    pub async fn connect(
        &self,
        config: StreamConfig,
        filters: BTreeMap<String, FilterOptions>,
    ) -> Result<LiveStream> {
        config.validate()?;
        let engine = FilterEngine::new(&config.questions, &filters)?;
        let created = self.create_stream(&config).await?;
        match LiveStream::attach(self.clone(), config, created.clone(), engine).await {
            Ok(stream) => Ok(stream),
            Err(err) => {
                self.delete_stream_best_effort(&created.id).await;
                Err(err)
            }
        }
    }
}

enum OutboundCmd {
    Frame { seq: Option<u64>, encoded: Vec<u8> },
    End(oneshot::Sender<()>),
}

struct SharedState {
    dropped_frames: BTreeMap<String, u64>,
    replay: ReplayBuffer,
    engine: FilterEngine,
    next_image_seq: u64,
    started: Instant,
    last_ms: u64,
    timestamps: BTreeMap<u64, u64>,
    max_fps: Option<f64>,
    last_paced: Option<Instant>,
    state: StreamState,
    last_error: Option<OpenWatchError>,
}

impl SharedState {
    fn elapsed_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    fn record_time(&mut self, seq: u64, t_ms: u64) {
        self.last_ms = t_ms;
        self.timestamps.insert(seq, t_ms);
        if self.timestamps.len() > crate::replay_buffer::DEFAULT_MAX_BUFFER_FRAMES {
            self.timestamps.pop_first();
        }
    }
}

/// An open Span-03 v2 live stream with background WS loop, bidirectional acks,
/// keyframe-aligned VP9 replay buffer, and client-side filters/events/values/timeline.
pub struct LiveStream {
    client: OpenWatchClient,
    stream_id: String,
    shared: Arc<Mutex<SharedState>>,
    cmd_tx: mpsc::Sender<OutboundCmd>,
    close_tx: watch::Sender<bool>,
    results: Arc<BoundedQueue<Result<FrameResult>>>,
    events: Arc<BoundedQueue<StreamEvent>>,
    worker: Mutex<Option<tokio::task::JoinHandle<()>>>,
    deleted: AtomicBool,
}

fn build_ws_attach_url(ws_url: &str, token: &str, ack: u64) -> Result<String> {
    let mut url = Url::parse(ws_url)
        .map_err(|e| OpenWatchError::InvalidConfig(format!("invalid ws_url '{ws_url}': {e}")))?;
    let existing: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| k != "token" && k != "ack")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    {
        let mut pairs = url.query_pairs_mut();
        pairs.clear();
        for (k, v) in existing {
            pairs.append_pair(&k, &v);
        }
        pairs
            .append_pair("token", token)
            .append_pair("ack", &ack.to_string());
    }
    Ok(url.to_string())
}

fn close_code_to_error(code: u16, reason: String) -> OpenWatchError {
    OpenWatchError::Api {
        status: None,
        code: ErrorCode::from_ws_close(code),
        message: if reason.is_empty() {
            format!("WebSocket closed with code {code}")
        } else {
            reason
        },
    }
}

fn validate_answers(
    answers: &[crate::protocol::Answer],
    question_kinds: &BTreeMap<String, Kind>,
) -> Result<()> {
    for ans in answers {
        if !ans.confidence.is_finite() {
            return Err(OpenWatchError::Protocol(format!(
                "non-finite confidence for question '{}'",
                ans.question
            )));
        }
        if let Some(expected_kind) = question_kinds.get(&ans.question) {
            if !ans.value.matches_kind(expected_kind) {
                return Err(OpenWatchError::Protocol(format!(
                    "answer value type mismatch for question '{}'",
                    ans.question
                )));
            }
        }
    }
    Ok(())
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn wait_for_initial_ack(ws: &mut WsStream, deadline: Instant) -> Result<u64> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(OpenWatchError::Transport(
                "timed out waiting for initial server ack".to_string(),
            ));
        }
        let next = tokio::time::timeout(remaining, ws.next())
            .await
            .map_err(|_| {
                OpenWatchError::Transport("timed out waiting for initial server ack".to_string())
            })?;
        match next {
            Some(Ok(Message::Text(txt))) => match serde_json::from_str::<ServerMsg>(&txt) {
                Ok(ServerMsg::Ack { seq }) => return Ok(seq),
                Ok(ServerMsg::Unknown { .. } | ServerMsg::Dropped { .. }) => {
                    // Forward-compatible: ignore unrecognized server message types.
                }
                Ok(ServerMsg::Ended { reason, .. }) => {
                    return Err(OpenWatchError::Protocol(format!(
                        "stream ended before initial ack: {reason}"
                    )));
                }
                Ok(ServerMsg::Result { .. }) => {
                    return Err(OpenWatchError::Protocol(
                        "expected initial server ack, received unexpected message".to_string(),
                    ));
                }
                Err(e) => {
                    return Err(OpenWatchError::Protocol(format!(
                        "malformed initial server message: {e}"
                    )));
                }
            },
            Some(Ok(Message::Ping(p))) => {
                let _ = ws.send(Message::Pong(p)).await;
            }
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(frame))) => {
                let code = frame.as_ref().map(|c| c.code.into()).unwrap_or(1005u16);
                let reason = frame.map(|c| c.reason.to_string()).unwrap_or_default();
                return Err(close_code_to_error(code, reason));
            }
            Some(Ok(_)) => {
                return Err(OpenWatchError::Protocol(
                    "unexpected non-text frame before initial server ack".to_string(),
                ));
            }
            Some(Err(e)) => {
                return Err(OpenWatchError::Transport(format!(
                    "WebSocket error before initial ack: {e}"
                )));
            }
            None => {
                return Err(OpenWatchError::Transport(
                    "WebSocket closed before initial ack".to_string(),
                ));
            }
        }
    }
}

impl LiveStream {
    async fn attach(
        client: OpenWatchClient,
        config: StreamConfig,
        created: CreateStreamResponse,
        engine: FilterEngine,
    ) -> Result<Self> {
        let initial_url = build_ws_attach_url(&created.ws_url, &created.token, 0)?;
        let connect_deadline = Instant::now() + Duration::from_secs(WS_CONNECT_TIMEOUT_S);
        let (mut ws, _) = tokio::time::timeout(
            Duration::from_secs(WS_CONNECT_TIMEOUT_S),
            tokio_tungstenite::connect_async(&initial_url),
        )
        .await
        .map_err(|_| OpenWatchError::Transport("WebSocket connect timed out".to_string()))?
        .map_err(handshake_error)?;

        let initial_ack = wait_for_initial_ack(&mut ws, connect_deadline).await?;

        let mut replay = ReplayBuffer::with_defaults();
        replay.apply_server_ack(initial_ack);

        let question_kinds: BTreeMap<String, Kind> = config
            .questions
            .iter()
            .map(|q| (q.id.clone(), q.kind.clone()))
            .collect();

        let shared = Arc::new(Mutex::new(SharedState {
            dropped_frames: BTreeMap::new(),
            replay,
            engine,
            next_image_seq: 0,
            started: Instant::now(),
            last_ms: 0,
            timestamps: BTreeMap::new(),
            max_fps: None,
            last_paced: None,
            state: StreamState::Open,
            last_error: None,
        }));

        let (cmd_tx, cmd_rx) = mpsc::channel::<OutboundCmd>(MAX_OUTBOUND_QUEUE);
        let (close_tx, close_rx) = watch::channel(false);
        let results = Arc::new(BoundedQueue::new(MAX_RESULT_QUEUE));
        let events = Arc::new(BoundedQueue::new(MAX_EVENT_QUEUE));

        let stream_id = created.id.clone();
        let shared_bg = Arc::clone(&shared);
        let results_bg = Arc::clone(&results);
        let events_bg = Arc::clone(&events);

        let handle = tokio::spawn(async move {
            run_ws_loop(
                ws,
                created,
                question_kinds,
                shared_bg,
                cmd_rx,
                close_rx,
                results_bg,
                events_bg,
            )
            .await;
        });

        Ok(Self {
            client,
            stream_id,
            shared,
            cmd_tx,
            close_tx,
            results,
            events,
            worker: Mutex::new(Some(handle)),
            deleted: AtomicBool::new(false),
        })
    }

    pub fn stream_id(&self) -> &str {
        &self.stream_id
    }

    /// Current connection state (`connecting`, `open`, `reconnecting`, `closing`, `closed`, `failed`).
    pub fn state(&self) -> StreamState {
        self.shared.lock().unwrap().state
    }

    /// Last fatal error if the stream transitioned to [`StreamState::Failed`].
    pub fn last_error(&self) -> Option<OpenWatchError> {
        self.shared.lock().unwrap().last_error.clone()
    }

    pub fn set_max_fps(&self, max_fps: Option<f64>) -> Result<()> {
        if let Some(v) = max_fps {
            if !v.is_finite() || v <= 0.0 {
                return Err(OpenWatchError::InvalidConfig(format!(
                    "max_fps must be finite and > 0, got {v}"
                )));
            }
        }
        let mut st = self.shared.lock().unwrap();
        st.max_fps = max_fps;
        Ok(())
    }

    pub fn should_send(&self) -> bool {
        let st = self.shared.lock().unwrap();
        let Some(max_fps) = st.max_fps else {
            return true;
        };
        let Some(last) = st.last_paced else {
            return true;
        };
        last.elapsed().as_secs_f64() >= (1.0 / max_fps) - 1e-6
    }

    /// Push one raw VP9 frame (frame 0 must be a keyframe).
    ///
    /// Already-encoded VP9 frames are never silently dropped for `max_fps` pacing (use
    /// [`Self::should_send`] before encoding to pace). Sequence assignment and outbound
    /// enqueue occur atomically under the same lock so concurrent callers preserve wire order.
    pub fn send_vp9(&self, vp9_bytes: Vec<u8>) -> Result<Option<u64>> {
        self.send_timed(vp9_bytes, None)
    }

    /// Send a VP9 frame with its elapsed presentation time in milliseconds.
    pub fn send_vp9_at(&self, vp9_bytes: Vec<u8>, t_ms: u64) -> Result<Option<u64>> {
        self.send_timed(vp9_bytes, Some(t_ms))
    }

    fn send_timed(&self, vp9_bytes: Vec<u8>, timestamp: Option<u64>) -> Result<Option<u64>> {
        let mut st = self.shared.lock().unwrap();
        match st.state {
            StreamState::Failed => {
                return Err(st.last_error.clone().unwrap_or(OpenWatchError::Closed));
            }
            StreamState::Closing | StreamState::Closed => {
                return Err(OpenWatchError::Closed);
            }
            StreamState::Connecting | StreamState::Open | StreamState::Reconnecting => {}
        }

        let info = parse_vp9_header(&vp9_bytes)?;
        if st.replay.next_seq() == 0 && !info.is_keyframe {
            return Err(OpenWatchError::InvalidVp9(
                "the first VP9 frame (seq=0) must be a keyframe".to_string(),
            ));
        }

        let permit = self.cmd_tx.try_reserve().map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                OpenWatchError::Transport(format!("outbound queue full ({MAX_OUTBOUND_QUEUE})"))
            }
            mpsc::error::TrySendError::Closed(_) => OpenWatchError::Closed,
        })?;

        let t_ms = timestamp.unwrap_or_else(|| {
            let elapsed = st.elapsed_ms();
            if st.timestamps.is_empty() {
                elapsed
            } else {
                st.last_ms.saturating_add(1).max(elapsed)
            }
        });
        if !st.timestamps.is_empty() && t_ms <= st.last_ms {
            return Err(OpenWatchError::InvalidConfig(
                "t_ms must strictly increase".into(),
            ));
        }
        let seq = st.replay.push_at(vp9_bytes.clone(), t_ms)?;
        st.record_time(seq, t_ms);
        let encoded = encode_v2_frame_at(seq, &vp9_bytes, t_ms)?;
        st.last_paced = Some(Instant::now());
        permit.send(OutboundCmd::Frame {
            seq: Some(seq),
            encoded,
        });
        Ok(Some(seq))
    }

    /// Push one raw JPEG/PNG/WebP image frame to an ingress edge transcoder (e.g. `span-ingress`).
    ///
    /// Skips local VP9 header validation and forwards raw image bytes so the edge container
    /// transcodes them to VP9 and maintains the upstream replay buffer.
    pub fn send_image(&self, image_bytes: Vec<u8>) -> Result<Option<u64>> {
        if image_bytes.is_empty() {
            return Err(OpenWatchError::InvalidConfig(
                "image payload must not be empty".to_string(),
            ));
        }
        let mut st = self.shared.lock().unwrap();
        match st.state {
            StreamState::Failed => {
                return Err(st.last_error.clone().unwrap_or(OpenWatchError::Closed));
            }
            StreamState::Closing | StreamState::Closed => {
                return Err(OpenWatchError::Closed);
            }
            StreamState::Connecting | StreamState::Open | StreamState::Reconnecting => {}
        }
        if let Some(max_fps) = st.max_fps {
            if let Some(last) = st.last_paced {
                if last.elapsed().as_secs_f64() < (1.0 / max_fps) - 1e-6 {
                    return Ok(None);
                }
            }
        }
        let permit = self.cmd_tx.try_reserve().map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                OpenWatchError::Transport(format!("outbound queue full ({MAX_OUTBOUND_QUEUE})"))
            }
            mpsc::error::TrySendError::Closed(_) => OpenWatchError::Closed,
        })?;
        let seq = st.next_image_seq;
        st.next_image_seq += 1;
        let t_ms = st.elapsed_ms();
        st.record_time(seq, t_ms);
        st.last_paced = Some(Instant::now());
        permit.send(OutboundCmd::Frame {
            seq: None,
            encoded: image_bytes,
        });
        Ok(Some(seq))
    }

    /// Wait for the next raw [`FrameResult`], or `Ok(None)` once the stream ends cleanly or times out.
    pub async fn receive_result(&self, timeout: Option<Duration>) -> Result<Option<FrameResult>> {
        let next = match timeout {
            Some(dur) => match tokio::time::timeout(dur, self.results.recv()).await {
                Ok(v) => v,
                Err(_) => return Ok(None),
            },
            None => self.results.recv().await,
        };
        match next {
            Some(Ok(res)) => Ok(Some(res)),
            Some(Err(err)) => Err(err),
            None => Ok(None),
        }
    }

    /// Wait for the next filtered [`StreamEvent`], or `None` once closed or timed out.
    pub async fn receive_event(&self, timeout: Option<Duration>) -> Option<StreamEvent> {
        match timeout {
            Some(dur) => tokio::time::timeout(dur, self.events.recv())
                .await
                .ok()
                .flatten(),
            None => self.events.recv().await,
        }
    }

    /// Snapshot of current filtered watch values (`stream.values`).
    pub fn values(&self) -> BTreeMap<String, serde_json::Value> {
        self.shared.lock().unwrap().engine.values()
    }

    /// Formatted timeline summary (`stream.timeline.to_text()`).
    pub fn timeline_text(&self) -> String {
        self.shared.lock().unwrap().engine.timeline_text()
    }

    /// Current server ack (frames below this seq have been durably committed and trimmed).
    pub fn server_ack(&self) -> u64 {
        self.shared.lock().unwrap().replay.server_ack()
    }

    /// Cumulative ingress image drops by reason.
    pub fn dropped_frames(&self) -> BTreeMap<String, u64> {
        self.shared.lock().unwrap().dropped_frames.clone()
    }

    /// Current client ack (results below this seq have been received).
    pub fn client_ack(&self) -> u64 {
        self.shared.lock().unwrap().replay.client_ack()
    }

    /// Gracefully flush accepted frames, send `{"type":"end"}`, drain `ended`, cancel any active
    /// reconnect promptly, finalize active states, and delete the stream.
    pub async fn close(&self) -> Result<()> {
        let should_send_end = {
            let mut st = self.shared.lock().unwrap();
            match st.state {
                StreamState::Closed | StreamState::Failed => false,
                StreamState::Closing => false,
                StreamState::Connecting | StreamState::Open | StreamState::Reconnecting => {
                    st.state = StreamState::Closing;
                    true
                }
            }
        };

        // Signal reconnect loop (if active) to abort immediately without blocking.
        let _ = self.close_tx.send(true);

        if should_send_end {
            let (done_tx, done_rx) = oneshot::channel();
            if tokio::time::timeout(
                Duration::from_secs(END_DRAIN_TIMEOUT_S),
                self.cmd_tx.send(OutboundCmd::End(done_tx)),
            )
            .await
            .is_ok()
            {
                let _ =
                    tokio::time::timeout(Duration::from_secs(END_DRAIN_TIMEOUT_S), done_rx).await;
            }
        }

        let handle = self.worker.lock().unwrap().take();
        if let Some(mut h) = handle {
            if tokio::time::timeout(Duration::from_secs(2), &mut h)
                .await
                .is_err()
            {
                h.abort();
            }
        }

        {
            let mut st = self.shared.lock().unwrap();
            if !st.state.is_terminal() {
                st.state = StreamState::Closed;
            }
        }

        if !self.deleted.swap(true, Ordering::SeqCst) {
            self.client.delete_stream_best_effort(&self.stream_id).await;
        }
        Ok(())
    }
}

fn mark_failed(
    shared: &Arc<Mutex<SharedState>>,
    results: &Arc<BoundedQueue<Result<FrameResult>>>,
    err: OpenWatchError,
) {
    {
        let mut st = shared.lock().unwrap();
        st.state = StreamState::Failed;
        st.last_error = Some(err.clone());
    }
    results.push_preserving(Err(err), |r| r.is_err());
}

// Both an explicit close and dropping the last LiveStream cancel reconnect.
// A closed watch stays ready even when its last value was false.
fn close_requested(rx: &watch::Receiver<bool>) -> bool {
    rx.has_changed().is_err() || *rx.borrow()
}

async fn wait_for_close(rx: &mut watch::Receiver<bool>) {
    let _ = rx.wait_for(|closed| *closed).await;
}

#[allow(clippy::too_many_arguments)]
async fn run_ws_loop(
    mut ws: WsStream,
    created: CreateStreamResponse,
    question_kinds: BTreeMap<String, Kind>,
    shared: Arc<Mutex<SharedState>>,
    mut cmd_rx: mpsc::Receiver<OutboundCmd>,
    mut close_rx: watch::Receiver<bool>,
    results: Arc<BoundedQueue<Result<FrameResult>>>,
    events: Arc<BoundedQueue<StreamEvent>>,
) {
    let mut ack_interval = tokio::time::interval(Duration::from_secs(ACK_INTERVAL_S));
    ack_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut next_ping = tokio::time::Instant::now() + PING_INTERVAL;
    let mut read_deadline = tokio::time::Instant::now() + READ_TIMEOUT;
    let mut last_sent_ack: u64 = 0;
    let mut image_base: u64 = 0;
    let mut ending_tx: Option<oneshot::Sender<()>> = None;
    let mut end_drain_deadline: Option<tokio::time::Instant> = None;
    let mut reconnecting = false;
    let mut reconnect_deadline: Option<Instant> = None;
    let mut pre_drop_progress: Option<(u64, u64)> = None;
    let mut replayed_up_to: Option<u64> = None;
    let deadline_secs = created.hold_seconds.max(1);
    let mut last_attached_at = Instant::now();

    loop {
        if reconnecting {
            if close_requested(&close_rx) || ending_tx.is_some() {
                break;
            }

            // N4: If the stream stayed attached and healthy for at least `hold_seconds`,
            // clear any stale reconnect_deadline from a prior drop before arming a new one.
            if reconnect_deadline.is_some()
                && last_attached_at.elapsed() >= Duration::from_secs(deadline_secs)
            {
                reconnect_deadline = None;
                pre_drop_progress = None;
            }

            {
                let mut st = shared.lock().unwrap();
                if st.state != StreamState::Closing && !st.state.is_terminal() {
                    st.state = StreamState::Reconnecting;
                }
                if pre_drop_progress.is_none() {
                    pre_drop_progress = Some((st.replay.client_ack(), st.replay.server_ack()));
                }
            }

            // Persistent hold deadline: initialized once on first drop and never reset
            // until forward progress (new result or server_ack advance) or a sustained
            // healthy attach window (>= hold_seconds) is observed.
            let deadline = *reconnect_deadline
                .get_or_insert_with(|| Instant::now() + Duration::from_secs(deadline_secs));
            let mut attempt: u32 = 0;
            let mut reconnected = false;
            let mut clean_ended = false;
            let mut client_cancelled = false;
            let mut fatal_err: Option<OpenWatchError> = None;

            while Instant::now() < deadline {
                if close_requested(&close_rx) {
                    client_cancelled = true;
                    break;
                }
                attempt += 1;
                let backoff_ms = (200u64 * (1u64 << attempt.min(5))).min(3_000);
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let sleep_dur = Duration::from_millis(backoff_ms).min(remaining);
                tokio::select! {
                    _ = wait_for_close(&mut close_rx) => {
                        client_cancelled = true;
                        break;
                    }
                    _ = tokio::time::sleep(sleep_dur) => {}
                }
                if close_requested(&close_rx) {
                    client_cancelled = true;
                    break;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }

                let client_ack = shared.lock().unwrap().replay.client_ack();
                let Ok(mut url) = build_ws_attach_url(&created.ws_url, &created.token, client_ack)
                else {
                    break;
                };

                if image_base > 0 {
                    let elapsed = shared.lock().unwrap().elapsed_ms();
                    url.push_str(&format!(
                        "&image_base={image_base}&image_elapsed_ms={elapsed}"
                    ));
                }
                let connect_timeout = Duration::from_secs(WS_CONNECT_TIMEOUT_S).min(remaining);
                let connect_res = tokio::select! {
                    _ = wait_for_close(&mut close_rx) => {
                        client_cancelled = true;
                        break;
                    }
                    res = tokio::time::timeout(connect_timeout, tokio_tungstenite::connect_async(&url)) => res,
                };
                let mut new_ws = match connect_res {
                    Ok(Ok((socket, _))) => socket,
                    Ok(Err(error)) => {
                        let err = handshake_error(error);
                        if let OpenWatchError::Api {
                            status: Some(status),
                            ..
                        } = &err
                        {
                            if !HTTP_RETRY_STATUSES.contains(status) {
                                fatal_err = Some(err);
                                break;
                            }
                        }
                        continue;
                    }
                    Err(_) => continue,
                };

                let mut ack_seq_opt: Option<u64> = None;
                loop {
                    let ack_remaining = deadline.saturating_duration_since(Instant::now());
                    if ack_remaining.is_zero() {
                        break;
                    }
                    let ack_timeout = Duration::from_secs(WS_CONNECT_TIMEOUT_S).min(ack_remaining);
                    let first_msg = tokio::select! {
                        _ = wait_for_close(&mut close_rx) => {
                            client_cancelled = true;
                            break;
                        }
                        res = tokio::time::timeout(ack_timeout, new_ws.next()) => res,
                    };

                    match first_msg {
                        Ok(Some(Ok(Message::Text(txt)))) => {
                            match serde_json::from_str::<ServerMsg>(&txt) {
                                Ok(ServerMsg::Ack { seq }) => {
                                    ack_seq_opt = Some(seq);
                                    break;
                                }
                                Ok(ServerMsg::Unknown { .. } | ServerMsg::Dropped { .. }) => {
                                    // Forward-compatible: ignore unrecognized server message types.
                                    continue;
                                }
                                Ok(ServerMsg::Ended { .. }) => {
                                    clean_ended = true;
                                    let _ = new_ws.close(None).await;
                                    break;
                                }
                                Ok(ServerMsg::Result { .. }) => {
                                    fatal_err = Some(OpenWatchError::Protocol(
                                        "unexpected server message before reattach ack".to_string(),
                                    ));
                                    let _ = new_ws.close(None).await;
                                    break;
                                }
                                Err(e) => {
                                    fatal_err = Some(OpenWatchError::Protocol(format!(
                                        "malformed server message on reattach: {e}"
                                    )));
                                    let _ = new_ws.close(None).await;
                                    break;
                                }
                            }
                        }
                        Ok(Some(Ok(Message::Ping(p)))) => {
                            let _ = new_ws.send(Message::Pong(p)).await;
                        }
                        Ok(Some(Ok(Message::Pong(_)))) => {}
                        Ok(Some(Ok(Message::Close(frame)))) => {
                            let code = frame.as_ref().map(|c| c.code.into()).unwrap_or(1005u16);
                            let reason = frame.map(|c| c.reason.to_string()).unwrap_or_default();
                            match classify_close_code(code) {
                                CloseAction::CleanEnd => {
                                    clean_ended = true;
                                }
                                CloseAction::Reconnect => {
                                    // Retryable close code: retry until persistent hold deadline.
                                }
                                _ => {
                                    fatal_err = Some(close_code_to_error(code, reason));
                                }
                            }
                            break;
                        }
                        _ => {
                            // Timed out, closed without frame, or transport error -> retry until deadline.
                            break;
                        }
                    }
                }

                if client_cancelled || clean_ended || fatal_err.is_some() {
                    break;
                }
                let Some(seq) = ack_seq_opt else {
                    continue;
                };

                let (encoded_frames, max_seq) = {
                    let mut st = shared.lock().unwrap();
                    st.replay.apply_server_ack(seq);
                    let frames = st.replay.frames_from(seq);
                    let max_s = frames.last().map(|f| f.seq);
                    let enc = frames
                        .into_iter()
                        .map(|f| encode_v2_frame_at(f.seq, &f.vp9, f.t_ms))
                        .collect::<Result<Vec<_>>>();
                    (enc, max_s)
                };
                let to_replay = match encoded_frames {
                    Ok(frames) => frames,
                    Err(err) => {
                        fatal_err = Some(err);
                        break;
                    }
                };
                let mut send_ok = true;
                for encoded in to_replay {
                    if close_requested(&close_rx) {
                        client_cancelled = true;
                        send_ok = false;
                        break;
                    }
                    if !matches!(
                        tokio::time::timeout(
                            deadline.saturating_duration_since(Instant::now()),
                            new_ws.send(Message::Binary(encoded.into()))
                        )
                        .await,
                        Ok(Ok(()))
                    ) {
                        send_ok = false;
                        break;
                    }
                }
                if client_cancelled {
                    let _ = new_ws.close(None).await;
                    break;
                }
                if send_ok {
                    ws = new_ws;
                    next_ping = tokio::time::Instant::now() + PING_INTERVAL;
                    read_deadline = tokio::time::Instant::now() + READ_TIMEOUT;
                    last_attached_at = Instant::now();
                    replayed_up_to = match (replayed_up_to, max_seq) {
                        (Some(a), Some(b)) => Some(a.max(b)),
                        (a, b) => a.or(b),
                    };
                    // P3: only reset hold deadline if server_ack actually advanced
                    // past pre-drop progress; otherwise keep deadline persistent.
                    if let Some((_, pre_server)) = pre_drop_progress {
                        if seq > pre_server {
                            reconnect_deadline = None;
                            pre_drop_progress = None;
                        }
                    }
                    {
                        let mut st = shared.lock().unwrap();
                        if st.state == StreamState::Reconnecting {
                            st.state = StreamState::Open;
                        }
                    }
                    reconnected = true;
                    break;
                }
            }

            if client_cancelled || clean_ended {
                break;
            }
            if let Some(err) = fatal_err {
                mark_failed(&shared, &results, err);
                break;
            }
            if !reconnected {
                mark_failed(
                    &shared,
                    &results,
                    OpenWatchError::Transport(
                        "failed to reconnect within hold_seconds".to_string(),
                    ),
                );
                break;
            }
            reconnecting = false;
        }

        tokio::select! {
            _ = async {
                if let Some(dl) = end_drain_deadline {
                    tokio::time::sleep_until(dl).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                break;
            }
            _ = tokio::time::sleep_until(read_deadline), if ending_tx.is_none() => {
                reconnecting = true;
            }
            _ = tokio::time::sleep_until(next_ping), if ending_tx.is_none() => {
                next_ping = tokio::time::Instant::now() + PING_INTERVAL;
                if !matches!(tokio::time::timeout_at(read_deadline, ws.send(Message::Ping(Default::default()))).await, Ok(Ok(()))) {
                    reconnecting = true;
                }
            }
            _ = ack_interval.tick(), if ending_tx.is_none() => {
                let cur_ack = shared.lock().unwrap().replay.client_ack();
                if cur_ack > last_sent_ack {
                    if let Ok(txt) = serde_json::to_string(&ClientMsg::Ack { seq: cur_ack }) {
                        if matches!(tokio::time::timeout_at(read_deadline, ws.send(Message::Text(txt.into()))).await, Ok(Ok(()))) {
                            last_sent_ack = cur_ack;
                        } else {
                            reconnecting = true;
                        }
                    }
                }
            }
            cmd = cmd_rx.recv(), if ending_tx.is_none() => {
                match cmd {
                    Some(OutboundCmd::Frame { seq, encoded }) => {
                        // H4: skip queued frames already sent by reconnect replay.
                        if let (Some(s), Some(max_replayed)) = (seq, replayed_up_to) {
                            if s <= max_replayed {
                                continue;
                            }
                        }
                        if seq.is_none() { image_base += 1; }
                        if !matches!(tokio::time::timeout_at(read_deadline, ws.send(Message::Binary(encoded.into()))).await, Ok(Ok(()))) {
                            reconnecting = true;
                        }
                    }
                    Some(OutboundCmd::End(done)) => {
                        ending_tx = Some(done);
                        end_drain_deadline = Some(
                            tokio::time::Instant::now() + Duration::from_secs(END_DRAIN_TIMEOUT_S)
                        );
                        if let Ok(txt) = serde_json::to_string(&ClientMsg::End) {
                            if !matches!(tokio::time::timeout_at(read_deadline, ws.send(Message::Text(txt.into()))).await, Ok(Ok(()))) {
                                mark_failed(&shared, &results, OpenWatchError::Transport("failed to send end".into()));
                                break;
                            }
                        }
                    }
                    None => break,
                }
            }
            incoming = ws.next() => {
                read_deadline = tokio::time::Instant::now() + READ_TIMEOUT;
                match incoming {
                    Some(Ok(Message::Text(txt))) => {
                        match serde_json::from_str::<ServerMsg>(&txt) {
                            Ok(ServerMsg::Ack { seq }) => {
                                shared.lock().unwrap().replay.apply_server_ack(seq);
                                if let Some((_, pre_server)) = pre_drop_progress {
                                    if seq > pre_server {
                                        reconnect_deadline = None;
                                        pre_drop_progress = None;
                                    }
                                }
                            }
                            Ok(ServerMsg::Dropped { count, reason }) => {
                                let mut st = shared.lock().unwrap();
                                let total = st.dropped_frames.entry(reason).or_default();
                                *total = total.saturating_add(count);
                            }
                            Ok(ServerMsg::Result { seq, client_seq, answers, error, latency_ms }) => {
                                let answers_vec = answers.unwrap_or_default();
                                if let Err(proto_err) = validate_answers(&answers_vec, &question_kinds) {
                                    let _ = ws.close(None).await;
                                    mark_failed(&shared, &results, proto_err);
                                    break;
                                }

                                // P4: drop results with seq < client_ack BEFORE delivery and filter evaluation.
                                let current_client_ack = shared.lock().unwrap().replay.client_ack();
                                if seq < current_client_ack {
                                    continue;
                                }

                                let t = {
                                    let st = shared.lock().unwrap();
                                    st.timestamps.get(&client_seq.unwrap_or(seq)).copied().unwrap_or_else(||st.elapsed_ms()) as f64 / 1000.0
                                };
                                let fr = FrameResult {
                                    client_seq,
                                    seq,
                                    t: (t * 1e6).round() / 1e6,
                                    answers: answers_vec,
                                    error: error.map(|e| e.to_string()),
                                    latency_ms,
                                };
                                let (emitted, new_client_ack) = {
                                    let mut st = shared.lock().unwrap();
                                    st.replay.record_result_received(seq);
                                    let evs = st.engine.process_frame(&fr);
                                    (evs, st.replay.client_ack())
                                };
                                // P3: forward progress clears the persistent hold deadline.
                                if let Some((pre_client, _)) = pre_drop_progress {
                                    if new_client_ack > pre_client {
                                        reconnect_deadline = None;
                                        pre_drop_progress = None;
                                    }
                                }
                                for ev in emitted {
                                    events.push_preserving(ev, |e| {
                                        matches!(e, StreamEvent::StateEnded { .. })
                                    });
                                }
                                results.push_preserving(Ok(fr), |r| r.is_err());
                            }
                            Ok(ServerMsg::Ended { .. }) => {
                                break;
                            }
                            Ok(ServerMsg::Unknown { .. }) => {
                                // Forward-compatible: ignore unrecognized server message types.
                            }
                            Err(e) => {
                                // P2: malformed server JSON transitions stream to Failed without advancing client_ack.
                                let _ = ws.close(None).await;
                                mark_failed(
                                    &shared,
                                    &results,
                                    OpenWatchError::Protocol(format!(
                                        "malformed server message: {e}"
                                    )),
                                );
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Close(frame))) => {
                        let code = frame.as_ref().map(|c| c.code.into()).unwrap_or(1005u16);
                        let reason = frame.map(|c| c.reason.to_string()).unwrap_or_default();
                        if ending_tx.is_some() {
                            if code != 1000 {
                                mark_failed(&shared, &results, OpenWatchError::Transport(
                                    format!("WebSocket closed during drain ({code})")
                                ));
                            }
                            break;
                        }
                        match classify_close_code(code) {
                            CloseAction::CleanEnd => break,
                            CloseAction::Reconnect => {
                                reconnecting = true;
                            }
                            _ => {
                                mark_failed(&shared, &results, close_code_to_error(code, reason));
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => {
                        if ending_tx.is_some() {
                            mark_failed(&shared, &results, OpenWatchError::Transport("connection lost during drain".into()));
                            break;
                        }
                        reconnecting = true;
                    }
                }
            }
        }
    }

    let final_events = {
        let mut st = shared.lock().unwrap();
        if st.state != StreamState::Failed {
            st.state = StreamState::Closed;
        }
        st.engine.finish("stream_ended")
    };
    for ev in final_events {
        events.push_preserving(ev, |e| matches!(e, StreamEvent::StateEnded { .. }));
    }
    events.close();
    results.close();
    if let Some(done) = ending_tx {
        let _ = done.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reconnect_cancelled_when_stream_is_dropped_or_closed() {
        for explicit in [false, true] {
            let (tx, mut rx) = watch::channel(false);
            let cancel = wait_for_close(&mut rx);
            tokio::pin!(cancel);
            assert!(futures_util::poll!(&mut cancel).is_pending());
            if explicit {
                tx.send(true).unwrap();
            } else {
                drop(tx);
            }
            assert!(futures_util::poll!(&mut cancel).is_ready());
        }
    }
}
