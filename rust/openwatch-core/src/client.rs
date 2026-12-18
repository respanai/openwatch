//! Async Span-03 v2 HTTP + WebSocket client with keyframe-aligned VP9 replay buffer,
//! bidirectional acks, reconnect/resume, bounded queues, and integrated [`FilterEngine`].

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{Sink, SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::Message;
use url::Url;

use crate::engine::{FilterEngine, FilterOptions, StreamEvent};
use crate::error::{error_from_http, ErrorCode, OpenWatchError, Result};
use crate::protocol::{
    classify_close_code, ClientMsg, CloseAction, CreateStreamResponse, FrameResult, Kind,
    ServerMsg, StreamConfig, StreamState, StreamStatus, ACK_INTERVAL_S, DEFAULT_BASE_URL,
    END_DRAIN_TIMEOUT_S, HTTP_REQUEST_TIMEOUT_S, HTTP_RETRY_STATUSES, MAX_EVENT_QUEUE,
    MAX_OUTBOUND_QUEUE, MAX_RESULT_QUEUE, WS_CONNECT_TIMEOUT_S, WS_PING_INTERVAL_S,
    WS_READ_TIMEOUT_S, WS_WRITE_TIMEOUT_S,
};
use crate::replay_buffer::ReplayBuffer;
use crate::vp9::pack_vp9;

const PING_INTERVAL: Duration = Duration::from_secs(WS_PING_INTERVAL_S);
const READ_TIMEOUT: Duration = Duration::from_secs(WS_READ_TIMEOUT_S);
const WRITE_TIMEOUT: Duration = Duration::from_secs(WS_WRITE_TIMEOUT_S);

/// Send one message, reporting whether it was written within [`WRITE_TIMEOUT`].
/// The budget is the write's own: a quiet server must not shorten it.
async fn send_message<S>(ws: &mut S, message: Message) -> bool
where
    S: Sink<Message> + Unpin,
{
    matches!(
        tokio::time::timeout(WRITE_TIMEOUT, ws.send(message)).await,
        Ok(Ok(()))
    )
}

mod delivery;
mod queue;
mod reconnect;
mod transport;
use queue::BoundedQueue;
use reconnect::ReconnectController;
use transport::{build_ws_attach_url, close_code_to_error, connect_and_await_ack, WsStream};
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

    fn stream_url(&self, id: &str) -> Result<String> {
        if matches!(id, "" | "." | "..") {
            return Err(OpenWatchError::InvalidConfig("invalid stream id".into()));
        }
        let mut url = Url::parse(&format!("{}/v1/streams", self.base_url))
            .map_err(|e| OpenWatchError::InvalidConfig(e.to_string()))?;
        url.path_segments_mut()
            .map_err(|_| OpenWatchError::InvalidConfig("invalid base URL".into()))?
            .push(id);
        Ok(url.into())
    }

    /// Best-effort single-attempt `DELETE /v1/streams/{id}` with a short timeout (`<= 5s`)
    /// used during `close()` and failed-attach cleanup so teardown never stalls on retries.
    async fn delete_stream_best_effort(&self, stream_id: &str) {
        let Ok(url) = self.stream_url(stream_id) else {
            return;
        };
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
        let url = self.stream_url(stream_id)?;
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
        let url = self.stream_url(stream_id)?;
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
    engine: Arc<Mutex<FilterEngine>>,
    client: OpenWatchClient,
    stream_id: String,
    shared: Arc<Mutex<SharedState>>,
    cmd_tx: mpsc::Sender<OutboundCmd>,
    close_tx: watch::Sender<bool>,
    results: Arc<BoundedQueue<Result<FrameResult>>>,
    events: Arc<BoundedQueue<StreamEvent>>,
    worker: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    deleted: AtomicBool,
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

        let (ws, initial_ack) =
            connect_and_await_ack(initial_url.as_str(), connect_deadline, false)
                .await?
                .ok_or_else(|| {
                    OpenWatchError::Protocol("stream ended before initial ack".into())
                })?;
        let mut replay = ReplayBuffer::with_defaults();
        replay.apply_server_ack(initial_ack);

        let question_kinds: BTreeMap<String, Kind> = config
            .questions
            .iter()
            .map(|q| (q.id.clone(), q.kind.clone()))
            .collect();

        let engine = Arc::new(Mutex::new(engine));
        let background_engine = Arc::clone(&engine);
        let shared = Arc::new(Mutex::new(SharedState {
            dropped_frames: BTreeMap::new(),
            replay,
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
                background_engine,
                cmd_rx,
                close_rx,
                results_bg,
                events_bg,
            )
            .await;
        });

        Ok(Self {
            client,
            engine,
            stream_id,
            shared,
            cmd_tx,
            close_tx,
            results,
            events,
            worker: tokio::sync::Mutex::new(Some(handle)),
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
        let encoded = pack_vp9(seq, &vp9_bytes, t_ms);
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
        self.engine.lock().unwrap().values()
    }

    /// Formatted timeline summary (`stream.timeline.to_text()`).
    pub fn timeline_text(&self) -> String {
        self.engine.lock().unwrap().timeline_text()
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
        // Serialize the entire drain, join and delete sequence, including concurrent callers.
        let mut worker = self.worker.lock().await;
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

        if let Some(h) = worker.as_mut() {
            if tokio::time::timeout(Duration::from_secs(2), &mut *h)
                .await
                .is_err()
            {
                h.abort();
                let _ = h.await;
            }
        }

        {
            let mut st = self.shared.lock().unwrap();
            if !st.state.is_terminal() {
                st.state = StreamState::Closed;
            }
        }

        self.results.close();
        self.events.close();
        *worker = None;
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
    engine: Arc<Mutex<FilterEngine>>,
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
    let mut reconnect = ReconnectController::new();
    let delivery = delivery::Delivery {
        shared: &shared,
        engine: &engine,
        results: &results,
        events: &events,
        question_kinds,
    };
    let mut replayed_up_to: Option<u64> = None;

    loop {
        if reconnecting {
            if close_requested(&close_rx) || ending_tx.is_some() {
                break;
            }

            drop(ws); // Release the previous attachment before opening the next one.
            let resumed = tokio::select! {
                _ = wait_for_close(&mut close_rx) => break,
                res = reconnect.resume(&created, &shared, image_base) => res,
            };
            match resumed {
                Ok(Some((socket, max_seq))) => {
                    ws = socket;
                    next_ping = tokio::time::Instant::now() + PING_INTERVAL;
                    read_deadline = tokio::time::Instant::now() + READ_TIMEOUT;
                    replayed_up_to = replayed_up_to.max(max_seq);
                    reconnecting = false;
                }
                Ok(None) => break,
                Err(err) => {
                    mark_failed(&shared, &results, err);
                    break;
                }
            }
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
                if !send_message(&mut ws, Message::Ping(Default::default())).await {
                    reconnecting = true;
                }
            }
            _ = ack_interval.tick(), if ending_tx.is_none() => {
                let cur_ack = shared.lock().unwrap().replay.client_ack();
                if cur_ack > last_sent_ack {
                    if let Ok(txt) = serde_json::to_string(&ClientMsg::Ack { seq: cur_ack }) {
                        if send_message(&mut ws, Message::Text(txt.into())).await {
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
                        // skip queued frames already sent by reconnect replay.
                        if let (Some(s), Some(max_replayed)) = (seq, replayed_up_to) {
                            if s <= max_replayed {
                                continue;
                            }
                        }
                        if seq.is_none() { image_base += 1; }
                        if !send_message(&mut ws, Message::Binary(encoded.into())).await {
                            reconnecting = true;
                        }
                    }
                    Some(OutboundCmd::End(done)) => {
                        ending_tx = Some(done);
                        end_drain_deadline = Some(
                            tokio::time::Instant::now() + Duration::from_secs(END_DRAIN_TIMEOUT_S)
                        );
                        if let Ok(txt) = serde_json::to_string(&ClientMsg::End) {
                            if !send_message(&mut ws, Message::Text(txt.into())).await {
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
                        match delivery.dispatch(&txt, &mut reconnect) {
                            Ok(delivery::Action::End) => break,
                            Ok(delivery::Action::Continue) => {}
                            Err(err) => {
                                mark_failed(&shared, &results, err);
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
                        if !send_message(&mut ws, Message::Pong(p)).await { reconnecting = true; }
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

    {
        let mut st = shared.lock().unwrap();
        if st.state != StreamState::Failed {
            st.state = StreamState::Closed;
        }
    }
    let final_events = engine.lock().unwrap().finish("stream_ended");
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
    use futures_util::sink;
    #[test]
    fn stream_url_escapes_path_segments() {
        let client = OpenWatchClient::new("key", Some("https://example.com/prefix")).unwrap();
        assert_eq!(
            client.stream_url("a/../b?#").unwrap(),
            "https://example.com/prefix/v1/streams/a%2F..%2Fb%3F%23"
        );
    }
    #[tokio::test(start_paused = true)]
    async fn a_write_gets_its_full_budget_and_no_more() {
        for (write, sent) in [
            (WRITE_TIMEOUT - Duration::from_secs(1), true),
            (Duration::MAX, false),
        ] {
            let mut ws = Box::pin(sink::unfold((), |(), _: Message| async move {
                tokio::time::sleep(write).await;
                Ok::<_, std::convert::Infallible>(())
            }));
            let started = tokio::time::Instant::now();
            assert_eq!(send_message(&mut ws, Message::Text("x".into())).await, sent);
            assert!(started.elapsed() <= WRITE_TIMEOUT + Duration::from_millis(10));
        }
    }
}
