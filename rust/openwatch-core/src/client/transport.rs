use super::*;

fn handshake_error(error: tokio_tungstenite::tungstenite::Error) -> OpenWatchError {
    if let tokio_tungstenite::tungstenite::Error::Http(response) = error {
        let body = response.body().as_deref().unwrap_or_default();
        return error_from_http(response.status().as_u16(), &String::from_utf8_lossy(body));
    }
    OpenWatchError::Transport(format!("WebSocket connect failed: {error}"))
}

pub(super) fn build_ws_attach_url(ws_url: &str, token: &str, ack: u64) -> Result<Url> {
    let mut url = Url::parse(ws_url)
        .map_err(|e| OpenWatchError::InvalidConfig(format!("invalid ws_url '{ws_url}': {e}")))?;
    let existing: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(k, _)| {
            !matches!(
                k.as_ref(),
                "token" | "ack" | "image_base" | "image_elapsed_ms"
            )
        })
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
    Ok(url)
}

pub(super) fn close_code_to_error(code: u16, reason: String) -> OpenWatchError {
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

pub(super) type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn await_ack(ws: &mut WsStream, deadline: Instant, resuming: bool) -> Result<Option<u64>> {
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
                Ok(ServerMsg::Ack { seq }) => return Ok(Some(seq)),
                Ok(ServerMsg::Unknown { .. } | ServerMsg::Dropped { .. }) => {
                    // Forward-compatible: ignore unrecognized server message types.
                }
                Ok(ServerMsg::Ended { .. }) if resuming => return Ok(None),
                Ok(ServerMsg::Ended { reason, .. }) => {
                    return Err(OpenWatchError::Protocol(format!(
                        "stream ended before initial ack: {reason}"
                    )));
                }
                Ok(ServerMsg::Error { code, message }) => {
                    return Err(OpenWatchError::from_server(&code, message))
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
                if !send_message(ws, Message::Pong(p)).await {
                    return Err(OpenWatchError::Transport("failed to send pong".into()));
                }
            }
            Some(Ok(Message::Pong(_))) => {}
            Some(Ok(Message::Close(frame))) => {
                let code = frame.as_ref().map(|c| c.code.into()).unwrap_or(1005u16);
                let reason = frame.map(|c| c.reason.to_string()).unwrap_or_default();
                if resuming {
                    match classify_close_code(code) {
                        CloseAction::CleanEnd => return Ok(None),
                        CloseAction::Reconnect => return Err(OpenWatchError::Transport(reason)),
                        _ => {}
                    }
                }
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

/// Apply a single deadline to the upgrade and initial ack, including ping writes.
/// A clean end on resume is terminal, while a new stream must first acknowledge.
pub(super) async fn connect_and_await_ack(
    url: &str,
    deadline: Instant,
    resuming: bool,
) -> Result<Option<(WsStream, u64)>> {
    let timeout = deadline
        .saturating_duration_since(Instant::now())
        .min(Duration::from_secs(WS_CONNECT_TIMEOUT_S));
    tokio::time::timeout(timeout, async {
        let (mut ws, _) = tokio_tungstenite::connect_async(url)
            .await
            .map_err(handshake_error)?;
        Ok(await_ack(&mut ws, deadline, resuming)
            .await?
            .map(|seq| (ws, seq)))
    })
    .await
    .map_err(|_| OpenWatchError::Transport("WebSocket attach timed out".into()))?
}
