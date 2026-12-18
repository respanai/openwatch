use super::*;

pub(super) enum Action {
    Continue,
    Reconnect,
    End,
}

impl Session {
    pub(super) async fn on_message(
        &self,
        incoming: Option<std::result::Result<Message, tokio_tungstenite::tungstenite::Error>>,
        ws: &mut WsStream,
        reconnect: &mut ReconnectController,
        draining: bool,
    ) -> Result<Action> {
        match incoming {
            Some(Ok(Message::Text(txt))) => self.dispatch(&txt, reconnect),
            Some(Ok(Message::Close(frame))) => {
                let code = frame.as_ref().map(|c| c.code.into()).unwrap_or(1005u16);
                match classify_close_code(code) {
                    CloseAction::CleanEnd => Ok(Action::End),
                    CloseAction::Reconnect if draining => Err(OpenWatchError::Transport(format!(
                        "WebSocket closed during drain ({code})"
                    ))),
                    CloseAction::Reconnect => Ok(Action::Reconnect),
                    _ => Err(close_code_to_error(
                        code,
                        frame.map(|c| c.reason.to_string()).unwrap_or_default(),
                    )),
                }
            }
            Some(Ok(Message::Ping(p))) => {
                if send_message(ws, Message::Pong(p)).await {
                    return Ok(Action::Continue);
                }
                if draining {
                    return Err(OpenWatchError::Transport("pong failed during drain".into()));
                }
                Ok(Action::Reconnect)
            }
            Some(Ok(_)) => Ok(Action::Continue),
            _ if draining => Err(OpenWatchError::Transport(
                "connection lost during drain".into(),
            )),
            _ => Ok(Action::Reconnect),
        }
    }

    pub(super) fn dispatch(
        &self,
        text: &str,
        reconnect: &mut ReconnectController,
    ) -> Result<Action> {
        let message = serde_json::from_str::<ServerMsg>(text)
            .map_err(|err| OpenWatchError::Protocol(format!("malformed server message: {err}")))?;
        match message {
            ServerMsg::Ack { seq } => {
                self.shared.lock().unwrap().replay.apply_server_ack(seq);
                reconnect.server_progress(seq);
            }
            ServerMsg::Dropped { count, reason } => {
                let mut st = self.shared.lock().unwrap();
                let total = st.dropped_frames.entry(reason).or_default();
                *total = total.saturating_add(count);
            }
            ServerMsg::Result {
                seq,
                client_seq,
                answers,
                error,
                latency_ms,
            } => {
                let answers = answers.unwrap_or_default();
                validate_answers(&answers, &self.question_kinds)?;
                // Reject duplicates before any filter or delivery side effects.
                let t = {
                    let mut st = self.shared.lock().unwrap();
                    if seq < st.replay.client_ack() {
                        return Ok(Action::Continue);
                    }
                    let ms = st
                        .timestamps
                        .get(&client_seq.unwrap_or(seq))
                        .copied()
                        .unwrap_or_else(|| st.elapsed_ms());
                    st.replay.record_result_received(seq);
                    reconnect.client_progress(st.replay.client_ack());
                    ms as f64 / 1000.0
                };
                let frame = FrameResult {
                    seq,
                    client_seq,
                    t,
                    answers,
                    error: error.map(|e| match e {
                        serde_json::Value::String(s) => s,
                        other => other.to_string(),
                    }),
                    latency_ms,
                };
                let emitted = self.engine.lock().unwrap().process_frame(&frame);
                for ev in emitted {
                    self.events
                        .push_preserving(ev, |e| matches!(e, StreamEvent::StateEnded { .. }));
                }
                self.results.push_preserving(Ok(frame), Result::is_err);
            }
            ServerMsg::Error { code, message } => {
                return Err(OpenWatchError::from_server(&code, message))
            }
            ServerMsg::Ended { .. } => return Ok(Action::End),
            ServerMsg::Unknown { .. } => {}
        }
        Ok(Action::Continue)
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
