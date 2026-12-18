use super::*;

pub(super) struct Delivery<'a> {
    pub shared: &'a Mutex<SharedState>,
    pub engine: &'a Mutex<FilterEngine>,
    pub results: &'a BoundedQueue<Result<FrameResult>>,
    pub events: &'a BoundedQueue<StreamEvent>,
    pub question_kinds: BTreeMap<String, Kind>,
}

pub(super) enum Action {
    Continue,
    End,
}

impl Delivery<'_> {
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
                    t: (t * 1e6).round() / 1e6,
                    answers,
                    error: error.map(|e| e.to_string()),
                    latency_ms,
                };
                let emitted = self.engine.lock().unwrap().process_frame(&frame);
                for ev in emitted {
                    self.events
                        .push_preserving(ev, |e| matches!(e, StreamEvent::StateEnded { .. }));
                }
                self.results.push_preserving(Ok(frame), Result::is_err);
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
