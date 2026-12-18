use super::*;

struct Hold {
    deadline: Instant,
    client_ack: u64,
    server_ack: u64,
}

pub(super) struct ReconnectController {
    hold: Option<Hold>,
    attached: Instant,
}

impl ReconnectController {
    pub(super) fn new() -> Self {
        Self {
            hold: None,
            attached: Instant::now(),
        }
    }
    pub(super) fn server_progress(&mut self, seq: u64) {
        if self.hold.as_ref().is_some_and(|h| seq > h.server_ack) {
            self.hold = None;
        }
    }
    pub(super) fn client_progress(&mut self, seq: u64) {
        if self.hold.as_ref().is_some_and(|h| seq > h.client_ack) {
            self.hold = None;
        }
    }

    // A short-lived connection without forward progress shares the previous deadline.
    fn begin(&mut self, state: &mut SharedState, duration: Duration) -> Instant {
        if self.attached.elapsed() >= duration {
            self.hold = None;
        }
        if state.state != StreamState::Closing && !state.state.is_terminal() {
            state.state = StreamState::Reconnecting;
        }
        self.hold
            .get_or_insert_with(|| Hold {
                deadline: Instant::now() + duration,
                client_ack: state.log.replay.client_ack(),
                server_ack: state.log.replay.server_ack(),
            })
            .deadline
    }

    pub(super) async fn resume(
        &mut self,
        created: &CreateStreamResponse,
        shared: &Mutex<SharedState>,
        image_base: u64,
    ) -> Result<Option<(WsStream, Option<u64>)>> {
        let duration = Duration::from_secs(created.hold_seconds.max(1));
        if Instant::now().checked_add(duration).is_none() {
            return Err(OpenWatchError::Protocol("hold_seconds out of range".into()));
        }
        let deadline = self.begin(&mut shared.lock().unwrap(), duration);
        let mut delay = Duration::from_millis(200);
        'retry: while Instant::now() < deadline {
            tokio::time::sleep(delay.min(deadline.saturating_duration_since(Instant::now()))).await;
            if Instant::now() >= deadline {
                break;
            }
            delay = (delay * 2).min(Duration::from_secs(3));
            let client_ack = shared.lock().unwrap().log.replay.client_ack();
            let mut url = build_ws_attach_url(&created.ws_url, &created.token, client_ack)?;
            if image_base > 0 {
                let elapsed = shared.lock().unwrap().log.elapsed_ms();
                url.query_pairs_mut()
                    .append_pair("image_base", &image_base.to_string())
                    .append_pair("image_elapsed_ms", &elapsed.to_string());
            }

            let (mut ws, seq) = match connect_and_await_ack(url.as_str(), deadline, true).await {
                Ok(Some(pair)) => pair,
                Ok(None) => return Ok(None),
                Err(OpenWatchError::Transport(_)) => continue,
                Err(OpenWatchError::Api {
                    status: Some(status),
                    ..
                }) if HTTP_RETRY_STATUSES.contains(&status) => continue,
                Err(err) => return Err(err),
            };
            let frames = {
                let mut st = shared.lock().unwrap();
                st.log.replay.apply_server_ack(seq);
                st.log
                    .replay
                    .frames_from(seq)
                    .into_iter()
                    .cloned()
                    .collect::<Vec<_>>()
            };
            let max_seq = frames.last().map(|f| f.seq);
            for frame in frames {
                let encoded = pack_vp9(frame.seq, &frame.vp9, frame.t_ms);
                if !matches!(
                    tokio::time::timeout(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(WRITE_TIMEOUT),
                        ws.send(Message::Binary(encoded.into()))
                    )
                    .await,
                    Ok(Ok(()))
                ) {
                    continue 'retry;
                }
            }
            self.attached = Instant::now();
            self.server_progress(seq);
            let mut st = shared.lock().unwrap();
            if st.state == StreamState::Reconnecting {
                st.state = StreamState::Open;
            }
            return Ok(Some((ws, max_seq)));
        }
        Err(OpenWatchError::Transport(
            "failed to reconnect within hold_seconds".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_ack_does_not_renew_hold() {
        let mut reconnect = ReconnectController::new();
        let deadline = Instant::now() + Duration::from_secs(1);
        for server_advances in [true, false] {
            reconnect.hold = Some(Hold {
                deadline,
                client_ack: 2,
                server_ack: 4,
            });
            reconnect.server_progress(4);
            reconnect.client_progress(1);
            assert_eq!(reconnect.hold.as_ref().unwrap().deadline, deadline);
            if server_advances {
                reconnect.server_progress(5);
            } else {
                reconnect.client_progress(3);
            }
            assert!(reconnect.hold.is_none());
        }
    }
}
