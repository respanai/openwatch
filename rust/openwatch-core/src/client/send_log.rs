use super::{pack_vp9, BTreeMap, Instant, OpenWatchError, ReplayBuffer, Result};

pub(super) struct SendLog {
    pub(super) replay: ReplayBuffer,
    next_image: u64,
    started: Instant,
    times: BTreeMap<u64, u64>,
}

impl SendLog {
    pub(super) fn new(replay: ReplayBuffer) -> Self {
        Self {
            replay,
            next_image: 0,
            started: Instant::now(),
            times: BTreeMap::new(),
        }
    }

    pub(super) fn elapsed_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    fn record(&mut self, seq: u64, ms: u64) {
        self.times.insert(seq, ms);
        if self.times.len() > crate::replay_buffer::DEFAULT_MAX_BUFFER_FRAMES {
            self.times.pop_first();
        }
    }

    pub(super) fn vp9(&mut self, bytes: Vec<u8>, timestamp: Option<u64>) -> Result<(u64, Vec<u8>)> {
        if self.next_image != 0 {
            return Err(Self::mixed_input());
        }
        let last = self.times.last_key_value().map(|(_, ms)| *ms);
        let ms = timestamp.unwrap_or_else(|| {
            self.elapsed_ms()
                .max(last.map_or(0, |t| t.saturating_add(1)))
        });
        if last.is_some_and(|t| ms <= t) {
            return Err(OpenWatchError::InvalidConfig(
                "t_ms must strictly increase".into(),
            ));
        }
        let seq = self.replay.next_seq();
        let encoded = pack_vp9(seq, &bytes, ms);
        self.replay.push_at(bytes, ms)?;
        self.record(seq, ms);
        Ok((seq, encoded))
    }

    pub(super) fn image(&mut self) -> Result<u64> {
        if self.replay.next_seq() != 0 {
            return Err(Self::mixed_input());
        }
        let seq = self.next_image;
        self.next_image += 1;
        self.record(seq, self.elapsed_ms());
        Ok(seq)
    }

    pub(super) fn result_time(&self, input: u64) -> f64 {
        self.times
            .get(&input)
            .copied()
            .unwrap_or_else(|| self.elapsed_ms()) as f64
            / 1000.0
    }

    fn mixed_input() -> OpenWatchError {
        OpenWatchError::InvalidConfig("cannot mix images and VP9 on one stream".into())
    }
}
