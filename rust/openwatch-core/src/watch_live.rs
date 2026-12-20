//! Original compressed video relay. The gateway must explicitly acknowledge
//! the encoding before any source data is transmitted.
use super::*;
use futures_util::stream::try_unfold;
use m3u8_rs::{MediaPlaylist, Playlist};
use tokio::time::{sleep, timeout};

struct Unit {
    data: Vec<u8>,
    pts: u64,
    flags: u8,
}

impl Unit {
    fn packet(self, index: u64) -> Result<Message> {
        if self.data.is_empty() || self.data.len() > MAX_UNIT {
            return Err(invalid("invalid compressed packet size"));
        }
        let mut packet = Vec::with_capacity(self.data.len() + 17);
        packet.extend_from_slice(&index.to_be_bytes());
        packet.extend_from_slice(&self.pts.to_be_bytes());
        packet.push(self.flags);
        packet.extend_from_slice(&self.data);
        Ok(Message::Binary(packet.into()))
    }
}

fn validate_hello(text: &str, encoding: &str) -> Result<()> {
    #[derive(Deserialize)]
    struct Hello {
        encoding: String,
        input_next: u64,
    }
    match ServerMsg::parse(text)? {
        ServerMsg::Error { code, message } => {
            return Err(OpenWatchError::from_server(&code, message))
        }
        ServerMsg::Ack { seq: 0 } => {}
        _ => return Err(protocol("invalid initial acknowledgement")),
    }
    let hello: Hello = response_object(text, "compressed input ack")?;
    if hello.encoding != encoding || hello.input_next != 0 {
        return Err(protocol("gateway did not accept compressed input"));
    }
    Ok(())
}

async fn read_text(ws: &mut WsStream) -> Result<String> {
    timeout(READ_TIMEOUT, async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(text))) if text.len() > MAX_UNIT => {
                    return Err(protocol("compressed result too large"))
                }
                Some(Ok(Message::Text(text))) => return Ok(text.to_string()),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                _ => return Err(transport("compressed stream disconnected")),
            }
        }
    })
    .await
    .map_err(|_| transport("compressed stream timed out"))?
}

async fn write(ws: &mut WsStream, msg: Message) -> Result<()> {
    if send_message(ws, msg).await {
        Ok(())
    } else {
        Err(transport("compressed stream write failed"))
    }
}

impl OpenWatchClient {
    async fn relay(
        &self,
        encoding: &str,
        units: impl futures_util::Stream<Item = Result<Unit>>,
        config: StreamConfig,
        cb: impl FnMut(FrameResult) -> bool,
    ) -> Result<()> {
        let created = self.create_stream(&config).await?;
        let mut cleanup = PendingAttach {
            client: self,
            id: Some(created.id),
            runtime: tokio::runtime::Handle::current(),
        };
        let outcome = async {
            let mut url = build_ws_attach_url(&created.ws_url, &created.token, 0, None)?;
            url.query_pairs_mut()
                .append_pair("encoding", encoding)
                .append_pair("fps", "5")
                .append_pair("res", &config.res.to_string());
            let (mut ws, _) = timeout(
                Duration::from_secs(WS_CONNECT_TIMEOUT_S),
                tokio_tungstenite::connect_async(url.as_str()),
            )
            .await
            .map_err(|_| transport("attach timed out"))?
            .map_err(|_| transport("cannot attach compressed input"))?;
            validate_hello(&read_text(&mut ws).await?, encoding)?;
            let mut results = Results::new(config, cb);
            futures_util::pin_mut!(units);
            // Poll the source only after input_ack, but always receive results.
            // Pinning the stream keeps a delayed source read alive across messages.
            let (mut index, mut pending, mut eof) = (0u64, false, false);
            loop {
                let text = tokio::select! {
                    incoming = read_text(&mut ws) => incoming?,
                    input = units.try_next(), if !pending && !eof => {
                        let msg = match input? {
                            Some(unit) => {
                                let msg = unit.packet(index)?;
                                index += 1;
                                pending = true;
                                msg
                            }
                            None => {
                                eof = true;
                                Message::Text(r#"{"type":"end"}"#.into())
                            }
                        };
                        write(&mut ws, msg).await?;
                        continue
                    }
                };
                match results.deliver(&text)? {
                    Delivery::End if !eof => return Err(protocol("premature stream end")),
                    Delivery::End | Delivery::Stop => return Ok(()),
                    Delivery::Ack(seq) => {
                        write(
                            &mut ws,
                            Message::Text(
                                serde_json::json!({"type":"ack","seq":seq})
                                    .to_string()
                                    .into(),
                            ),
                        )
                        .await?
                    }
                    Delivery::Continue => {
                        let msg: serde_json::Value = response_object(&text, "input ack")?;
                        if msg["type"] == "input_ack" {
                            if !pending || msg["next"].as_u64() != Some(index) {
                                return Err(protocol("invalid input acknowledgement"));
                            }
                            pending = false;
                        }
                    }
                }
            }
        }
        .await;
        if let Some(task) = cleanup.rollback() {
            let _ = task.await;
        }
        outcome
    }

    pub(super) async fn mpegts(
        &self,
        source: Reader,
        config: StreamConfig,
        cb: impl FnMut(FrameResult) -> bool,
    ) -> Result<()> {
        let chunks = try_unfold(source, |mut r| async move {
            let mut data = Vec::with_capacity(64 * 188);
            (&mut r)
                .take(64 * 188)
                .read_to_end(&mut data)
                .await
                .map_err(io_err)?;
            if data.is_empty() {
                return Ok(None);
            }
            if data.chunks(188).any(|p| p.len() != 188 || p[0] != 0x47) {
                return Err(protocol("invalid TS packet"));
            }
            Ok(Some((
                Unit {
                    data,
                    pts: 0,
                    flags: 0,
                },
                r,
            )))
        });
        self.relay("mpegts", chunks, config, cb).await
    }

    pub(super) async fn rtsp(
        &self,
        url: Url,
        config: StreamConfig,
        cb: impl FnMut(FrameResult) -> bool,
    ) -> Result<()> {
        let camera = crate::Vp9Source::camera(url.as_str())
            .await
            .map_err(|e| transport(&format!("camera capture failed: {e}")))?;
        let codec = camera.codec;
        let units = try_unfold((camera, true), |(mut camera, first)| async move {
            let Some(data) = camera.next_frame().await.map_err(io_err)? else {
                return Ok(None);
            };
            let unit = Unit {
                data,
                flags: u8::from(first),
                pts: camera.pts,
            };
            Ok(Some((unit, (camera, false))))
        });
        if codec == "mjpg" {
            return self.images(units.map_ok(|u| u.data), config, cb).await;
        }
        self.relay(codec, units, config, cb).await
    }

    pub(super) async fn hls(
        &self,
        http: &Client,
        mut url: Url,
        data: Vec<u8>,
        config: StreamConfig,
        cb: impl FnMut(FrameResult) -> bool,
    ) -> Result<()> {
        let list = match m3u8_rs::parse_playlist_res(&data)
            .map_err(|_| protocol("invalid HLS playlist"))?
        {
            Playlist::MasterPlaylist(master) => {
                if !master.session_key.is_empty() {
                    return Err(invalid("encrypted HLS is unsupported"));
                }
                let variant = master
                    .variants
                    .iter()
                    .find(|v| !v.is_i_frame)
                    .ok_or_else(|| protocol("missing HLS variant"))?;
                url = resolve(&url, &variant.uri)?;
                playlist(http, &url).await?
            }
            Playlist::MediaPlaylist(list) => list,
        };
        let fmp4 = validate_playlist(&list)?;
        let state = Hls {
            http,
            url,
            seq: list.media_sequence,
            list,
            init: None,
            fmp4,
        };
        let units = try_unfold(state, |mut state| async move {
            Ok(state.next().await?.map(|u| (u, state)))
        });
        self.relay(if fmp4 { "fmp4" } else { "mpegts" }, units, config, cb)
            .await
    }
}

fn validate_playlist(list: &MediaPlaylist) -> Result<bool> {
    let first = list
        .segments
        .first()
        .ok_or_else(|| protocol("empty HLS playlist"))?;
    for seg in &list.segments {
        if seg
            .key
            .as_ref()
            .is_some_and(|key| key.method != m3u8_rs::KeyMethod::None)
        {
            return Err(invalid("encrypted HLS is unsupported"));
        }
        if seg.byte_range.is_some()
            || seg.map.as_ref().is_some_and(|m| m.byte_range.is_some())
            || seg.unknown_tags.iter().any(|t| t.tag == "EXT-X-GAP")
        {
            return Err(invalid("unsupported HLS segment"));
        }
    }
    Ok(first.map.is_some())
}

fn resolve(base: &Url, reference: &str) -> Result<Url> {
    let url = base
        .join(reference)
        .map_err(|_| invalid("invalid HLS link"))?;
    if base.scheme() == "https" && url.scheme() != "https" {
        return Err(invalid("insecure HLS link"));
    }
    Ok(url)
}

async fn playlist(http: &Client, url: &Url) -> Result<MediaPlaylist> {
    let data = read_limited(reader(fetch(http, url.clone()).await?), 1 << 20).await?;
    m3u8_rs::parse_media_playlist_res(&data).map_err(|_| protocol("invalid HLS playlist"))
}

struct Hls<'a> {
    http: &'a Client,
    url: Url,
    seq: u64,
    list: MediaPlaylist,
    init: Option<String>,
    fmp4: bool,
}
impl Hls<'_> {
    async fn next(&mut self) -> Result<Option<Unit>> {
        loop {
            let i = self
                .seq
                .checked_sub(self.list.media_sequence)
                .ok_or_else(|| protocol("HLS segment gap"))?;
            if let Some(segment) = self.list.segments.get(i as usize) {
                let map = segment
                    .map
                    .as_ref()
                    .filter(|m| self.init.as_ref() != Some(&m.uri));
                let (uri, flags) = if let Some(m) = map {
                    self.init = Some(m.uri.clone());
                    (&m.uri, 2)
                } else {
                    self.seq = self
                        .seq
                        .checked_add(1)
                        .ok_or_else(|| protocol("HLS sequence overflow"))?;
                    (&segment.uri, if segment.discontinuity { 4 } else { 0 })
                };
                let response = fetch(self.http, resolve(&self.url, uri)?).await?;
                return Ok(Some(Unit {
                    data: read_limited(reader(response), MAX_UNIT).await?,
                    pts: 0,
                    flags,
                }));
            }
            if self.list.end_list {
                return Ok(None);
            }
            sleep(Duration::from_millis(
                self.list.target_duration.clamp(1, 30) * 500,
            ))
            .await;
            self.list = playlist(self.http, &self.url).await?;
            if validate_playlist(&self.list)? != self.fmp4 {
                return Err(protocol("HLS encoding changed"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn require_explicit_encoding_and_initial_cursor() {
        let valid = r#"{"type":"ack","seq":0,"encoding":"h264","input_next":0}"#;
        assert!(validate_hello(valid, "h264").is_ok());
        assert!(validate_hello(valid, "h265").is_err());
        for cursor in ["null", "1", "false", "-1"] {
            assert!(validate_hello(
                &valid.replace("next\":0", &format!("next\":{cursor}")),
                "h264"
            )
            .is_err());
        }
        assert!(validate_hello(r#"{"type":"ack","seq":0,"encoding":"h264"}"#, "h264").is_err());
    }
}
