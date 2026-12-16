//! Pipe FFmpeg's VP9 IVF output to stdin. See docs/local-vp9.md.
use openwatch::vp9::MAX_VP9_FRAME_BYTES;
use openwatch::{Kind, LiveStream, OpenWatchClient, Question, StreamConfig, DEFAULT_MODEL};
use std::env;
use std::error::Error;
use tokio::io::{self, AsyncBufReadExt, AsyncReadExt, BufReader};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

#[tokio::main]
async fn main() -> Result<()> {
    let key = env::var("RESPAN_API_KEY")?;
    if key.trim().is_empty() {
        return Err("Set RESPAN_API_KEY".into());
    }
    let mut input = BufReader::new(io::stdin());
    let mut header = [0; 32];
    input.read_exact(&mut header).await?;
    if &header[..12] != b"DKIF\x00\x00\x20\x00VP90" {
        return Err("Expected VP9 in a standard IVF stream".into());
    }

    let base_url = env::var("OPENWATCH_BASE_URL")
        .ok()
        .filter(|s| !s.is_empty());
    let client = OpenWatchClient::new(key, base_url.as_deref())?;
    let config = StreamConfig {
        model: DEFAULT_MODEL.into(),
        fps: 5,
        res: 640,
        questions: vec![Question {
            id: "door".into(),
            text: "Is the door open?".into(),
            kind: Kind::YesNo,
        }],
        answers_per_s: 0,
        metadata: Default::default(),
    };
    let stream = client.connect(config, Default::default()).await?;
    let send = async {
        let sent = send_frames(&mut input, &stream).await;
        let closed = stream.close().await;
        sent?;
        closed?;
        Ok::<_, Box<dyn Error>>(())
    };
    let receive = async {
        while let Some(result) = stream.receive_result(None).await? {
            println!("{}", serde_json::to_string(&result)?);
        }
        Ok::<_, Box<dyn Error>>(())
    };
    let (sent, received) = tokio::join!(send, receive);
    sent?;
    received
}

async fn send_frames(input: &mut BufReader<io::Stdin>, stream: &LiveStream) -> Result<()> {
    while !input.fill_buf().await?.is_empty() {
        let size = input.read_u32_le().await? as usize;
        let _timestamp = input.read_u64_le().await?;
        if !(1..=MAX_VP9_FRAME_BYTES).contains(&size) {
            return Err(format!("Invalid IVF packet size {size}").into());
        }
        let mut frame = vec![0; size];
        input.read_exact(&mut frame).await?;
        stream.send_vp9(frame)?;
    }
    Ok(())
}
