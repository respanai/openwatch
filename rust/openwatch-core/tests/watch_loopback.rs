//! cargo test --test watch_loopback -- BASE_URL INPUT_URL
use openwatch::{Kind, OpenWatchClient, Question, StreamConfig};
use serde_json::json;
use url::{Host, Url};

fn loopback(raw: &str) -> bool {
    let Ok(url) = Url::parse(raw) else {
        return false;
    };
    match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(host)) => {
            host == "localhost"
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        }
        _ => false,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    // Ordinary cargo test invocations should never connect to anything.
    if !args.iter().any(|a| a.contains("://")) {
        return Ok(());
    }
    if args.len() != 2 || !args.iter().all(|a| loopback(a)) {
        return Err("expected loopback BASE_URL and INPUT_URL".into());
    }
    let client = OpenWatchClient::new("test", Some(&args[0]))?;
    let config = StreamConfig {
        questions: vec![Question {
            id: "door".into(),
            text: "door open?".into(),
            kind: Kind::YesNo,
        }],
        ..Default::default()
    };
    let mut count = 0u64;
    client
        .watch(&args[1], config, |frame| {
            count += 1;
            println!("{}", json!({"seq":frame.seq,"t":frame.t,"count":count}));
            true
        })
        .await?;
    println!("{}", json!({"count":count}));
    Ok(())
}
