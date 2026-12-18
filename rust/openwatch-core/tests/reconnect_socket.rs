use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use openwatch::{Kind, OpenWatchClient, Question, StreamConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::protocol::{frame::coding::CloseCode, CloseFrame};
use tokio_tungstenite::tungstenite::Message;

/// Answer every HTTP request with the same JSON body.
async fn serve_http(listener: TcpListener, body: String) {
    while let Ok((mut socket, _)) = listener.accept().await {
        let mut request = Vec::new();
        loop {
            if socket.read_buf(&mut request).await.unwrap_or(0) == 0 {
                break;
            }
            let text = String::from_utf8_lossy(&request).to_lowercase();
            let Some((head, rest)) = text.split_once("\r\n\r\n") else {
                continue;
            };
            let expected = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .map_or(0, |n| n.parse::<usize>().unwrap());
            if rest.len() >= expected {
                break;
            }
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = socket.write_all(response.as_bytes()).await;
    }
}

async fn start_fixture() -> (TcpListener, String, tokio::task::JoinHandle<()>) {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", http_listener.local_addr().unwrap());
    let body = format!(
        r#"{{"id":"s1","ws_url":"ws://{}/ws","token":"t","hold_seconds":60}}"#,
        ws_listener.local_addr().unwrap()
    );
    let http = tokio::spawn(serve_http(http_listener, body));
    (ws_listener, base_url, http)
}

async fn open(base_url: &str) -> openwatch::LiveStream {
    let client = OpenWatchClient::new("test-key", Some(base_url)).unwrap();
    let config = StreamConfig {
        model: "span-03".into(),
        res: 640,
        questions: vec![Question {
            id: "door".into(),
            text: "is the door open?".into(),
            kind: Kind::YesNo,
        }],
        answers_per_s: Default::default(),
        metadata: Default::default(),
    };
    client.connect(config, BTreeMap::new()).await.unwrap()
}

/// A server that still sees the old socket open rejects the reattach with 4009.
#[tokio::test]
async fn old_socket_is_closed_before_reattaching() {
    let (ws_listener, base_url, http) = start_fixture().await;

    let server = tokio::spawn(async move {
        let (socket, _) = ws_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        ws.send(Message::Text(r#"{"type":"ack","seq":0}"#.into()))
            .await
            .unwrap();
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::Restart,
            reason: "".into(),
        })))
        .await
        .unwrap();

        // Never accept the second connection: the first must reach EOF on its own.
        let mut buf = [0u8; 256];
        tokio::time::timeout(Duration::from_secs(3), async {
            while ws.get_mut().read(&mut buf).await.unwrap_or(0) > 0 {}
        })
        .await
        .is_ok()
    });

    let stream = open(&base_url).await;
    assert!(
        server.await.unwrap(),
        "old socket stayed open while the client was reattaching"
    );
    drop(stream);
    http.abort();
}

#[tokio::test]
async fn concurrent_close_drains_once_and_wakes_readers() {
    let (ws_listener, base_url, http) = start_fixture().await;

    let server = tokio::spawn(async move {
        let (socket, _) = ws_listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
        ws.send(Message::Text(r#"{"type":"ack","seq":0}"#.into()))
            .await
            .unwrap();
        let end = ws.next().await.unwrap().unwrap();
        assert!(end.to_text().unwrap().contains("end"));
        tokio::time::sleep(Duration::from_millis(2200)).await;
        ws.send(Message::Text(
            r#"{"type":"ended","reason":"finished"}"#.into(),
        ))
        .await
        .unwrap();
    });
    let stream = open(&base_url).await;

    let (a, b) = tokio::join!(stream.close(), stream.close());
    a.unwrap();
    b.unwrap();
    server.await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), stream.receive_result(None))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(1), stream.receive_event(None))
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    http.abort();
}
