//! Shared out-of-process `spec/mock-server/server.mjs` integration tests covering
//! all Span-03 v2 scenarios.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[path = "support/vp9.rs"]
mod fixtures;
use fixtures::{synthetic_vp9_delta, synthetic_vp9_keyframe};
use openwatch::{
    ErrorCode, Kind, OpenWatchClient, OpenWatchError, Question, StreamConfig, StreamState,
};
use serde_json::{json, Value};

struct SharedMockServer {
    child: Child,
    url: String,
}

impl SharedMockServer {
    fn start() -> Self {
        let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join("spec/mock-server/server.mjs");
        assert!(
            script.exists(),
            "missing shared mock server at {}",
            script.display()
        );

        let mut child = Command::new("node")
            .arg(&script)
            .args(["--port", "0"])
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("failed to spawn node spec/mock-server/server.mjs");

        let stdout = child.stdout.take().expect("mock server stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .expect("failed to read READY line from mock server");
        let payload = line
            .trim()
            .strip_prefix("READY ")
            .unwrap_or_else(|| panic!("unexpected mock server stdout: '{line}'"));
        let info: Value = serde_json::from_str(payload).expect("parse READY JSON");
        let url = info["url"].as_str().expect("READY url").to_string();

        Self { child, url }
    }

    fn url(&self) -> &str {
        &self.url
    }

    async fn inspect(&self, stream_id: &str) -> Value {
        let resp = reqwest::get(format!("{}/_inspect/{stream_id}", self.url))
            .await
            .expect("GET /_inspect");
        resp.json::<Value>().await.expect("parse /_inspect JSON")
    }
}

impl Drop for SharedMockServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn scenario_config(
    scenario: &str,
    questions: Vec<Question>,
    extra_meta: Vec<(&str, Value)>,
) -> StreamConfig {
    let mut metadata = BTreeMap::new();
    metadata.insert("scenario".to_string(), json!(scenario));
    for (k, v) in extra_meta {
        metadata.insert(k.to_string(), v);
    }
    StreamConfig {
        model: "span-03".to_string(),
        res: 640,
        questions,
        answers_per_s: Default::default(),
        metadata,
    }
}

fn door_question() -> Vec<Question> {
    vec![Question {
        id: "door".into(),
        text: "is the door open?".into(),
        kind: Kind::YesNo,
    }]
}

#[tokio::test]
async fn mock_scenario_normal() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("normal", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    let sid = stream.stream_id().to_string();
    assert_eq!(stream.state(), StreamState::Open);

    let kf = synthetic_vp9_keyframe(640, 480, &[1, 2, 3]);
    let delta = synthetic_vp9_delta(&[4, 5]);

    assert_eq!(stream.send_vp9(kf).unwrap(), 0);
    assert_eq!(stream.send_vp9(delta.clone()).unwrap(), 1);
    assert_eq!(stream.send_vp9(delta).unwrap(), 2);

    let mut seqs = Vec::new();
    for _ in 0..3 {
        let r = stream
            .receive_result(Some(Duration::from_secs(3)))
            .await
            .unwrap()
            .expect("expected result");
        seqs.push(r.seq);
    }
    assert_eq!(seqs, vec![0, 1, 2]);

    stream.close().await.unwrap();
    assert_eq!(stream.state(), StreamState::Closed);
    assert!(stream.last_error().is_none());

    let inspected = srv.inspect(&sid).await;
    assert_eq!(inspected["vp9_errors"], json!([]));
    assert_eq!(inspected["out_of_order_seqs"], json!([]));
    assert_eq!(inspected["deleted"], json!(true));
}

#[tokio::test]
async fn mock_scenario_drop_1011_once() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("drop_1011_once", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    let sid = stream.stream_id().to_string();

    let kf = synthetic_vp9_keyframe(640, 480, &[1]);
    let delta = synthetic_vp9_delta(&[2]);

    stream.send_vp9(kf).unwrap(); // seq 0 -> answered
    let r0 = stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r0.seq, 0);

    stream.send_vp9(delta.clone()).unwrap(); // seq 1 -> triggers 1011 drop
    tokio::time::sleep(Duration::from_millis(30)).await;
    stream.send_vp9(delta).unwrap(); // seq 2 -> sent after/during reconnect

    let mut got = Vec::new();
    for _ in 0..2 {
        let r = stream
            .receive_result(Some(Duration::from_secs(5)))
            .await
            .unwrap()
            .expect("expected result after reconnect");
        got.push(r.seq);
    }
    assert_eq!(got, vec![1, 2]);

    let inspected = srv.inspect(&sid).await;
    assert!(inspected["attach_count"].as_u64().unwrap() >= 2);
    assert_eq!(inspected["post_reconnect_duplicate_seqs"], json!([]));
    assert_eq!(inspected["vp9_errors"], json!([]));
    assert_eq!(inspected["out_of_order_seqs"], json!([]));

    stream.close().await.unwrap();
}

#[tokio::test]
async fn mock_scenario_replay_duplicate_result_dedupes_p4() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("replay_duplicate_result", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();

    let kf = synthetic_vp9_keyframe(640, 480, &[1]);
    let delta = synthetic_vp9_delta(&[2]);

    stream.send_vp9(kf).unwrap(); // seq 0
    let r0 = stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r0.seq, 0);

    stream.send_vp9(delta.clone()).unwrap(); // seq 1 -> triggers 1011; on reattach mock re-sends seq=0!
    stream.send_vp9(delta).unwrap(); // seq 2

    let r1 = stream
        .receive_result(Some(Duration::from_secs(5)))
        .await
        .unwrap()
        .expect("expected seq 1 (not duplicate seq 0)");
    let r2 = stream
        .receive_result(Some(Duration::from_secs(5)))
        .await
        .unwrap()
        .expect("expected seq 2");
    assert_eq!(r1.seq, 1, "duplicate seq=0 must be dropped before delivery");
    assert_eq!(r2.seq, 2);

    stream.close().await.unwrap();
}

#[tokio::test]
async fn mock_scenario_ack_then_drop_loop_respects_persistent_hold_deadline_p3() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let start = Instant::now();
    let stream = client
        .connect(
            scenario_config(
                "ack_then_drop_loop",
                door_question(),
                vec![("hold_seconds", json!(1))],
            ),
            BTreeMap::new(),
        )
        .await
        .unwrap();

    // Must fail within ~hold_seconds instead of looping forever!
    let res = stream.receive_result(Some(Duration::from_secs(5))).await;
    assert!(
        res.is_err(),
        "ack_then_drop_loop must fail after hold_seconds, got {res:?}"
    );
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "took too long ({:?})",
        start.elapsed()
    );
    assert_eq!(stream.state(), StreamState::Failed);
    assert!(stream.last_error().is_some());

    stream.close().await.unwrap();
}

#[tokio::test]
async fn mock_scenario_fatal_on_connect_4001_fails_connect_and_deletes_p5() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let err = client
        .connect(
            scenario_config("fatal_on_connect_4001", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .err()
        .expect("fatal_on_connect_4001 must fail connect()");
    assert!(
        matches!(
            err,
            OpenWatchError::Api {
                code: ErrorCode::Unauthorized,
                ..
            }
        ),
        "expected Unauthorized error, got {err:?}"
    );

    // Stream ID is str_mock_1 (first stream in fresh server); verify it was DELETEd.
    let inspected = srv.inspect("str_mock_1").await;
    assert_eq!(
        inspected["deleted"],
        json!(true),
        "failed connect() must DELETE the created stream"
    );
}

#[tokio::test]
async fn mock_scenario_clean_close_1000_rejects_further_sends_p1_p14() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("clean_close_1000", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();

    assert!(matches!(
        stream.receive_result(Some(Duration::ZERO)).await,
        Err(OpenWatchError::Timeout)
    ));
    assert!(matches!(
        stream.receive_event(Some(Duration::from_millis(2))).await,
        Err(OpenWatchError::Timeout)
    ));

    let kf = synthetic_vp9_keyframe(640, 480, &[1]);
    let delta = synthetic_vp9_delta(&[2]);

    stream.send_vp9(kf).unwrap();
    stream.send_vp9(delta.clone()).unwrap();

    assert_eq!(
        stream
            .receive_result(Some(Duration::from_secs(3)))
            .await
            .unwrap()
            .unwrap()
            .seq,
        0
    );
    assert_eq!(
        stream
            .receive_result(Some(Duration::from_secs(3)))
            .await
            .unwrap()
            .unwrap()
            .seq,
        1
    );
    // Next receive returns Ok(None) cleanly.
    assert!(stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap()
        .is_none());
    assert_eq!(stream.state(), StreamState::Closed);
    assert!(stream.last_error().is_none());

    // send_vp9 after clean server end MUST fail immediately.
    assert!(
        stream.send_vp9(delta).is_err(),
        "send_vp9 must fail after stream ends"
    );

    stream.close().await.unwrap();
}

#[tokio::test]
async fn mock_scenario_bad_answer_fails_with_protocol_error_p2() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("bad_answer", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();

    let kf = synthetic_vp9_keyframe(640, 480, &[1]);
    stream.send_vp9(kf).unwrap();

    let err = stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .expect_err("bad_answer must fail stream with protocol error");
    assert!(
        matches!(err, OpenWatchError::Protocol(_)),
        "expected Protocol error, got {err:?}"
    );
    assert_eq!(stream.state(), StreamState::Failed);
    assert!(stream.last_error().is_some());
    assert_eq!(
        stream.client_ack(),
        0,
        "client_ack must NOT advance past a malformed message"
    );

    stream.close().await.unwrap();
}

#[tokio::test]
async fn mock_scenario_malformed_message_fails_with_protocol_error_p2() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    for scenario in ["malformed_message", "server_error"] {
        let stream = client
            .connect(
                scenario_config(scenario, door_question(), vec![]),
                BTreeMap::new(),
            )
            .await
            .unwrap();

        let kf = synthetic_vp9_keyframe(640, 480, &[1]);
        stream.send_vp9(kf).unwrap();

        let err = stream
            .receive_result(Some(Duration::from_secs(3)))
            .await
            .expect_err("malformed_message must fail stream with protocol error");
        assert!(
            matches!(err, OpenWatchError::Protocol(_)),
            "expected Protocol error, got {err:?}"
        );
        assert_eq!(stream.state(), StreamState::Failed);
        assert!(stream.last_error().is_some());
        assert_eq!(stream.client_ack(), 0);

        stream.close().await.unwrap();
    }
}

#[tokio::test]
async fn mock_scenario_cold_start_429_retries_and_succeeds_p9() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config(
                "cold_start_429",
                door_question(),
                vec![("cold_start_key", json!("rust-retry-test"))],
            ),
            BTreeMap::new(),
        )
        .await
        .expect("connect() must retry HTTP 429 and succeed");

    let kf = synthetic_vp9_keyframe(640, 480, &[1]);
    stream.send_vp9(kf).unwrap();
    let r0 = stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap()
        .expect("expected result 0");
    assert_eq!(r0.seq, 0);

    stream.close().await.unwrap();
}

#[tokio::test]
async fn mock_scenario_permanent_4001_on_reconnect_fails_immediately() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("permanent_4001_on_reconnect", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();

    let kf = synthetic_vp9_keyframe(640, 480, &[1]);
    stream.send_vp9(kf).unwrap();

    let err = stream
        .receive_result(Some(Duration::from_secs(4)))
        .await
        .expect_err("permanent 4001 on reconnect must fail fatally");
    assert!(
        matches!(
            err,
            OpenWatchError::Api {
                code: ErrorCode::Unauthorized,
                ..
            }
        ),
        "expected Unauthorized error, got {err:?}"
    );
    assert_eq!(stream.state(), StreamState::Failed);
    assert!(stream.last_error().is_some());

    stream.close().await.unwrap();
}

#[tokio::test]
async fn p6_max_fps_does_not_drop_already_encoded_vp9_frames() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("normal", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    stream.set_max_fps(Some(1.0)).unwrap();

    let kf = synthetic_vp9_keyframe(640, 480, &[1]);
    let delta = synthetic_vp9_delta(&[2]);

    assert_eq!(stream.send_vp9(kf).unwrap(), 0);
    assert!(!stream.should_send());
    // Even though max_fps=1.0, send_vp9 MUST NOT silently drop an already-encoded VP9 delta frame.
    assert_eq!(stream.send_vp9(delta.clone()).unwrap(), 1);
    assert_eq!(stream.send_vp9(delta).unwrap(), 2);

    stream.close().await.unwrap();
}

#[tokio::test]
async fn p10_concurrent_send_vp9_preserves_wire_order() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = Arc::new(
        client
            .connect(
                scenario_config("normal", door_question(), vec![]),
                BTreeMap::new(),
            )
            .await
            .unwrap(),
    );
    let sid = stream.stream_id().to_string();

    // Send keyframe 0 first so subsequent delta frames are valid from any task.
    let kf = synthetic_vp9_keyframe(640, 480, &[1]);
    assert_eq!(stream.send_vp9(kf).unwrap(), 0);

    let mut handles = Vec::new();
    for _ in 0..4 {
        let s = Arc::clone(&stream);
        handles.push(tokio::spawn(async move {
            let delta = synthetic_vp9_delta(&[7, 8]);
            for _ in 0..25 {
                s.send_vp9(delta.clone()).unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    // Drain all 101 results.
    for expected_seq in 0..=100u64 {
        let r = stream
            .receive_result(Some(Duration::from_secs(5)))
            .await
            .unwrap()
            .expect("expected result");
        assert_eq!(r.seq, expected_seq);
    }

    let inspected = srv.inspect(&sid).await;
    assert_eq!(
        inspected["out_of_order_seqs"],
        json!([]),
        "concurrent senders must never put frames on the wire out of order"
    );
    assert_eq!(inspected["vp9_errors"], json!([]));

    stream.close().await.unwrap();
}

#[tokio::test]
async fn p11_close_during_reconnect_cancels_promptly() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config(
                "ack_then_drop_loop",
                door_question(),
                vec![("hold_seconds", json!(30))],
            ),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    let sid = stream.stream_id().to_string();

    // Wait briefly so the server drops 1011 and the client enters reconnect backoff.
    tokio::time::sleep(Duration::from_millis(120)).await;

    let close_start = Instant::now();
    stream.close().await.unwrap();
    let elapsed = close_start.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "close() during reconnect took {elapsed:?} (expected < 2s)"
    );
    assert_eq!(stream.state(), StreamState::Closed);

    let attaches_after_close = srv.inspect(&sid).await["attach_count"].as_u64().unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let attaches_later = srv.inspect(&sid).await["attach_count"].as_u64().unwrap();
    assert_eq!(
        attaches_after_close, attaches_later,
        "worker must not keep reattaching after close()"
    );
}

#[tokio::test]
async fn failed_drain_reports_error_to_all_callers_and_finalizes_events() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    for scenario in ["drop_during_drain", "stall_during_drain"] {
        let opts = openwatch::FilterOptions {
            debounce: Some(openwatch::DebounceSpec::Scalar(0.0)),
            ..Default::default()
        };
        let stream = client
            .connect(
                scenario_config(scenario, door_question(), vec![]),
                BTreeMap::from([("door".into(), opts)]),
            )
            .await
            .unwrap();
        stream
            .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
            .unwrap();
        stream.send_vp9(synthetic_vp9_delta(&[2])).unwrap();
        let wait = Some(Duration::from_secs(3));
        assert!(matches!(
            stream.receive_event(wait).await.unwrap(),
            Some(openwatch::StreamEvent::StateStarted { .. })
        ));
        let (a, b) = tokio::join!(stream.close(), stream.close());
        assert!(a.is_err() && b.is_err());
        assert_eq!(stream.state(), StreamState::Failed);
        assert!(matches!(
            stream.receive_event(wait).await.unwrap(),
            Some(openwatch::StreamEvent::StateEnded { .. })
        ));
        assert!(stream.receive_event(wait).await.is_err());
    }
}

#[tokio::test]
async fn frame_errors_are_plain_strings() {
    let srv = SharedMockServer::start();
    let stream = OpenWatchClient::new("test-key", Some(srv.url()))
        .unwrap()
        .connect(
            scenario_config("frame_error", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
        .unwrap();
    let result = stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.error.as_deref(), Some("decode failed"));
    stream.close().await.unwrap();
}

#[tokio::test]
async fn full_box_list_reaches_stream_values() {
    let srv = SharedMockServer::start();
    let qs = vec![Question {
        id: "objects".into(),
        text: "where?".into(),
        kind: Kind::Boxes { heatmap: false },
    }];
    let stream = OpenWatchClient::new("test-key", Some(srv.url()))
        .unwrap()
        .connect(scenario_config("two_boxes", qs, vec![]), BTreeMap::new())
        .await
        .unwrap();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
        .unwrap();
    stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap()
        .unwrap();
    let values = stream.values();
    assert!(matches!(
        stream.send_image(vec![1]),
        Err(OpenWatchError::InvalidConfig(_))
    ));
    let boxes = values["objects"].as_array().unwrap();
    assert_eq!(boxes.len(), 2);
    assert_eq!(boxes[1]["x0"], 0.5);
    stream.close().await.unwrap();
}

#[test]
fn rejects_invalid_filter_bounds() {
    for timeout in [-1.0, f64::NAN, f64::INFINITY] {
        let opts = openwatch::FilterOptions {
            timeout: Some(timeout),
            ..Default::default()
        };
        assert!(openwatch::FilterEngine::new(
            &door_question(),
            &BTreeMap::from([("door".into(), opts)])
        )
        .is_err());
    }
}

#[tokio::test]
async fn fatal_close_code_survives_drain() {
    let srv = SharedMockServer::start();
    let stream = OpenWatchClient::new("test-key", Some(srv.url()))
        .unwrap()
        .connect(
            scenario_config("credits_during_drain", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    assert!(matches!(
        stream.close().await,
        Err(OpenWatchError::Api {
            code: ErrorCode::OutOfCredits,
            ..
        })
    ));
    for _ in 0..2 {
        let poll = Some(Duration::ZERO);
        assert_eq!(
            stream.receive_result(poll).await.unwrap_err().error_type(),
            "out_of_credits"
        );
        assert_eq!(
            stream.receive_event(poll).await.unwrap_err().error_type(),
            "out_of_credits"
        );
    }
}
