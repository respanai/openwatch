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
async fn watch_video() {
    let Ok(path) = std::env::var("OPENWATCH_WATCH_VIDEO") else {
        return;
    };
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    for stop_early in [false, true] {
        let mut count = 0;
        let config = scenario_config("normal", door_question(), vec![]);
        client
            .watch(&path, config, |result| {
                assert_eq!(result.seq, count);
                assert_eq!(result.t, count as f64 / 5.0);
                assert!(!result.answers.is_empty());
                count += 1;
                !stop_early
            })
            .await
            .unwrap();
        assert_eq!(count, if stop_early { 1 } else { 5 });
    }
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
    assert!(stream.values().is_empty());

    stream.close().await.unwrap();
    assert!(stream
        .receive_event(Some(Duration::ZERO))
        .await
        .unwrap()
        .is_none());
    assert_eq!(stream.state(), StreamState::Closed);
    assert!(stream.last_error().is_none());

    let inspected = srv.inspect(&sid).await;
    assert_eq!(inspected["client_ack"], 3);
    assert_eq!(inspected["vp9_errors"], json!([]));
    assert_eq!(inspected["out_of_order_seqs"], json!([]));
    assert_eq!(inspected["deleted"], json!(true));
}

#[tokio::test]
async fn rejects_non_object_http_responses() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    for id in ["bad_null", "bad_string", "bad_json", "bad_array"] {
        let error = client.get_stream(id).await.unwrap_err();
        assert!(matches!(error, OpenWatchError::Protocol(_)));
        assert!(!error.to_string().contains("marker-"));
    }
}

#[tokio::test]
async fn rejects_positional_create_response() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let config = scenario_config("array_create", door_question(), vec![]);
    assert!(matches!(
        client.create_stream(&config).await,
        Err(OpenWatchError::Protocol(_))
    ));
}

#[tokio::test]
async fn redirect_does_not_confirm_deletion() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    for (scenario, status) in [("redirect_delete", 307), ("redirect_get", 303)] {
        let config = scenario_config(scenario, door_question(), vec![]);
        let created = client.create_stream(&config).await.unwrap();
        assert!(matches!(
            client.delete_stream(&created.id).await,
            Err(OpenWatchError::Api { status: Some(actual), .. }) if actual == status
        ));
        assert_eq!(srv.inspect(&created.id).await["delete_attempts"], 1);
    }
}

#[tokio::test]
async fn delete_ignores_stalled_success_body() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let config = scenario_config("stall_delete_body", door_question(), vec![]);
    let created = client.create_stream(&config).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), client.delete_stream(&created.id))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(srv.inspect(&created.id).await["delete_attempts"], 1);
}

#[tokio::test]
async fn malformed_create_preserves_protocol_error_on_cleanup_failure() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let config = scenario_config("malformed_create", door_question(), vec![]);
    let error = client.create_stream(&config).await.unwrap_err();
    assert!(matches!(error, OpenWatchError::Protocol(_)));
    assert!(!error.to_string().contains("1234506789"));
    assert_eq!(
        srv.inspect("str_malformed").await["delete_attempts"],
        json!(1)
    );
    let blank = scenario_config(
        "malformed_create",
        door_question(),
        vec![("blank_url", json!(true))],
    );
    assert!(matches!(
        client.create_stream(&blank).await,
        Err(OpenWatchError::InvalidConfig(_))
    ));
    assert_eq!(
        srv.inspect("str_malformed").await["delete_attempts"],
        json!(1)
    );
}

#[tokio::test]
async fn image_drop_once() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let config = scenario_config("image_drop_once", door_question(), vec![]);
    let stream = client.connect(config, BTreeMap::new()).await.unwrap();
    for seq in 0..2 {
        let image = vec![0xff, 0xd8, seq as u8, 0xff, 0xd9];
        assert_eq!(stream.send_image(image).unwrap(), Some(seq));
        let result = stream
            .receive_result(Some(Duration::from_secs(3)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.seq, seq);
    }
    stream.close().await.unwrap();
    let info = srv.inspect(stream.stream_id()).await;
    assert_eq!(info["deleted"], true);
    assert_eq!(info["attach_count"], 2);
    assert_eq!(info["received_seqs"], json!([0, 1]));
}

/// Images written after the gateway's last one are resent from the oldest unanswered.
#[tokio::test]
async fn image_lost_in_transit() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let config = scenario_config("image_lost_in_transit", door_question(), vec![]);
    let stream = client.connect(config, BTreeMap::new()).await.unwrap();
    assert_eq!(
        stream.send_image(vec![0xff, 0xd8, 0, 0xff, 0xd9]).unwrap(),
        Some(0)
    );
    let first = stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.client_seq, Some(0));
    for index in 1..4u64 {
        let image = vec![0xff, 0xd8, index as u8, 0xff, 0xd9];
        assert_eq!(stream.send_image(image).unwrap(), Some(index));
    }
    let mut answered = Vec::new();
    for _ in 0..3 {
        let result = stream
            .receive_result(Some(Duration::from_secs(3)))
            .await
            .unwrap()
            .unwrap();
        answered.push(result.client_seq);
    }
    assert_eq!(answered, vec![Some(1), Some(2), Some(3)]);
    stream.close().await.unwrap();
    let info = srv.inspect(stream.stream_id()).await;
    assert_eq!(info["attach_count"], 2);
    assert_eq!(info["received_seqs"], json!([0, 1, 2, 3]));
}

#[tokio::test]
async fn acknowledges_batches_before_end() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("ack_burst", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
        .unwrap();
    for _ in 1..100 {
        stream.send_vp9(synthetic_vp9_delta(&[2])).unwrap();
    }
    for seq in 0..100 {
        let result = stream
            .receive_result(Some(Duration::from_secs(5)))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.seq, seq);
    }
    stream.close().await.unwrap();
    assert_eq!(
        srv.inspect(stream.stream_id()).await["client_messages"],
        json!([
           {"type":"ack","seq":32},{"type":"ack","seq":64},{"type":"ack","seq":96},{"type":"ack","seq":100},{"type":"end"}
        ])
    );
}

#[tokio::test]
async fn ack_timeout_keeps_reason_and_never_reattaches() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("close_4408", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    let wait = Some(Duration::from_secs(5));
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
        .unwrap();
    assert_eq!(stream.receive_result(wait).await.unwrap().unwrap().seq, 0);
    stream.send_vp9(synthetic_vp9_delta(&[2])).unwrap();
    let err = stream.receive_result(wait).await.unwrap_err();
    assert!(!err.is_retryable());
    assert!(err.to_string().contains("no ack for 60 s"), "{err}");
    assert_eq!(srv.inspect(stream.stream_id()).await["attach_count"], 1);
    stream.close().await.unwrap();
}

#[tokio::test]
async fn retryable_closes_replay_without_duplicates() {
    check_replay("drop_1011_once").await;
    check_replay("unknown_close_once").await;
}

async fn check_replay(scenario: &str) {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config(scenario, door_question(), vec![]),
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

    stream.send_vp9(delta.clone()).unwrap(); // seq 1 -> triggers a disconnect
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
    assert_eq!(inspected["attach_acks"], json!([0, 1]));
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
    assert!(start.elapsed() >= Duration::from_millis(800));
    let count = srv.inspect(stream.stream_id()).await["attach_count"]
        .as_u64()
        .unwrap();
    assert!((2..=3).contains(&count), "unexpected attach count: {count}");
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
async fn sequenced_drop_and_terminal_failure() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("drop_then_failure", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
        .unwrap();
    let err = stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap_err();
    assert_eq!(err.error_type(), "out_of_credits");
    assert_eq!(stream.client_ack(), 1);
    assert_eq!(stream.dropped_frames()["overloaded"], 1);
    let _ = stream.close().await;
}

#[tokio::test]
async fn malformed_initial_seq_omits_wire_value() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let config = scenario_config("invalid_initial_seq", door_question(), vec![]);
    let error = client.connect(config, BTreeMap::new()).await.err().unwrap();
    assert!(matches!(error, OpenWatchError::Protocol(_)));
    assert!(!error.to_string().contains("1234567890"));
}

#[tokio::test]
async fn mock_scenario_malformed_message_fails_with_protocol_error_p2() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    for scenario in [
        "invalid_ack_seq",
        "malformed_message",
        "wrong_answer_kind",
        "missing_payload",
        "missing_confidence",
        "ambiguous_answer",
        "server_error",
    ] {
        let mut questions = door_question();
        questions.insert(
            0,
            Question {
                id: "entry".into(),
                text: "someone enters".into(),
                kind: Kind::Moment,
            },
        );
        let stream = client
            .connect(
                scenario_config(scenario, questions, vec![]),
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
        assert!(!err.to_string().contains("1234567890"));
        assert!(
            matches!(err, OpenWatchError::Protocol(_)),
            "expected Protocol error, got {err:?}"
        );
        assert_eq!(stream.state(), StreamState::Failed);
        assert!(stream.last_error().is_some());
        assert_eq!(stream.client_ack(), 0);
        assert!(matches!(
            stream.receive_event(Some(Duration::from_secs(1))).await,
            Err(OpenWatchError::Protocol(_))
        ));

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
async fn server_error_before_ack_retains_code() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    for scenario in ["error_before_ack", "error_on_resume"] {
        let connected = client
            .connect(
                scenario_config(scenario, door_question(), vec![]),
                BTreeMap::new(),
            )
            .await;
        let error = if scenario == "error_before_ack" {
            connected.err().expect("attach should fail")
        } else {
            let stream = connected.unwrap();
            stream
                .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
                .unwrap();
            let error = stream
                .receive_result(Some(Duration::from_secs(4)))
                .await
                .unwrap_err();
            let _ = stream.close().await;
            error
        };
        assert!(
            matches!(
                error,
                OpenWatchError::Api {
                    code: ErrorCode::OutOfCredits,
                    ..
                }
            ),
            "{error:?}"
        );
    }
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
async fn cancelling_initial_attach_cleans_up_created_stream() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let config = scenario_config("stall_initial_ack", door_question(), vec![]);
    let srv = &srv;
    let wait_for = |field: &'static str| async move {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if srv.inspect("str_mock_1").await[field] == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("never observed {field}"));
    };
    tokio::select! {
        _ = client.connect(config, BTreeMap::new()) => panic!("unexpected handshake"),
        _ = wait_for("attach_count") => {}
    }
    wait_for("delete_attempts").await;
}

#[tokio::test]
async fn dropping_stream_off_runtime_flushes_and_deletes_once() {
    check_off_runtime_cleanup(false).await;
}

#[tokio::test]
async fn cancelling_close_on_short_lived_runtime_keeps_cleanup_alive() {
    check_off_runtime_cleanup(true).await;
}

async fn check_off_runtime_cleanup(cancel_close: bool) {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let config = scenario_config("normal", door_question(), vec![]);
    let stream = client.connect(config, BTreeMap::new()).await.unwrap();
    let id = stream.stream_id().to_string();
    // The drain deadline must use the worker's clock, even on another thread.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(7)).await;
    tokio::time::resume();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
        .unwrap();
    // Destructors can run on threads with no current Tokio runtime.
    std::thread::spawn(move || {
        if cancel_close {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let mut close = Box::pin(stream.close());
                assert!(futures_util::poll!(&mut close).is_pending());
            });
        }
        drop(stream);
    })
    .join()
    .unwrap();
    let limit = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let info = srv.inspect(&id).await;
        if info["deleted"] == true {
            assert_eq!(info["delete_attempts"], 1);
            assert_eq!(info["received_seqs"], serde_json::json!([0]));
            break;
        }
        assert!(
            tokio::time::Instant::now() < limit,
            "deleted={}, attempts={}",
            info["deleted"],
            info["delete_attempts"]
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn cancelling_close_with_full_queue_does_not_lose_end() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let stream = client
        .connect(
            scenario_config("normal", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    // This single-threaded runtime cannot drain commands until the test yields.
    let key = synthetic_vp9_keyframe(640, 480, &[1]);
    for seq in 0..1024 {
        assert_eq!(stream.send_vp9(key.clone()).unwrap(), seq);
    }
    assert!(stream.send_vp9(key).is_err());
    {
        let mut close = Box::pin(stream.close());
        assert!(futures_util::poll!(&mut close).is_pending());
        assert_eq!(stream.state(), StreamState::Closing);
    }
    // Cancellation of the only caller must not cancel cleanup or require
    // another close() to drive the worker to completion.
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let info = srv.inspect(stream.stream_id()).await;
            if info["delete_attempts"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("cleanup stopped when close was cancelled");
    stream.close().await.unwrap();
    let info = srv.inspect(stream.stream_id()).await;
    assert_eq!(info["received_seqs"].as_array().unwrap().len(), 1024);
    assert_eq!(info["delete_attempts"], 1);
    assert_eq!(stream.state(), StreamState::Closed);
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
    let qs = vec![
        Question {
            id: "objects".into(),
            text: "where?".into(),
            kind: Kind::Boxes { heatmap: false },
        },
        Question {
            id: "people".into(),
            text: "how many?".into(),
            kind: Kind::Count,
        },
    ];
    let stream = OpenWatchClient::new("test-key", Some(srv.url()))
        .unwrap()
        .connect(
            scenario_config("two_boxes", qs, vec![]),
            BTreeMap::from([("objects".into(), openwatch::FilterOptions::default())]),
        )
        .await
        .unwrap();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
        .unwrap();
    let raw = stream
        .receive_result(Some(Duration::from_secs(3)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw.answers[1].question, "people");
    let values = stream.values();
    assert_eq!(values.len(), 1);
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
fn rejects_incompatible_filter_options() {
    for value in [
        serde_json::json!({"throttle":5}),
        serde_json::json!({"integer":false}),
    ] {
        let opts = serde_json::from_value(value).unwrap();
        assert!(matches!(
            openwatch::FilterEngine::new(
                &door_question(),
                &BTreeMap::from([("door".into(), opts)])
            ),
            Err(openwatch::OpenWatchError::InvalidConfig(_))
        ));
    }
    let mut questions = door_question();
    questions[0].kind = openwatch::Kind::Moment;
    let opts = serde_json::from_value(serde_json::json!({"debounce":0})).unwrap();
    assert!(
        openwatch::FilterEngine::new(&questions, &BTreeMap::from([("door".into(), opts)])).is_err()
    );
    assert!(serde_json::from_str::<openwatch::FilterOptions>(r#"{"throtle":5}"#).is_err());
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
async fn close_during_reconnect_reports_pending_frames() {
    let srv = SharedMockServer::start();
    let stream = OpenWatchClient::new("test-key", Some(srv.url()))
        .unwrap()
        .connect(
            scenario_config("close_with_pending", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while stream.state() != StreamState::Reconnecting {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 480, &[1]))
        .unwrap();
    assert!(matches!(
        stream.close().await,
        Err(OpenWatchError::Transport(_))
    ));
    assert_eq!(stream.state(), StreamState::Failed);
}

#[tokio::test]
async fn credits_with_backlog() {
    check_credit_failure("credits_with_backlog").await;
    check_credit_failure("credits_during_replay").await;
}

async fn check_credit_failure(scenario: &str) {
    let srv = SharedMockServer::start();
    let stream = OpenWatchClient::new("test-key", Some(srv.url()))
        .unwrap()
        .connect(
            scenario_config(scenario, door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 360, &[1]))
        .unwrap();
    let delta = synthetic_vp9_delta(&[0; 65536]);
    for _ in 0..64 {
        if stream.send_vp9(delta.clone()).is_err() {
            break;
        }
    }
    if scenario == "credits_with_backlog" {
        let _ = stream.close().await;
    }
    let poll = Some(Duration::from_secs(5));
    assert_eq!(stream.receive_result(poll).await.unwrap().unwrap().seq, 0);
    assert_eq!(
        stream.receive_result(poll).await.unwrap_err().error_type(),
        "out_of_credits"
    );
    let _ = stream.close().await;
}

#[tokio::test]
async fn unacked_reattach_cannot_close_cleanly() {
    let srv = SharedMockServer::start();
    let stream = OpenWatchClient::new("test-key", Some(srv.url()))
        .unwrap()
        .connect(
            scenario_config("unacked_reattach", door_question(), vec![]),
            BTreeMap::new(),
        )
        .await
        .unwrap();
    stream
        .send_vp9(synthetic_vp9_keyframe(640, 360, &[1]))
        .unwrap();
    assert!(matches!(
        stream.receive_result(Some(Duration::from_secs(5))).await,
        Err(OpenWatchError::Transport(_))
    ));
    let _ = stream.close().await;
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

#[tokio::test]
async fn watch_forwarded_sources() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let cfg = scenario_config("normal", door_question(), vec![]);
    for (name, n) in [
        ("live.ts", 2),
        ("photo.jpg", 1),
        ("camera.mjpg", 2),
        ("clip.mp4", 5),
        ("live.m3u8", 2),
        ("init.m3u8", 2),
        ("master.m3u8", 2),
    ] {
        let mut count = 0;
        client
            .watch(
                &format!("{}/source/{name}", srv.url()),
                cfg.clone(),
                |frame| {
                    assert_eq!(frame.seq, count);
                    assert!(!frame.answers.is_empty());
                    count += 1;
                    true
                },
            )
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(count, n, "{name}");
    }
    let mut large = cfg.clone();
    large.model = "mock:large".into();
    let mut n = 0;
    client
        .watch(&format!("{}/source/clip.mp4", srv.url()), large, |_| {
            n += 1;
            true
        })
        .await
        .unwrap();
    assert_eq!(n, 5);
    // A numbered drop stands for frame 2: skip it and read on to ended.
    for model in ["mock:dropped", "mock:large-dropped"] {
        let mut dropped = cfg.clone();
        dropped.model = model.into();
        let mut seqs = Vec::new();
        client
            .watch(
                &format!("{}/source/clip.mp4", srv.url()),
                dropped,
                |frame| {
                    seqs.push(frame.seq);
                    true
                },
            )
            .await
            .unwrap_or_else(|e| panic!("{model}: {e}"));
        assert_eq!(seqs, [0, 1, 3, 4], "{model}");
    }
    let mut legacy = cfg.clone();
    legacy.model = "mock:legacy".into();
    let error = client
        .watch(&format!("{}/source/live.m3u8", srv.url()), legacy, |_| {
            panic!("sent without encoding negotiation")
        })
        .await
        .unwrap_err();
    assert!(matches!(error, OpenWatchError::Protocol(_)));
    let Ok(path) = std::env::var("OPENWATCH_WATCH_VIDEO") else {
        return;
    };
    for model in ["mock:error", "mock:truncated", "mock:large"] {
        let mut cfg = cfg.clone();
        cfg.model = model.into();
        let mut count = 0;
        let result = client
            .watch(&path, cfg, |frame| {
                assert_eq!(frame.seq, count);
                assert_eq!(frame.t, count as f64 / 5.0);
                count += 1;
                true
            })
            .await;
        assert_eq!(count, 5, "{model}: {result:?}");
        assert_eq!(result.is_ok(), model == "mock:large", "{model}: {result:?}");
    }
}

#[tokio::test]
async fn watch_media() {
    if std::env::var("OPENWATCH_RTSP_TEST").as_deref() != Ok("1") {
        return;
    }
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let cfg = scenario_config("normal", door_question(), vec![]);
    let camera = reqwest::get(format!("{}/source/rtsp", srv.url()))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for codec in ["h264", "h265", "mjpeg"] {
        let mut count = 0;
        client
            .watch(&camera.replace("h264", codec), cfg.clone(), |result| {
                assert_eq!(result.seq, count);
                count += 1;
                true
            })
            .await
            .unwrap_or_else(|e| panic!("{codec}: {e}"));
        assert_eq!(count, 2, "{codec}");
    }
    let mut received = false;
    client
        .watch_with_options(
            &camera,
            cfg.clone(),
            openwatch::WatchOptions {
                encode_locally: true,
            },
            |_| {
                received = true;
                false
            },
        )
        .await
        .unwrap();
    assert!(received, "expected local VP9 camera frame");
    if let Ok(path) = std::env::var("OPENWATCH_WATCH_VIDEO") {
        let mut count = 0;
        client
            .watch_with_options(
                &path,
                cfg,
                openwatch::WatchOptions {
                    encode_locally: true,
                },
                |result| {
                    assert_eq!(result.t, count as f64 / 5.0);
                    count += 1;
                    true
                },
            )
            .await
            .unwrap();
        assert_eq!(count, 5);
    }
}

#[tokio::test]
async fn watch_delayed_result() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let mut cfg = scenario_config("normal", door_question(), vec![]);
    cfg.model = "mock:delayed".into();
    let mut got = false;
    let source = format!("{}/source/stalled.ts", srv.url());
    tokio::time::timeout(
        Duration::from_secs(3),
        client.watch(&source, cfg, |_| {
            got = true;
            false
        }),
    )
    .await
    .expect("pending source read blocked result")
    .unwrap();
    assert!(got);
}

#[tokio::test]
async fn watch_images() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let cfg = scenario_config("normal", door_question(), vec![]);
    let images: &[&[u8]] = &[
        b"GIF87aFixture",
        b"BMFixture",
        b"II*\x00Fixture",
        b"MM\x00*Fixture",
        b"\x00\x00\x00\x18ftypavif",
        b"\x00\x00\x00\x18ftypheic",
        b"RIFFxxxxWEBP",
        b"\x89PNG\r\n\x1a\n",
    ];
    for (question, expected) in [("sparse-watch", 1), ("silent-watch", 0)] {
        let mut got = 0;
        tokio::time::timeout(
            Duration::from_secs(5),
            client.watch_images(vec![b"BMFixture".to_vec(); 3], question, |r| {
                assert_eq!(r.seq, 0);
                assert_eq!(r.client_seq, Some(2));
                got += 1;
                true
            }),
        )
        .await
        .expect("sending stalled waiting for a result")
        .unwrap();
        assert_eq!(got, expected);
    }
    let source = images.iter().map(|img| img.to_vec());
    let mut count = 0;
    client
        .watch_images(source, cfg.clone(), |_| {
            count += 1;
            true
        })
        .await
        .unwrap();
    assert_eq!(count, images.len());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("animation.bin");
    std::fs::write(&file, images[0]).unwrap();
    let mut n = 0;
    client
        .watch(file.to_str().unwrap(), cfg, |_| {
            n += 1;
            true
        })
        .await
        .unwrap();
    assert_eq!(n, 5, "GIF should use video upload");
}

#[tokio::test]
async fn watch_input_window() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let source = format!("{}/source/live.m3u8", srv.url());
    for model in ["mock:window", "mock:single", "mock:bad-window"] {
        let mut config = scenario_config("normal", door_question(), vec![]);
        config.model = model.into();
        let mut n = 0;
        let outcome = tokio::time::timeout(
            Duration::from_secs(4),
            client.watch(&source, config, |_| {
                n += 1;
                true
            }),
        )
        .await
        .expect("window stalled");
        if model == "mock:bad-window" {
            assert!(matches!(outcome, Err(OpenWatchError::Protocol(_))));
            assert_eq!(n, 0);
        } else {
            outcome.unwrap();
            assert_eq!(n, 2, "{model}");
        }
    }
}

#[tokio::test]
async fn watch_shorthand() {
    let srv = SharedMockServer::start();
    let client = OpenWatchClient::new("test-key", Some(srv.url())).unwrap();
    let source = format!("{}/source/clip.mp4", srv.url());
    let mut count = 0;
    client
        .watch(&source, "Is anyone here?", |r| {
            assert_eq!(r.seq, count);
            assert_eq!(r.t, count as f64 / 5.0);
            assert_eq!(r.latency_ms, 3.5);
            assert_eq!(r.answers.len(), 1);
            assert_eq!(r.answers[0].question, "q1");
            assert_eq!(r.answers[0].value, openwatch::Value::YesNo(count > 0));
            count += 1;
            true
        })
        .await
        .unwrap();
    assert_eq!(count, 5);

    let mut first = None;
    client
        .watch_with_options(
            &source,
            Question::count("People?"),
            Default::default(),
            |r| {
                first = Some(r.answers[0].value.clone());
                false
            },
        )
        .await
        .unwrap();
    assert_eq!(first, Some(openwatch::Value::Count(1.0)));

    let qs = vec![
        Question::count("People?"),
        Question::yes_no("Open?").with_id("q1"),
    ];
    let mut ids = Vec::new();
    client
        .watch_images([b"BMFixture".to_vec()], qs, |r| {
            ids.extend(r.answers.into_iter().map(|a| a.question));
            true
        })
        .await
        .unwrap();
    assert_eq!(ids, ["q2", "q1"]);
}
