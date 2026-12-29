use openwatch::{
    CreateStreamResponse, Kind, OpenWatchClient, OpenWatchError, Question, StreamConfig,
};
use serde_json::json;

#[test]
fn debug_omits_credentials() {
    let client = OpenWatchClient::new("secret-key", Some("https://example.com")).unwrap();
    let response = CreateStreamResponse {
        id: "test".into(),
        token: "secret-token".into(),
        ws_url: "wss://example.com/?token=secret-query".into(),
        hold_seconds: 60.0,
    };
    assert!(!format!("{client:?} {response:?}").contains("secret-"));
}

#[test]
fn watch_questions() {
    let cfg = StreamConfig::from(vec![
        Question::yes_no("Anyone?"),
        Question::count("How many?").with_id("people"),
        Question::choice("Color?", ["red", "green"]),
        Question::points("Lights?").with_id("q1"),
        Question::boxes("Cars?").with_heatmap(),
        Question::moment("Did it stop?").with_id("q3"),
    ]);
    cfg.validate().unwrap();
    assert_eq!(
        serde_json::to_value(cfg).unwrap(),
        json!({
            "model":"span-03", "res":640, "questions":[
                {"id":"q2","text":"Anyone?","type":"yes_no"},
                {"id":"people","text":"How many?","type":"count"},
                {"id":"q4","text":"Color?","type":{"choice":["red","green"]}},
                {"id":"q1","text":"Lights?","type":{"points":{"heatmap":false}}},
                {"id":"q5","text":"Cars?","type":{"boxes":{"heatmap":true}}},
                {"id":"q3","text":"Did it stop?","type":"moment"}
            ]
        })
    );
    assert_eq!(
        Question::points("?").with_heatmap().kind,
        Kind::Points { heatmap: true }
    );
    assert_eq!(Question::boxes("?").kind, Kind::Boxes { heatmap: false });
    assert_eq!(
        StreamConfig::from("Open?"),
        StreamConfig::from(String::from("Open?"))
    );
}

#[tokio::test]
async fn invalid_watch_questions() {
    let client = OpenWatchClient::new("test", Some("http://localhost")).unwrap();
    for config in [
        StreamConfig::from("  "),
        vec![].into(),
        Question::count("").into(),
        Question::yes_no("?").with_id(" ").into(),
        vec![
            Question::points("?").with_id("a"),
            Question::boxes("?").with_id("a"),
        ]
        .into(),
        Question::choice("?", ["a"]).into(),
        Question::choice("?", ["a", " "]).into(),
        Question::choice("?", ["a", "a"]).into(),
        StreamConfig {
            questions: vec![Question::yes_no("Explicit configs still require IDs")],
            ..Default::default()
        },
    ] {
        assert!(matches!(
            client.watch("unused.mp4", config, |_| true).await,
            Err(OpenWatchError::InvalidConfig(_))
        ));
    }
}

#[test]
fn respan_types_are_interchangeable() {
    let q: respan::span03::Question = Question::count("How many?").with_id("n");
    let cfg: StreamConfig = respan::span03::StreamConfig::from(q);
    cfg.validate().unwrap();
    let error: OpenWatchError = respan::span03::SpanError::InvalidConfig("test".into());
    assert!(matches!(error, OpenWatchError::InvalidConfig(_)));
}
