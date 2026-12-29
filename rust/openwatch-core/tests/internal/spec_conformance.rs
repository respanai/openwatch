use crate::{
    Answer, FilterEngine, FilterOptions, FrameResult, Kind, Question, StreamEvent,
    Value as AnswerValue,
};
use serde_json::json;
use std::collections::BTreeMap;

#[test]
fn v2_filter_engine_answer_decoding_and_question_mapping() {
    let questions = vec![
        Question {
            id: "door".into(),
            text: "is the door open?".into(),
            kind: Kind::YesNo,
        },
        Question {
            id: "mode".into(),
            text: "door mode".into(),
            kind: Kind::Choice(vec!["locked".into(), "ajar".into()]),
        },
        Question {
            id: "people".into(),
            text: "how many people?".into(),
            kind: Kind::Count,
        },
        Question {
            id: "fall".into(),
            text: "did someone fall?".into(),
            kind: Kind::Moment,
        },
    ];
    let mut filters = BTreeMap::new();
    filters.insert(
        "door".into(),
        serde_json::from_value::<FilterOptions>(json!({"debounce": [0.2, 0.2]})).unwrap(),
    );
    filters.insert(
        "mode".into(),
        serde_json::from_value::<FilterOptions>(json!({"debounce": 0.0})).unwrap(),
    );
    filters.insert(
        "people".into(),
        serde_json::from_value::<FilterOptions>(json!({"window": 0.0, "deadband": 0.0})).unwrap(),
    );
    filters.insert(
        "fall".into(),
        serde_json::from_value::<FilterOptions>(json!({"throttle": 1.0})).unwrap(),
    );

    let mut engine = FilterEngine::new(&questions, &filters).unwrap();

    let raw_answers: Vec<Answer> = serde_json::from_value(json!([
        {"question": "door", "value": {"yes_no": true}, "confidence": 0.95},
        {"question": "mode", "value": {"choice": "ajar"}, "confidence": 0.9},
        {"question": "people", "value": {"count": 3}, "confidence": 0.9},
        {"question": "fall", "value": {"moment": true}, "confidence": 0.92}
    ]))
    .expect("decode v2 Answer JSON");

    let ev0 = engine.process_frame(&FrameResult {
        client_seq: None,
        seq: 0,
        t: 0.0,
        answers: raw_answers,
        error: None,
        latency_ms: 4.0,
    });
    assert_eq!(ev0.len(), 3); // mode started, people count_changed, fall fired

    let ev1 = engine.process_frame(&FrameResult {
        client_seq: None,
        seq: 1,
        t: 0.2,
        answers: vec![Answer {
            question: "door".into(),
            value: AnswerValue::YesNo(true),
            confidence: 0.96,
            heatmap: None,
        }],
        error: None,
        latency_ms: 4.0,
    });
    assert_eq!(ev1.len(), 1);
    assert!(matches!(ev1[0], StreamEvent::StateStarted { ref name, .. } if name == "door"));
    assert_eq!(engine.values()["door"], json!(true));
    assert_eq!(engine.values()["mode"], json!("ajar"));
    assert_eq!(engine.values()["people"], json!(3.0));
}

#[test]
fn event_location_roundtrip() {
    let value = serde_json::json!({"type":"event_fired","t":1.0,"name":"car","source":"camera","conf":0.9,
        "where":{"point":[0.2,0.3],"box":[0.1,0.2,0.3,0.4]}});
    let event: crate::StreamEvent = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(event).unwrap(), value);
}

#[test]
fn wire_confidence_boundary() {
    let q = Question {
        id: "fall".into(),
        text: "fall?".into(),
        kind: Kind::Moment,
    };
    let options = FilterOptions {
        min_conf: Some(0.9),
        ..Default::default()
    };
    let mut engine = FilterEngine::new(&[q], &BTreeMap::from([("fall".into(), options)])).unwrap();
    for (seq, (value, expected)) in [("0.9", 1), ("0.899999999", 0), ("0.900000001", 1)]
        .into_iter()
        .enumerate()
    {
        let answer: Answer = serde_json::from_str(&format!(
            r#"{{"question":"fall","value":{{"moment":true}},"confidence":{value}}}"#
        ))
        .unwrap();
        let frame = FrameResult {
            seq: seq as u64,
            client_seq: None,
            t: seq as f64,
            answers: vec![answer],
            error: None,
            latency_ms: 0.0,
        };
        assert_eq!(
            engine.process_frame(&frame).len(),
            expected,
            "confidence {value}"
        );
    }
}

#[test]
fn finite_count_median() {
    let q = Question {
        id: "n".into(),
        text: "people?".into(),
        kind: Kind::Count,
    };
    let mut engine = FilterEngine::new(&[q], &BTreeMap::new()).unwrap();
    for (i, v) in [1e308, 1.5e308].into_iter().enumerate() {
        let answer = Answer {
            question: "n".into(),
            value: AnswerValue::Count(v),
            confidence: 1.0,
            heatmap: None,
        };
        engine.process_frame(&FrameResult {
            seq: i as u64,
            client_seq: None,
            t: i as f64,
            answers: vec![answer],
            error: None,
            latency_ms: 0.0,
        });
    }
    assert_eq!(engine.values()["n"], json!(1.25e308));
}

#[test]
fn rejects_non_object_or_overflowing_locations() {
    for raw in [
        json!({"points":[[0,0,1]]}),
        json!({"boxes":[[0,0,1,1,1]]}),
        json!({"points":[{"x":1e300,"y":0,"score":1}]}),
        json!({"boxes":[{"x0":0,"y0":0,"x1":1,"y1":1e300,"score":1}]}),
    ] {
        assert!(
            serde_json::from_value::<AnswerValue>(raw.clone()).is_err(),
            "accepted {raw}"
        );
    }
    let valid = json!({"points":[{"x":0,"y":0,"score":0.9,"extra":42}]});
    assert!(serde_json::from_value::<AnswerValue>(valid).is_ok());
}

#[test]
fn offline_question_validation() {
    for (text, kind) in [
        (" ", Kind::YesNo),
        ("pick?", Kind::Choice(vec![])),
        ("pick?", Kind::Choice(vec!["a".into(), "a".into()])),
    ] {
        let q = Question {
            id: "q".into(),
            text: text.into(),
            kind,
        };
        assert!(matches!(
            FilterEngine::new(&[q], &BTreeMap::new()),
            Err(crate::OpenWatchError::InvalidConfig(_))
        ));
    }
}
