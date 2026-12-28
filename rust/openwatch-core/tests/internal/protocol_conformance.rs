//! Shared vectors for public APIs. Respan tests its own private wire and replay machinery.
use crate::{parse_vp9_header, Question};
use serde_json::Value;
fn decode_hex(s: &str) -> Vec<u8> {
    assert_eq!(s.len() % 2, 0, "hex string must have even length: '{s}'");
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    let (pairs, _) = bytes.as_chunks::<2>();
    for pair in pairs {
        let hi = (pair[0] as char).to_digit(16).expect("valid hex digit");
        let lo = (pair[1] as char).to_digit(16).expect("valid hex digit");
        out.push(((hi << 4) | lo) as u8);
    }
    out
}

fn verify_vp9(spec: &Value) {
    let parse_cases = spec["parse_cases"].as_array().expect("parse_cases array");
    assert!(!parse_cases.is_empty());
    for case in parse_cases {
        let desc = case["description"].as_str().unwrap_or("unnamed");
        let raw = decode_hex(case["hex"].as_str().expect("hex string"));
        let expect_ok = case["ok"].as_bool().expect("ok bool");
        let res = parse_vp9_header(&raw);
        if !expect_ok {
            assert!(
                res.is_err(),
                "[vp9 parse: {desc}] expected error, got {res:?}"
            );
            continue;
        }
        let info = res.unwrap_or_else(|e| panic!("[vp9 parse: {desc}] unexpected error: {e}"));
        assert_eq!(
            u64::from(info.profile),
            case["profile"].as_u64().expect("profile"),
            "[vp9 parse: {desc}] profile mismatch"
        );
        assert_eq!(
            info.is_keyframe,
            case["is_keyframe"].as_bool().expect("is_keyframe"),
            "[vp9 parse: {desc}] is_keyframe mismatch"
        );
        assert_eq!(
            info.show_frame,
            case["show_frame"].as_bool().expect("show_frame"),
            "[vp9 parse: {desc}] show_frame mismatch"
        );
        assert_eq!(
            info.width.map(u64::from),
            case["width"].as_u64(),
            "[vp9 parse: {desc}] width mismatch"
        );
        assert_eq!(
            info.height.map(u64::from),
            case["height"].as_u64(),
            "[vp9 parse: {desc}] height mismatch"
        );
    }
}
fn verify_questions(spec: &Value) {
    let valid_cases = spec["valid_cases"].as_array().expect("valid_cases array");
    assert!(!valid_cases.is_empty());
    for case in valid_cases {
        let desc = case["description"].as_str().unwrap_or("unnamed");
        let q: Question = serde_json::from_value(case["question"].clone())
            .unwrap_or_else(|e| panic!("[questions valid: {desc}] deserialize failed: {e}"));
        q.validate()
            .unwrap_or_else(|e| panic!("[questions valid: {desc}] validate failed: {e}"));
        let roundtrip = serde_json::to_value(&q).expect("serialize question");
        assert_eq!(
            roundtrip, case["question"],
            "[questions valid: {desc}] roundtrip JSON mismatch"
        );
    }

    let invalid_cases = spec["invalid_cases"]
        .as_array()
        .expect("invalid_cases array");
    assert!(!invalid_cases.is_empty());
    for case in invalid_cases {
        let desc = case["description"].as_str().unwrap_or("unnamed");
        let parsed = serde_json::from_value::<Question>(case["question"].clone());
        let ok = match parsed {
            Ok(q) => q.validate().is_ok(),
            Err(_) => false,
        };
        assert!(
            !ok,
            "[questions invalid: {desc}] expected rejection for {}",
            case["question"]
        );
    }
}

#[test]
fn public_protocol_vectors() {
    let Some(dir) = crate::shared_spec_dir("protocol") else {
        return;
    };
    let load = |file| serde_json::from_slice(&std::fs::read(dir.join(file)).unwrap()).unwrap();
    verify_vp9(&load("vp9.json"));
    verify_questions(&load("questions.json"));
}
