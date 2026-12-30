//! The content that version 17 adds: `ended_spans` in the init frame.
//! Pinned bytes, and the refusal of a missing, unknown or empty member.

use serde_json::json;

use super::version_three::handler_init;
use super::*;
use perennial_core_model::worker_manifest::WorkerEndedSpans;
use perennial_core_operations::client_calls::config::OtlpEndpointText;

fn make_spans() -> WorkerEndedSpans {
    WorkerEndedSpans::MakeSpans {
        endpoint: OtlpEndpointText::new("http://127.0.0.1:4318/v1/traces".to_owned()).unwrap(),
    }
}

fn init_meta_with(spans: WorkerEndedSpans) -> serde_json::Value {
    let mut init = handler_init();
    init.ended_spans = spans;
    let bytes = encode_parent_frame(&ParentFrame::Init(init))
        .unwrap()
        .to_bytes();
    let (meta, _body) = split(&bytes);
    serde_json::from_slice(&meta).unwrap()
}

#[test]
fn an_init_frame_carries_the_endpoint_for_the_spans_of_ended_attempts() {
    let mut init = handler_init();
    init.ended_spans = make_spans();
    let frame = ParentFrame::Init(init);
    let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
    let text = String::from_utf8_lossy(&bytes).into_owned();
    assert!(
        text.contains(
            r#""ended_spans":{"kind":"make_spans","endpoint":"http://127.0.0.1:4318/v1/traces"}"#
        ),
        "{text}"
    );
    assert_eq!(decode_parent_bytes(&bytes), Ok(frame));
}

#[test]
fn an_init_frame_without_spans_names_no_spans() {
    let mut init = handler_init();
    init.ended_spans = WorkerEndedSpans::NoSpans;
    let frame = ParentFrame::Init(init);
    let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
    let text = String::from_utf8_lossy(&bytes).into_owned();
    assert!(
        text.contains(r#""ended_spans":{"kind":"no_spans"}"#),
        "{text}"
    );
    assert_eq!(decode_parent_bytes(&bytes), Ok(frame));
}

#[test]
fn an_init_frame_without_the_spans_member_is_malformed() {
    let mut meta = init_meta_with(WorkerEndedSpans::NoSpans);
    meta.as_object_mut().unwrap().remove("ended_spans");
    assert!(matches!(
        decode_parent_bytes(&framed(&meta.to_string(), b"")),
        Err(ParentFrameRefusal::Malformed(_))
    ));
}

#[test]
fn an_init_frame_with_an_unknown_spans_kind_or_an_empty_endpoint_is_refused() {
    for spans in [
        json!({"kind": "all_spans"}),
        json!({"kind": "make_spans", "endpoint": ""}),
        json!({"kind": "make_spans"}),
        json!({"kind": "no_spans", "endpoint": "http://x"}),
    ] {
        let mut meta = init_meta_with(WorkerEndedSpans::NoSpans);
        meta["ended_spans"] = spans.clone();
        assert!(
            matches!(
                decode_parent_bytes(&framed(&meta.to_string(), b"")),
                Err(ParentFrameRefusal::Malformed(_))
            ),
            "{spans}"
        );
    }
}
