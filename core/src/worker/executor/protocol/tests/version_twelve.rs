//! The content that version 12 adds: `notice_forwarding` in the init frame,
//! the child frame `notice_events` and the parent frame `worker_ended_span`.
//! Pinned bytes, the bounds, and the refusal of a missing or unknown field.

use serde_json::json;
use uuid::Uuid;

use super::version_three::{carrier_trace, handler_init};
use super::*;
use crate::worker::executor::protocol::{
    NoticeBatch, NoticeCountOutOfBounds, NoticeForwarding, RunWorkflow, StoredNoticeCountRefused,
    WorkerEndedSpanFrame,
};
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode};
use perennial_core_model::core::config::bounded::BoundedU32;
use perennial_core_model::core::task::ExecutionMode;
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_model::events::{RunTrace, StepNumber};
use perennial_core_store::feed::packed::{decode_group, encode_event, PackedEvent};

fn packed_event(number: i64) -> PackedEvent {
    PackedEvent {
        kind: FeedEventKind::TaskRunSent,
        subject: Some(Uuid::from_u128(7)),
        other: None,
        code: 1,
        detail: 0,
        number,
        at: chrono::DateTime::from_timestamp_micros(1_700_000_000_123_456).unwrap(),
        data: vec![1, 2, 3],
        reason: Some("operator".to_owned()),
    }
}

fn two_packed_events() -> Vec<u8> {
    let mut bytes = encode_event(&packed_event(1)).unwrap();
    bytes.extend(encode_event(&packed_event(2)).unwrap());
    bytes
}

#[test]
fn the_init_frame_names_whether_the_child_forwards_the_notices() {
    for forwarding in [NoticeForwarding::Forwarded, NoticeForwarding::NotForwarded] {
        let mut init = handler_init();
        init.notice_forwarding = forwarding;
        let frame = ParentFrame::Init(init);
        let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
        let text = String::from_utf8_lossy(&bytes).into_owned();
        assert!(
            text.contains(&format!(r#""notice_forwarding":"{}""#, forwarding.as_str())),
            "{text}"
        );
        assert_eq!(decode_parent_bytes(&bytes), Ok(frame));
    }
}

#[test]
fn an_init_frame_with_an_unknown_notice_forwarding_is_refused() {
    let bytes = encode_parent_frame(&ParentFrame::Init(handler_init()))
        .unwrap()
        .to_bytes();
    let (meta, _body) = split(&bytes);
    let mut meta: serde_json::Value = serde_json::from_slice(&meta).unwrap();
    meta["notice_forwarding"] = json!("sometimes");
    assert!(matches!(
        decode_parent_bytes(&framed(&meta.to_string(), b"")),
        Err(ParentFrameRefusal::Malformed(
            MalformedFrame::BrokenRule { .. }
        ))
    ));
}

#[test]
fn the_notice_events_frame_carries_the_packed_events_in_its_body() {
    let batch = NoticeBatch::new(2, two_packed_events()).unwrap();
    let frame = ChildFrame::NoticeEvents(batch.clone());
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();
    let (meta, body) = split(&bytes);
    assert_eq!(
        String::from_utf8(meta).unwrap(),
        r#"{"kind":"notice_events","count":2}"#
    );
    assert_eq!(body, two_packed_events());
    assert_eq!(decode_child_bytes(&bytes), Ok(frame));
    let events = decode_group(batch.packed(), 2).unwrap();
    assert_eq!(events, vec![packed_event(1), packed_event(2)]);
}

#[test]
fn a_notice_events_frame_counts_one_event_or_more_and_at_most_a_group() {
    assert_eq!(
        NoticeBatch::new(0, Vec::new()),
        Err(NoticeCountOutOfBounds { count: 0 })
    );
    assert_eq!(
        NoticeBatch::new(1_001, Vec::new()),
        Err(NoticeCountOutOfBounds { count: 1_001 })
    );
    assert!(NoticeBatch::new(1_000, Vec::new()).is_ok());
    // A stored negative count is refused as negative, never read as zero.
    assert_eq!(
        NoticeBatch::of_stored_count(-1, Vec::new()),
        Err(StoredNoticeCountRefused::Negative { stored: -1 })
    );
    assert_eq!(
        NoticeBatch::of_stored_count(0, Vec::new()),
        Err(StoredNoticeCountRefused::OutOfBounds(
            NoticeCountOutOfBounds { count: 0 }
        ))
    );
    assert!(NoticeBatch::of_stored_count(2, Vec::new()).is_ok());
    for count in [0_u64, 1_001] {
        let meta = json!({"kind": "notice_events", "count": count}).to_string();
        let bytes = framed(&meta, b"x");
        assert!(
            matches!(
                decode_child_bytes(&bytes),
                Err(ChildFrameRefusal::Malformed(
                    MalformedFrame::OutOfBounds { .. }
                ))
            ),
            "{count}"
        );
    }
}

#[test]
fn a_notice_events_frame_refuses_an_unknown_field() {
    let meta = r#"{"kind":"notice_events","count":1,"extra":1}"#;
    assert!(matches!(
        decode_child_bytes(&framed(meta, b"x")),
        Err(ChildFrameRefusal::Malformed(
            MalformedFrame::UnknownField { .. }
        ))
    ));
}

fn span_frame() -> WorkerEndedSpanFrame {
    WorkerEndedSpanFrame {
        task_id: Uuid::from_u128(7),
        task_name: BoundedText::new("send_email".to_owned()).unwrap(),
        queue_name: BoundedText::new("default".to_owned()).unwrap(),
        attempt: BoundedU32::try_from(2).unwrap(),
        worker_id: BoundedText::new("worker-7".to_owned()).unwrap(),
        child_execution: ExecutionMode::Isolated,
        seat_end: SeatEndCode::TimeLimitAloneInOwnCode,
        error_code: BuiltInCode::TaskTimeout,
        started_at: chrono::DateTime::from_timestamp_nanos(1_700_000_000_000_123_456),
        ended_at: chrono::DateTime::from_timestamp_nanos(1_700_000_030_500_654_321),
        trace: carrier_trace(),
        workflow: RunWorkflow::InWorkflow {
            workflow_id: Uuid::from_u128(0x61),
            step_seq: StepNumber::try_from(3).unwrap(),
            root_workflow_id: Uuid::from_u128(0x62),
        },
    }
}

#[test]
fn the_worker_ended_span_frame_has_its_pinned_bytes() {
    assert_parent_bytes(
        &ParentFrame::WorkerEndedSpan(span_frame()),
        &framed(
            concat!(
                r#"{"kind":"worker_ended_span","task_id":"00000000-0000-0000-0000-000000000007","#,
                r#""task_name":"send_email","queue_name":"default","attempt":2,"#,
                r#""worker_id":"worker-7","child_execution":"ISOLATED","#,
                r#""seat_end":"TIME_LIMIT_ALONE_IN_OWN_CODE","error_code":"TASK_TIMEOUT","#,
                r#""started_at":"2023-11-14T22:13:20.000123456Z","#,
                r#""ended_at":"2023-11-14T22:13:50.500654321Z","#,
                r#""trace":{"kind":"carrier","text":"{\"traceparent\":\"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01\"}"},"#,
                r#""workflow":{"kind":"in_workflow","workflow_id":"00000000-0000-0000-0000-000000000061","#,
                r#""step_seq":3,"root_workflow_id":"00000000-0000-0000-0000-000000000062"}}"#,
            ),
            b"",
        ),
    );
}

#[test]
fn a_worker_ended_span_frame_with_no_trace_round_trips() {
    let mut span = span_frame();
    span.trace = RunTrace::NoCarrier;
    span.workflow = RunWorkflow::NotInWorkflow;
    let frame = ParentFrame::WorkerEndedSpan(span);
    let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
    assert_eq!(decode_parent_bytes(&bytes), Ok(frame));
}

#[test]
fn each_malformed_worker_ended_span_frame_is_refused() {
    let encoded = encode_parent_frame(&ParentFrame::WorkerEndedSpan(span_frame()))
        .unwrap()
        .to_bytes();
    let good: serde_json::Value = serde_json::from_slice(&split(&encoded).0).unwrap();
    let change = |key: &str, value: Option<serde_json::Value>| {
        let mut meta = good.clone();
        let object = meta.as_object_mut().unwrap();
        match value {
            Some(value) => object.insert(key.to_owned(), value),
            None => object.remove(key),
        };
        decode_parent_bytes(&framed(&meta.to_string(), b""))
    };
    for (key, value) in [
        ("attempt", Some(json!(0))),
        ("seat_end", Some(json!("NOT_A_SEAT_END"))),
        ("error_code", Some(json!("NOT_A_CODE"))),
        ("child_execution", Some(json!("SOMEWHERE"))),
        ("origin", Some(json!("ELSEWHERE"))),
        ("started_at", Some(json!("yesterday"))),
        ("task_id", None),
        ("trace", None),
    ] {
        assert!(
            matches!(
                change(key, value.clone()),
                Err(ParentFrameRefusal::Malformed(_))
            ),
            "{key} {value:?}"
        );
    }
    let mut extra = good.clone();
    extra
        .as_object_mut()
        .unwrap()
        .insert("extra".to_owned(), json!(1));
    assert!(matches!(
        decode_parent_bytes(&framed(&extra.to_string(), b"")),
        Err(ParentFrameRefusal::Malformed(
            MalformedFrame::UnknownField { .. }
        ))
    ));
    assert!(matches!(
        decode_parent_bytes(&framed(&good.to_string(), b"body")),
        Err(ParentFrameRefusal::Malformed(_))
    ));
}
