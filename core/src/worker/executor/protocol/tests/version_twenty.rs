//! The content that version 20 adds: the run span trace id, the run span id
//! and the wake-up span id of the wake-up run frames `run_wake_up` and
//! `shared_run_wake_up`. Round trip, pinned fields, refusal of zero or
//! malformed span facts, and the named mismatch of a version-18 peer.

use serde_json::{json, Value};

use super::*;
use crate::broker::registries::WorkflowForm;
use crate::catalog::WorkflowRunState;
use crate::events::RunTrace;

fn wake_up() -> WakeUpFrame {
    WakeUpFrame {
        workflow_run_id: task_id(T1),
        retention_class_id: 2,
        workflow_version_id: 11,
        pending_version_id: Some(12),
        workflow_name: "app.flows.durable".to_owned(),
        workflow_version: 2,
        form: WorkflowForm::DurableFunction,
        max_steps_per_segment: Some(crate::broker::registries::TEST_DURABLE_SEGMENT_STEPS),
        run_state: WorkflowRunState::Active,
        wake_up_placement: 1,
        wake_up_crash_count: 0,
        wake_up_suspect_count: 1,
        deadline: None,
        end_window_ends_at: None,
        had_older_running_defect: false,
        worker_id: 5,
        claim_generation: 99,
        began_at: whole_second_claim_time(),
        wake_up_time_limit_micros: 60_000_000,
        wake_up_time_slice_micros: 10_000_000,
        wake_up_linger_micros: 2_000_000,
        cancel_grace_micros: 5_000_000,
        wake_up_crash_limit: 3,
        trace: RunTrace::NoCarrier,
        run_trace_id: task_id(T2),
        run_span_id: 11,
        wake_up_span_id: 12,
    }
}

fn wake_up_frames() -> [(&'static str, ParentFrame); 2] {
    [
        (
            "run_wake_up",
            ParentFrame::RunWakeUp {
                wake_up: wake_up(),
                run_lease: RunLease::NotEnforced,
            },
        ),
        (
            "shared_run_wake_up",
            ParentFrame::SharedRunWakeUp {
                dispatch: DispatchNumber::new(4).unwrap(),
                wake_up: wake_up(),
                run_lease: RunLease::NotEnforced,
            },
        ),
    ]
}

fn meta_of(frame: &ParentFrame) -> (String, Value) {
    let bytes = encode_parent_frame(frame).unwrap().to_bytes();
    let text = String::from_utf8(split(&bytes).0).unwrap();
    let value = serde_json::from_str(&text).unwrap();
    (text, value)
}

#[test]
fn the_wake_up_frames_carry_the_run_span_facts_before_run_lease() {
    for (kind, frame) in wake_up_frames() {
        let (text, _) = meta_of(&frame);
        assert!(
            text.contains(concat!(
                r#""run_trace_id":"0190f5a2-7b1c-7d3e-8f00-000000000002","#,
                r#""run_span_id":11,"wake_up_span_id":12,"run_lease":"#
            )),
            "{kind}: {text}"
        );
        let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
        assert_eq!(decode_parent_bytes(&bytes), Ok(frame), "{kind}");
    }
}

#[test]
fn a_wake_up_frame_that_waited_carries_the_lease_that_is_left() {
    assert_the_wait_is_taken_from_the_lease("run_wake_up", |run_lease| ParentFrame::RunWakeUp {
        wake_up: wake_up(),
        run_lease,
    });
    assert_the_wait_is_taken_from_the_lease("shared_run_wake_up", |run_lease| {
        ParentFrame::SharedRunWakeUp {
            dispatch: DispatchNumber::new(4).unwrap(),
            wake_up: wake_up(),
            run_lease,
        }
    });
}

#[test]
fn a_wake_up_frame_with_a_zero_or_malformed_span_fact_is_refused() {
    let cases: [(&str, &str, Value); 4] = [
        ("zero run span id", "run_span_id", json!(0)),
        ("zero wake-up span id", "wake_up_span_id", json!(0)),
        ("negative run span id", "run_span_id", json!(-1)),
        ("bad run trace id", "run_trace_id", json!("not-a-uuid")),
    ];
    for (kind, frame) in wake_up_frames() {
        let (_, value) = meta_of(&frame);
        for (what, field, replacement) in &cases {
            let mut meta = value.clone();
            meta[*field] = replacement.clone();
            let bytes = framed(&meta.to_string(), b"{}");
            assert!(
                matches!(
                    decode_parent_bytes(&bytes),
                    Err(ParentFrameRefusal::Malformed(_))
                ),
                "{kind}: {what}"
            );
        }
    }
}

#[test]
fn a_peer_of_version_eighteen_is_a_protocol_mismatch() {
    let init = framed(r#"{"kind":"init","protocol":18}"#, b"");
    assert_eq!(
        decode_parent_bytes(&init),
        Err(ParentFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(18),
        })),
    );
    let ready = framed(r#"{"kind":"ready","protocol":18,"pid":5}"#, b"");
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(18),
        })),
    );
}
