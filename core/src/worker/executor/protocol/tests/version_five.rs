//! The content that version 5 adds: the `cause` of `cancel_run`, `operator`
//! or `claim_lost`. Pinned bytes for each cause, a refusal for a missing or
//! unknown cause, and the named mismatch of a version-4 peer.

use serde_json::{json, Value};

use super::*;

fn malformed_parent_value(meta: &Value, body: &[u8]) -> MalformedFrame {
    malformed_parent(&framed(&meta.to_string(), body))
}

/// A version-4 child: its ready frame is named as a mismatch.
#[test]
fn a_version_four_ready_frame_is_a_protocol_mismatch() {
    let ready = framed(
        r#"{"kind":"ready","protocol":4,"pid":4242,"rss_mb":27.25}"#,
        b"",
    );
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(4),
        })),
    );
}

/// The stop of a run whose claim is lost carries the cause `claim_lost`.
#[test]
fn the_stop_of_a_lost_claim_names_its_cause() {
    assert_parent_bytes(
        &ParentFrame::CancelRun {
            target: CancelTarget::Isolated {
                task_id: task_id(T1),
            },
            cause: CancelRunCause::ClaimLost,
        },
        &framed(
            concat!(
                r#"{"kind":"cancel_run","target":{"kind":"isolated","#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000001"},"cause":"claim_lost"}"#,
            ),
            b"",
        ),
    );
    assert_parent_bytes(
        &ParentFrame::CancelRun {
            target: CancelTarget::Shared(run_ref(7, T2)),
            cause: CancelRunCause::ClaimLost,
        },
        &framed(
            concat!(
                r#"{"kind":"cancel_run","target":{"kind":"shared","dispatch":7,"#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000002"},"cause":"claim_lost"}"#,
            ),
            b"",
        ),
    );
}

/// A `cancel_run` with no cause, or with a cause outside the known ones, is
/// refused with the field.
#[test]
fn a_cancel_run_with_no_cause_or_an_unknown_cause_is_refused() {
    let isolated = json!({"kind": "isolated", "task_id": T1});
    assert_eq!(
        malformed_parent_value(&json!({"kind": "cancel_run", "target": isolated}), b""),
        MalformedFrame::MissingField {
            field: "cause".to_owned(),
        },
    );
    assert_eq!(
        malformed_parent_value(
            &json!({"kind": "cancel_run", "target": isolated, "cause": "deadline"}),
            b"",
        ),
        MalformedFrame::BrokenRule {
            field: "cause".to_owned(),
            rule: "is not one of operator, workflow_ending, workflow_stop_steps, run_cancel, \
                   claim_lost, wake_up_time_limit, worker_draining, timeout",
        },
    );
    assert_eq!(
        malformed_parent_value(
            &json!({"kind": "cancel_run", "target": isolated, "cause": 1}),
            b"",
        ),
        MalformedFrame::WrongType {
            field: "cause".to_owned(),
            expected: ExpectedType::Text,
        },
    );
}
