//! Protocol v11 retires `stopped_before_running` from child result frames
//! because attempts are begun in the worker parent before hand-off.

use super::*;

/// A version-6 child: its ready frame is named as a mismatch.
#[test]
fn a_version_six_ready_frame_is_a_protocol_mismatch() {
    let ready = framed(
        r#"{"kind":"ready","protocol":6,"pid":4242,"rss_mb":27.25}"#,
        b"",
    );
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(6),
        })),
    );
}

/// Protocol v11 rejects `stopped_before_running` on an isolated `result` frame.
#[test]
fn isolated_stopped_before_running_is_rejected_in_protocol_v11() {
    let bytes = framed(
        concat!(
            r#"{"kind":"result","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
            r#""end":{"kind":"stopped_before_running","reason":"START_REFUSED"},"#,
            r#""started_at":{"kind":"not_reported"},"#,
            r#""rss_mb":null,"task_loop":{"kind":"none"},"child":"ends_itself"}"#,
        ),
        b"",
    );
    assert_eq!(
        malformed_child(&bytes),
        MalformedFrame::UnknownKind {
            field: "end.kind".to_owned(),
            kind: BoundedText::cut("stopped_before_running"),
        },
    );
}

/// Protocol v11 rejects `stopped_before_running` on a `shared_result` frame.
#[test]
fn shared_stopped_before_running_is_rejected_in_protocol_v11() {
    let bytes = framed(
        concat!(
            r#"{"kind":"shared_result","dispatch":3,"#,
            r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
            r#""end":{"kind":"stopped_before_running","reason":"START_REFUSED"},"#,
            r#""started_at":{"kind":"not_reported"},"rss_mb":null,"child":"serves_on"}"#,
        ),
        b"",
    );
    assert_eq!(
        malformed_child(&bytes),
        MalformedFrame::UnknownKind {
            field: "end.kind".to_owned(),
            kind: BoundedText::cut("stopped_before_running"),
        },
    );
}
