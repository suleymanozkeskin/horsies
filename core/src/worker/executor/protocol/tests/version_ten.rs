//! The content that version 10 adds: the child frame `isolated_end_path`.
//! Pinned bytes, the bound of `work`, the refusal of a missing or unknown
//! field, and the named mismatch of a version-9 peer.

use serde_json::json;

use super::*;

/// The one place that pins the number of the version of this build.
#[test]
fn this_build_speaks_version_twenty_three() {
    assert_eq!(PROTOCOL_VERSION, 23);
}

/// A version-9 child: its ready frame is named as a mismatch, so the parent
/// refuses it at boot. The frame of a build that reads another version than
/// its own is built from `PROTOCOL_VERSION`.
#[test]
fn a_ready_frame_of_the_version_before_this_build_is_a_protocol_mismatch() {
    let earlier = PROTOCOL_VERSION - 1;
    let ready = framed(
        &format!(r#"{{"kind":"ready","protocol":{earlier},"pid":4242,"rss_mb":27.25}}"#),
        b"",
    );
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(u64::from(earlier)),
        })),
    );
}

fn isolated_end_path_meta(work: &serde_json::Value) -> String {
    json!({"kind": "isolated_end_path", "task_id": T2, "work": work}).to_string()
}

/// The frame has the tag `isolated_end_path`, the task and the count, and no
/// body.
#[test]
fn the_isolated_end_path_frame_has_its_pinned_bytes() {
    assert_child_bytes(
        &ChildFrame::IsolatedEndPath(IsolatedEndPathFrame {
            task_id: Uuid::parse_str(T2).unwrap(),
            work: EndWork::new(123_456).unwrap(),
        }),
        &framed(
            concat!(
                r#"{"kind":"isolated_end_path","#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000002","work":123456}"#,
            ),
            b"",
        ),
    );
}

/// The latch frame carries a count of 0; the bound is valid.
#[test]
fn a_count_of_zero_and_a_count_at_the_bound_are_valid() {
    for work in [0, END_WORK_BOUND] {
        let decoded = decode_child_bytes(&framed(&isolated_end_path_meta(&json!(work)), b""));
        assert_eq!(
            decoded,
            Ok(ChildFrame::IsolatedEndPath(IsolatedEndPathFrame {
                task_id: Uuid::parse_str(T2).unwrap(),
                work: EndWork::new(work).unwrap(),
            })),
        );
    }
}

#[test]
fn a_count_above_the_bound_is_malformed() {
    let over = framed(&isolated_end_path_meta(&json!(END_WORK_BOUND + 1)), b"");
    assert_eq!(
        malformed_child(&over),
        MalformedFrame::OutOfBounds {
            field: "work".to_owned(),
        },
    );
}

#[test]
fn a_frame_without_its_count_is_malformed() {
    let meta = json!({"kind": "isolated_end_path", "task_id": T2});
    assert_eq!(
        malformed_child(&framed(&meta.to_string(), b"")),
        MalformedFrame::MissingField {
            field: "work".to_owned(),
        },
    );
}

/// A shared child's `dispatch` is not a field of this frame.
#[test]
fn a_frame_with_a_dispatch_is_malformed() {
    let meta = json!({"kind": "isolated_end_path", "dispatch": 7, "task_id": T2, "work": 5});
    assert_eq!(
        malformed_child(&framed(&meta.to_string(), b"")),
        MalformedFrame::UnknownField {
            field: "dispatch".to_owned(),
        },
    );
}

#[test]
fn a_frame_with_a_body_is_malformed() {
    let bytes = framed(&isolated_end_path_meta(&json!(5)), b"x");
    assert_eq!(
        malformed_child(&bytes),
        MalformedFrame::UnexpectedBody {
            kind: "isolated_end_path",
            body_bytes: 1,
        },
    );
}
