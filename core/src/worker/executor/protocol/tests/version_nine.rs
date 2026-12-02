//! The content that version 9 adds: the child frame `end_progress`. Pinned
//! bytes, the bound of `work`, the refusal of a missing or unknown field, and
//! the named mismatch of a version-8 peer.

use serde_json::json;

use super::*;

/// The one place that pins the number of the version of this build.
#[test]
fn this_build_speaks_version_nine() {
    assert_eq!(PROTOCOL_VERSION, 9);
}

/// A version-8 child: its ready frame is named as a mismatch, so the parent
/// refuses it at boot.
#[test]
fn a_version_eight_ready_frame_is_a_protocol_mismatch() {
    let ready = framed(
        r#"{"kind":"ready","protocol":8,"pid":4242,"rss_mb":27.25}"#,
        b"",
    );
    assert_eq!(
        decode_child_bytes(&ready),
        Err(ChildFrameRefusal::ProtocolMismatch(ProtocolMismatch {
            received: ReceivedProtocol::Named(8),
        })),
    );
}

fn end_progress_meta(work: serde_json::Value) -> String {
    json!({"kind": "end_progress", "dispatch": 7, "task_id": T2, "work": work}).to_string()
}

/// The frame has the tag `end_progress`, the run and the count, and no body.
#[test]
fn the_end_progress_frame_has_its_pinned_bytes() {
    assert_child_bytes(
        &ChildFrame::EndProgress(EndProgressFrame {
            run: run_ref(7, T2),
            work: EndWork::new(123_456).unwrap(),
        }),
        &framed(
            concat!(
                r#"{"kind":"end_progress","dispatch":7,"#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000002","work":123456}"#,
            ),
            b"",
        ),
    );
}

#[test]
fn a_count_of_zero_and_a_count_at_the_bound_are_valid() {
    for work in [0, END_WORK_BOUND] {
        let decoded = decode_child_bytes(&framed(&end_progress_meta(json!(work)), b""));
        assert_eq!(
            decoded,
            Ok(ChildFrame::EndProgress(EndProgressFrame {
                run: run_ref(7, T2),
                work: EndWork::new(work).unwrap(),
            })),
        );
    }
}

/// The bound is 16 per byte of the largest body plus one byte.
#[test]
fn the_bound_of_the_count_is_sixteen_per_byte_of_the_largest_body_plus_one() {
    assert_eq!(END_WORK_PER_BYTE, 16);
    assert_eq!(END_WORK_BOUND, 16 * (MAX_BODY_BYTES + 1));
    assert_eq!(END_WORK_BOUND, 1 << 34);
}

/// A count above the bound is a malformed frame.
#[test]
fn a_count_above_the_bound_is_malformed() {
    let over = framed(&end_progress_meta(json!(END_WORK_BOUND + 1)), b"");
    assert_eq!(
        malformed_child(&over),
        MalformedFrame::OutOfBounds {
            field: "work".to_owned(),
        },
    );
}

#[test]
fn a_count_that_is_not_a_whole_number_is_malformed() {
    for work in [json!(-1), json!(1.5), json!("12")] {
        let bytes = framed(&end_progress_meta(work.clone()), b"");
        assert!(
            matches!(
                decode_child_bytes(&bytes),
                Err(ChildFrameRefusal::Malformed(_))
            ),
            "{work}",
        );
    }
}

#[test]
fn an_end_progress_frame_without_its_count_is_malformed() {
    let meta = json!({"kind": "end_progress", "dispatch": 7, "task_id": T2});
    assert_eq!(
        malformed_child(&framed(&meta.to_string(), b"")),
        MalformedFrame::MissingField {
            field: "work".to_owned(),
        },
    );
}

#[test]
fn an_end_progress_frame_with_another_field_is_malformed() {
    let meta = json!({
        "kind": "end_progress",
        "dispatch": 7,
        "task_id": T2,
        "work": 5,
        "produced_bytes": 5,
    });
    assert_eq!(
        malformed_child(&framed(&meta.to_string(), b"")),
        MalformedFrame::UnknownField {
            field: "produced_bytes".to_owned(),
        },
    );
}

#[test]
fn an_end_progress_frame_with_a_body_is_malformed() {
    let bytes = framed(&end_progress_meta(json!(5)), b"x");
    assert_eq!(
        malformed_child(&bytes),
        MalformedFrame::UnexpectedBody {
            kind: "end_progress",
            body_bytes: 1,
        },
    );
}
