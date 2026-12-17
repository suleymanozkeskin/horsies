//! The content that version 15 changes: every length of time in a frame is
//! whole microseconds. A member under its old millisecond name is refused,
//! and a length with a part below one millisecond round trips.

use serde_json::json;

use super::*;

/// The renewal frame under the old member `remaining_ms` is refused as an
/// unknown member of the lease: a millisecond count is never read as
/// microseconds.
#[test]
fn a_lease_under_the_old_millisecond_name_is_refused() {
    let meta = json!({
        "kind": "run_lease",
        "lease": {"kind": "until", "remaining_ms": 5_000}
    });
    assert_eq!(
        malformed_parent(&framed(&meta.to_string(), b"")),
        MalformedFrame::UnknownField {
            field: "lease.remaining_ms".to_owned(),
        },
    );
}

/// A lease with a part below one millisecond keeps every microsecond.
#[test]
fn a_lease_with_a_part_below_one_millisecond_round_trips() {
    let frame = ParentFrame::RunLease(RunLease::Until {
        remaining_micros: RunLeaseMicros::new(1_500).unwrap(),
    });
    let bytes = encode_parent_frame(&frame).unwrap().to_bytes();
    assert_eq!(decode_parent_bytes(&bytes).unwrap(), frame);
    assert!(String::from_utf8_lossy(&bytes).contains(r#""remaining_micros":1500"#));
}

/// The loop-blocked report of a child under the old member `blocked_ms` is
/// refused as an unknown member, and the same report under `blocked_micros`
/// is read: the refusal comes from the member name and from nothing else.
#[test]
fn a_blocked_report_under_the_old_millisecond_name_is_refused() {
    let frame_with = |member: &str| {
        let meta = json!({
            "kind": "loop_blocked",
            "culprit": {"kind": "unknown"},
            member: 5_000,
            "where": ""
        });
        framed(&meta.to_string(), b"")
    };
    assert_eq!(
        malformed_child(&frame_with("blocked_ms")),
        MalformedFrame::UnknownField {
            field: "blocked_ms".to_owned(),
        },
    );
    match decode_child_bytes(&frame_with("blocked_micros")) {
        Ok(ChildFrame::LoopBlocked(blocked)) => assert_eq!(blocked.blocked_micros, 5_000),
        other => panic!("expected a loop-blocked frame, got {other:?}"),
    }
}
