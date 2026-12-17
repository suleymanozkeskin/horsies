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
/// refused.
#[test]
fn a_blocked_report_under_the_old_millisecond_name_is_refused() {
    let meta = json!({
        "kind": "loop_blocked",
        "culprit": {"kind": "unknown"},
        "blocked_ms": 5_000,
        "where": ""
    });
    let refused = match decode_child_bytes(&framed(&meta.to_string(), b"")) {
        Err(ChildFrameRefusal::Malformed(malformed)) => malformed,
        other => panic!("expected a malformed frame, got {other:?}"),
    };
    assert!(
        matches!(
            refused,
            MalformedFrame::UnknownField { .. } | MalformedFrame::MissingField { .. }
        ),
        "{refused:?}"
    );
}
