//! The content that version 16 adds: the run end `stopped_at_drain`. Pinned
//! forms, the round trip in each frame that carries a run end, and the refusal
//! of an end that does not follow its rule.

use serde_json::json;

use super::*;

/// A result frame that ended at a worker drain, with its bytes pinned.
#[test]
fn a_result_frame_that_stopped_at_a_drain_has_its_pinned_form() {
    let frame = ChildFrame::Result(ResultFrame {
        task_id: task_id(T1),
        end: RunEnd::StoppedAtDrain,
        started_at: reported(),
        rss: RssReading::Unreadable,
        task_loop: NoLeftWork::NoTaskLoop,
        child: ChildAfterFrame::ServesOn,
    });
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();
    let (meta, body) = split(&bytes);
    assert_eq!(body, b"");
    let meta: serde_json::Value = serde_json::from_slice(&meta).unwrap();
    assert_eq!(meta["end"], json!({"kind": "stopped_at_drain"}));
    assert_eq!(decode_child_bytes(&bytes).unwrap(), frame);
}

/// A shared run that ended at a worker drain round trips as a finished seat.
#[test]
fn a_shared_result_frame_that_stopped_at_a_drain_round_trips() {
    let frame = ChildFrame::SharedResult(SharedResultFrame {
        run: run_ref(9, T5),
        end: SeatEnd::Finished(RunEnd::StoppedAtDrain),
        started_at: reported(),
        rss: RssReading::Unreadable,
        child: ChildAfterFrame::ServesOn,
    });
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();
    assert_eq!(decode_child_bytes(&bytes).unwrap(), frame);
}

/// A body that returned at a drain and left work on the loop reports it in a
/// `body_returned` frame.
#[test]
fn a_body_returned_frame_that_stopped_at_a_drain_round_trips() {
    let frame = ChildFrame::BodyReturned(BodyReturnedFrame {
        task_id: task_id(T1),
        returned: BodyEnd::StoppedAtDrain,
        started_at: start_time(),
        left: LoopHoldsTasks::new(NonZeroU64::new(1).unwrap(), names(&["app.tasks.left"]))
            .expect("one task left"),
    });
    let bytes = encode_child_frame(&frame).unwrap().to_bytes();
    assert_eq!(decode_child_bytes(&bytes).unwrap(), frame);
}

/// An end that stopped at a drain reports the start of its attempt: its body
/// ran. A result frame with no reported start is refused.
#[test]
fn a_stop_at_a_drain_with_no_reported_start_is_refused() {
    let meta = json!({
        "kind": "result",
        "task_id": T1,
        "end": {"kind": "stopped_at_drain"},
        "started_at": {"kind": "not_reported"},
        "rss_mb": null,
        "task_loop": {"kind": "none"},
        "child": "serves_on"
    });
    match malformed_child(&framed(&meta.to_string(), b"")) {
        MalformedFrame::BrokenRule { field, .. } => assert_eq!(field, "started_at"),
        other => panic!("expected a broken started_at rule, got {other:?}"),
    }
}

/// The end carries no member besides its kind and no body.
#[test]
fn a_stop_at_a_drain_with_a_body_or_a_member_is_refused() {
    let with_member = json!({
        "kind": "result",
        "task_id": T1,
        "end": {"kind": "stopped_at_drain", "detail": "x"},
        "started_at": {"kind": "reported", "time": "2026-11-16T09:30:01.250Z"},
        "rss_mb": null,
        "task_loop": {"kind": "none"},
        "child": "serves_on"
    });
    assert_eq!(
        malformed_child(&framed(&with_member.to_string(), b"")),
        MalformedFrame::UnknownField {
            field: "end.detail".to_owned(),
        },
    );
    let plain = json!({
        "kind": "result",
        "task_id": T1,
        "end": {"kind": "stopped_at_drain"},
        "started_at": {"kind": "reported", "time": "2026-11-16T09:30:01.250Z"},
        "rss_mb": null,
        "task_loop": {"kind": "none"},
        "child": "serves_on"
    });
    assert_eq!(
        malformed_child(&framed(&plain.to_string(), b"body")),
        MalformedFrame::UnexpectedBody {
            kind: "stopped_at_drain",
            body_bytes: 4,
        },
    );
}
