//! The content that version 7 adds: the stop reason `START_REFUSED`. Pinned
//! bytes of the isolated end (with `ends_itself`) and of the shared end
//! (with `serves_on`), and the named mismatch of a version-6 peer.

use super::*;

#[test]
fn this_build_speaks_version_seven() {
    assert_eq!(PROTOCOL_VERSION, 7);
}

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

/// An isolated child whose start was refused for good reports the stop
/// `START_REFUSED` with no start, and says that it ends itself.
#[test]
fn an_isolated_refused_start_ends_the_child_after_its_frame() {
    assert_child_bytes(
        &ChildFrame::Result(ResultFrame {
            task_id: task_id(T5),
            end: RunEnd::StoppedBeforeRunning(StopReason::StartRefused),
            started_at: crate::events::AttemptStart::NotReported,
            rss: RssReading::Unreadable,
            task_loop: NoLeftWork::NoTaskLoop,
            child: ChildAfterFrame::EndsItself,
        }),
        &framed(
            concat!(
                r#"{"kind":"result","task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""end":{"kind":"stopped_before_running","reason":"START_REFUSED"},"#,
                r#""started_at":{"kind":"not_reported"},"#,
                r#""rss_mb":null,"task_loop":{"kind":"none"},"child":"ends_itself"}"#,
            ),
            b"",
        ),
    );
}

/// A seat of a shared child whose start was refused for good reports the
/// stop `START_REFUSED`, and the child serves on.
#[test]
fn a_shared_refused_start_ends_only_its_seat() {
    assert_child_bytes(
        &ChildFrame::SharedResult(SharedResultFrame {
            run: RunRef {
                dispatch: DispatchNumber::new(3).unwrap(),
                task_id: task_id(T5),
            },
            end: SeatEnd::Finished(RunEnd::StoppedBeforeRunning(StopReason::StartRefused)),
            started_at: crate::events::AttemptStart::NotReported,
            rss: RssReading::Unreadable,
            child: ChildAfterFrame::ServesOn,
        }),
        &framed(
            concat!(
                r#"{"kind":"shared_result","dispatch":3,"#,
                r#""task_id":"0190f5a2-7b1c-7d3e-8f00-000000000005","#,
                r#""end":{"kind":"stopped_before_running","reason":"START_REFUSED"},"#,
                r#""started_at":{"kind":"not_reported"},"rss_mb":null,"child":"serves_on"}"#,
            ),
            b"",
        ),
    );
}
