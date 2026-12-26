//! The content that version 25 adds: the child frame `host_seat` of a run of a
//! shared child and of an isolated child.

use super::*;

const SHARED: &str = concat!(
    r#"{"kind":"host_seat","dispatch":7,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000002","#,
    r#""claim_generation":null,"report":"starting"}"#,
);
const ISOLATED: &str = concat!(
    r#"{"kind":"host_seat","dispatch":null,"task_id":"0190f5a2-7b1c-7d3e-8f00-000000000002","#,
    r#""claim_generation":3,"report":"ready"}"#,
);

#[test]
fn a_host_seat_frame_names_its_run_and_how_the_start_stands() {
    let run = run_ref(7, T2);
    assert_child_bytes(
        &ChildFrame::HostSeat(HostSeatFrame {
            occupant: AttemptOccupant::Shared {
                dispatch: run.dispatch,
                task_id: run.task_id,
            },
            report: HostSeatReport::Starting,
        }),
        &framed(SHARED, b""),
    );
    assert_child_bytes(
        &ChildFrame::HostSeat(HostSeatFrame {
            occupant: AttemptOccupant::Isolated {
                task_id: run.task_id,
                claim_generation: 3,
            },
            report: HostSeatReport::Ready,
        }),
        &framed(ISOLATED, b""),
    );
}

#[test]
fn a_host_seat_frame_with_another_report_a_body_or_no_occupant_is_malformed() {
    let _report = malformed_child(&framed(&SHARED.replace("starting", "late"), b""));
    let _body = malformed_child(&framed(SHARED, b"x"));
    let _both = malformed_child(&framed(&ISOLATED.replace("null", "7"), b""));
    let _none = malformed_child(&framed(&SHARED.replace("7,", "null,"), b""));
}
