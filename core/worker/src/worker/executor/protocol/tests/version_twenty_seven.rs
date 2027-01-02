//! The child frame that version 27 adds: `deadline_moved`.

use super::*;
use perennial_core_model::core::task::retry::MAX_TASK_TIMEOUT_MICROS;

const LEFT: u64 = 1_500_000;

fn meta(left: &str) -> String {
    format!(r#"{{"kind":"deadline_moved","dispatch":7,"task_id":"{T2}","left_micros":{left}}}"#)
}

#[test]
fn deadline_moved_names_the_run_and_the_time_that_is_left() {
    let frame = ChildFrame::DeadlineMoved(DeadlineMovedFrame {
        run: run_ref(7, T2),
        left: TimeLeftMicros::new(LEFT).expect("in bounds"),
    });
    let bytes = framed(&meta(&LEFT.to_string()), b"");
    assert_child_bytes(&frame, &bytes);
}

#[test]
fn deadline_moved_refuses_a_time_above_the_longest_timeout_and_a_body() {
    let over = framed(&meta(&(MAX_TASK_TIMEOUT_MICROS + 1).to_string()), b"");
    assert!(malformed_child(&over).to_string().contains("left_micros"));
    let _no_time = malformed_child(&framed(&meta("-1"), b""));
    let _with_body = malformed_child(&framed(&meta("1"), b"x"));
}
