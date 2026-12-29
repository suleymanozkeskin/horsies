//! The times of the reports a shared async child or an isolated child sends
//! about the stop of a run. The child sends by them and the parent waits by
//! them (Python `core/worker/loop_watchdog.py`, `core/worker/task_loop.py`).

use std::time::Duration;

/// A loop that has not turned, or a runtime thread held in one poll, for
/// this long is blocked: the child reports it, and the parent kills the
/// child (Python `LOOP_BLOCK_LIMIT_MICROS`). A Rust child does not time the
/// poll in which a body's result is encoded: that work is Perennial's own, and
/// runs under `block_in_place` (`in_end_path`).
pub const LOOP_BLOCK_LIMIT: Duration = Duration::from_millis(5_000);

/// A thread or a slot that looks at the clock at least once per second, and
/// finds that this much time passed since its last look, was in a process that
/// stood still: its container or its host was paused, or it got no processor.
/// The code of the process did not run in that time, and the child or the
/// parent on the other end of the socket stood still with it, so neither side
/// counts the time against the other. Engine tuning, half of
/// [`LOOP_BLOCK_LIMIT`]: a shorter stop adds too little to the block of a
/// loop that turns to reach the limit. With a smaller value, a thread that a
/// busy machine wakes late starts a block again more often. A loop that is
/// blocked is reported in each case, at most one limit later.
pub const STOOD_STILL_AFTER: Duration = Duration::from_millis(2_500);

const _: () = assert!(
    STOOD_STILL_AFTER.as_millis() * 2 == LOOP_BLOCK_LIMIT.as_millis(),
    "a stop below half the limit cannot make a loop that turns pass the limit",
);

/// After `second_cancel` or `leftover_cancel`, the wait before the stuck
/// report: two more cancel rounds 0.1 s apart and one interval (Python
/// `STUCK_REPORT_DELAY_S`, `EXTRA_CANCEL_ROUNDS`, `CANCEL_ROUND_INTERVAL_S`).
pub const STUCK_REPORT_DELAY: Duration = Duration::from_millis(300);

/// The longest time between two `end_progress` frames of a run whose end path
/// works: a child sends one at most once per interval, and only with a larger
/// work count than the frame before. The parent also gives a hold for the
/// frames that a child writes behind a large result frame this long
/// (`RECEPTION_GAP` in the slots).
pub const END_PROGRESS_INTERVAL: Duration = Duration::from_secs(1);

/// The longest start of a seat of the host (`host_seat`). The child ends the
/// attempt of a run whose seat needs longer with
/// `ATTEMPT_LOST_SEAT_START_TIMED_OUT`; the attempt is not blamed. The parent
/// waits this long and one margin for the word of the child. Engine tuning:
/// far below the time that a worker gives a child to report ready
/// (`CHILD_READY_TIMEOUT`), which loads the same program.
pub const HOST_SEAT_START_BOUND: Duration = Duration::from_secs(30);

/// The bound of the end-path work of a run, per byte of the largest body
/// plus one. An end path makes at most 6 passes over the text of its result
/// and each pass handles at most one byte and one value per byte, so the
/// count is at most 12 per byte; the factor 16 leaves room above that.
pub const END_WORK_PER_BYTE: u64 = 16;
