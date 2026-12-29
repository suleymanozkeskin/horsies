//! The times of the reports a shared async child or an isolated child sends
//! about the stop of a run. The child sends by them and the parent waits by
//! them (Python `core/worker/loop_watchdog.py`, `core/worker/task_loop.py`).

use std::time::Duration;

pub use crate::host::running_body::end_path::END_WORK_PER_BYTE;
pub use crate::host::running_body::host_seat::HOST_SEAT_START_BOUND;
pub use crate::host::running_body::reported_work::STUCK_REPORT_DELAY;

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

/// The longest time between two `end_progress` frames of a run whose end path
/// works: a child sends one at most once per interval, and only with a larger
/// work count than the frame before. The parent also gives a hold for the
/// frames that a child writes behind a large result frame this long
/// (`RECEPTION_GAP` in the slots).
pub const END_PROGRESS_INTERVAL: Duration = Duration::from_secs(1);
