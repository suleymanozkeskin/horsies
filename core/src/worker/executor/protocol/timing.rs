//! The times of the reports a shared async child or an isolated child sends
//! about the stop of a run. The child sends by them and the parent waits by
//! them (Python `core/worker/loop_watchdog.py`, `core/worker/task_loop.py`).

use std::time::Duration;

/// A loop that has not turned, or a runtime thread held in one poll, for
/// this long is blocked: the child reports it, and the parent kills the
/// child (Python `LOOP_BLOCK_LIMIT_MICROS`). A Rust child does not time the
/// poll in which a body's result is encoded: that work is horsies' own, and
/// runs under `block_in_place` (`in_end_path`).
pub const LOOP_BLOCK_LIMIT: Duration = Duration::from_millis(5_000);

/// After `second_cancel` or `leftover_cancel`, the wait before the stuck
/// report: two more cancel rounds 0.1 s apart and one interval (Python
/// `STUCK_REPORT_DELAY_S`, `EXTRA_CANCEL_ROUNDS`, `CANCEL_ROUND_INTERVAL_S`).
pub const STUCK_REPORT_DELAY: Duration = Duration::from_millis(300);

/// How long an isolated child waits for the work a body left before it
/// cancels it (Python `ISOLATED_LEFTOVER_GRACE_S`).
pub const ISOLATED_LEFTOVER_GRACE: Duration = Duration::from_secs(1);

/// The longest time between two `end_progress` frames of a run whose end path
/// works: a child sends one at most once per interval, and only with a larger
/// work count than the frame before. The parent also gives a hold for the
/// frames that a child writes behind a large result frame this long
/// (`RECEPTION_GAP` in the slots).
pub const END_PROGRESS_INTERVAL: Duration = Duration::from_secs(1);

/// The bound of the end-path work of a run, per byte of the largest body
/// plus one. An end path makes at most 6 passes over the text of its result
/// and each pass handles at most one byte and one value per byte, so the
/// count is at most 12 per byte; the factor 16 leaves room above that.
pub const END_WORK_PER_BYTE: u64 = 16;
