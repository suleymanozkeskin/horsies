//! The latch and the work count of the end path of a run: the work of Perennial
//! after the body returned.

use std::panic::RefUnwindSafe;
use std::sync::Arc;

use super::bounded_values::BoundedCount;
use super::run_work::{CancelCause, RunCancelSignal};

/// PostgreSQL cannot store a field of 1 GiB or more, so a larger input or
/// result could never be saved. This bound changes no outcome: it only fails
/// earlier.
pub const MAX_BODY_BYTES: u64 = (1 << 30) - 1;

/// The bound of the end-path work of a run, per byte of the largest body
/// plus one. An end path makes at most 6 passes over the text of its result
/// and each pass handles at most one byte and one value per byte, so the
/// count is at most 12 per byte; the factor 16 leaves room above that.
pub const END_WORK_PER_BYTE: u64 = 16;

/// The largest `work` of an `end_progress` frame:
/// [`END_WORK_PER_BYTE`] times one byte more than the largest body. A frame
/// above it is malformed.
pub const END_WORK_BOUND: u64 = END_WORK_PER_BYTE * (MAX_BODY_BYTES + 1);

/// The end-path work of a run since its body returned: the bytes and the
/// values that the passes of its end path handled, from 0 to
/// [`END_WORK_BOUND`].
pub type EndWork = BoundedCount<0, END_WORK_BOUND>;

/// The answer of the latch at the return of a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathEntry {
    /// The body returned first. The deadline no longer applies; a stop of
    /// the parent still does.
    Latched,
    /// The deadline, an operator cancel or a lost claim came first, with
    /// `cause`. Its frame is queued already. The end path does not run: no
    /// encode, no progress.
    AlreadyStopped { cause: CancelCause },
}

/// What one block of end-path work found when it added its work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndPathStep {
    /// No stop: the end path goes on.
    Continue,
    /// An operator cancel or a lost claim ended the end path, with `cause`.
    /// The caller writes no more and drops what it built.
    Stopped { cause: CancelCause },
}

/// Why a latch or a work step was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EndPathRefused {
    /// The caller is not the body of a run in a Rust child (its async body,
    /// or the thread of its blocking body), nor work that an async body
    /// started with `spawn_in_run`.
    #[error("the end path was entered outside the body of a task run in a child")]
    NotInARun,
}

/// The latch of a run that a seat of a thread holds: the seat decides between the
/// return of the body, the deadline and a stop.
///
/// It is [`RefUnwindSafe`] because the public latch handle of a run holds it: a
/// caller can keep that handle across `catch_unwind`.
pub(crate) trait SeatLatch: Send + Sync + RefUnwindSafe {
    /// The body returned: decides in one atomic step whether its return came
    /// before the deadline and before a stop. [`EndPathEntry::Latched`] begins the
    /// end path of the run; a later call gives it again and begins nothing.
    /// [`EndPathEntry::AlreadyStopped`] names what came first, and changes nothing.
    /// It does not wait: the thread of the body calls it.
    fn enter(&self) -> EndPathEntry;
}

/// The latch of the end path of a blocking body, read on its thread.
#[derive(Clone)]
pub(crate) enum BlockingLatch {
    /// A shared thread run: the latch of its seat decides.
    Gate(Arc<dyn SeatLatch>),
    /// A run with no gate (an isolated blocking run, a test run): its cancel
    /// signal decides.
    Signal,
}

impl BlockingLatch {
    /// The latch of the run whose cancel signal is `cancel`.
    pub(crate) fn enter(&self, cancel: &RunCancelSignal) -> EndPathEntry {
        match self {
            Self::Gate(seat) => seat.enter(),
            Self::Signal => cancel.enter_end_path(),
        }
    }
}
