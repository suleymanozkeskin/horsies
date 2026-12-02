//! The line watch of a running worker: each probe of the liveness lock
//! reads the stored release line (`horsies_release_line_stage()`, which
//! reads no `pg_locks`), and so does each take that the line refuses.
//!
//! - An advance requested from the worker's line: the worker stops claiming
//!   at once (the watch asks for the stop of the worker), runs its normal
//!   stop, deletes its own liveness row while it still holds the lock,
//!   releases the lock, and its run completes superseded: the client exits
//!   with [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`] after its log flush.
//!   A withdraw of the request during the drain does not undo the stop.
//! - The database moved past the worker's line while it ran (an advance
//!   from its line migrating, a settled line above it, or an advance from a
//!   line above it): the worker missed the request, for example after a lost
//!   session. Its writes would meet a schema in change, so it fails closed
//!   as at a lost beat: the watchdog kills every child that holds a task and
//!   ends the process with [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`], with no
//!   drain.
//! - The database at no settled line, or at a line below the worker's: the
//!   line moved back (a restore of a backup taken before an advance, or a
//!   hand edit of the line row). The worker of line `X` must not write into
//!   a database of another line: it stops claiming at once (the watch asks
//!   for the stop of the worker), runs its normal stop (no migration runs,
//!   so its held ends are safe to write), keeps its liveness row for the
//!   sweep, and ends with the refusal of that line, as its start would be
//!   refused. A request of its own line after that does not change the end.

use std::cmp::Ordering;
use std::sync::{Arc, Mutex, PoisonError};

use tokio_util::sync::CancellationToken;

use crate::broker::release_line::{LineStage, ReleaseLine};

/// Exit code of a worker process whose release line an advance superseded:
/// "superseded; restart with backoff". A build of the newer line replaces
/// it; a restart of the same build is refused while the advance runs, and
/// starts again once the request is withdrawn. The
/// CLI of each client exits with it for a `Superseded` run end and for the
/// boot causes `RELEASE_LINE_NEWER` and `RELEASE_LINE_SUPERSEDED`; the
/// watchdog of the liveness lock ends the process with it when the database
/// moved past the worker's line while it ran. No child uses it.
pub const RELEASE_LINE_SUPERSEDED_EXIT_CODE: i32 = 82;

/// What one read of the stored line means for a worker of line `own`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineWatch {
    /// Settled at the worker's line.
    AtOwnLine,
    /// An advance from the worker's line to `to` is requested.
    AdvanceRequested { to: ReleaseLine },
    /// The database moved past the worker's line.
    AdvancedWhileRunning { stored: LineStage },
    /// The database is at no settled line or at a line below the worker's.
    NotAdmitted { stored: LineStage },
}

/// The meaning of `stage` for a worker of line `own`. Pure.
pub(crate) fn line_watch(stage: LineStage, own: ReleaseLine) -> LineWatch {
    match stage {
        LineStage::NotSettled => LineWatch::NotAdmitted { stored: stage },
        LineStage::Settled { line } => match line.cmp(&own) {
            Ordering::Equal => LineWatch::AtOwnLine,
            Ordering::Greater => LineWatch::AdvancedWhileRunning { stored: stage },
            Ordering::Less => LineWatch::NotAdmitted { stored: stage },
        },
        LineStage::AdvanceRequested { from, to } => match from.cmp(&own) {
            Ordering::Equal => LineWatch::AdvanceRequested { to },
            Ordering::Greater => LineWatch::AdvancedWhileRunning { stored: stage },
            Ordering::Less => LineWatch::NotAdmitted { stored: stage },
        },
        LineStage::Migrating { from, .. } => match from.cmp(&own) {
            Ordering::Equal | Ordering::Greater => {
                LineWatch::AdvancedWhileRunning { stored: stage }
            }
            Ordering::Less => LineWatch::NotAdmitted { stored: stage },
        },
    }
}

/// What the line watch of a worker has seen. It moves only forward:
/// `AtOwnLine` to `Draining` or `NotAdmitted` (the first of the two that a
/// read finds), then to `AdvancedWhileRunning`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LineSeen {
    /// No read found an advance away from the worker's line, nor a line that
    /// does not admit it.
    AtOwnLine,
    /// An advance from the worker's line to `to` was requested: the worker
    /// drains, ends its liveness row and exits with
    /// [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`].
    Draining { to: ReleaseLine },
    /// A read found `stored`, a database at no settled line or at a line
    /// below the worker's: the worker drains, keeps its liveness row and
    /// ends with the refusal of that line.
    NotAdmitted { stored: LineStage },
    /// The database moved past the worker's line: the watchdog fails closed
    /// with [`RELEASE_LINE_SUPERSEDED_EXIT_CODE`].
    AdvancedWhileRunning { stored: LineStage },
}

/// The state after `seen` read `watch`. Pure.
fn seen_after(seen: LineSeen, watch: LineWatch) -> LineSeen {
    match (seen, watch) {
        (LineSeen::AdvancedWhileRunning { .. }, _) => seen,
        (_, LineWatch::AdvancedWhileRunning { stored }) => {
            LineSeen::AdvancedWhileRunning { stored }
        }
        (LineSeen::AtOwnLine, LineWatch::AdvanceRequested { to }) => LineSeen::Draining { to },
        (LineSeen::AtOwnLine, LineWatch::NotAdmitted { stored }) => {
            LineSeen::NotAdmitted { stored }
        }
        (
            LineSeen::Draining { .. } | LineSeen::NotAdmitted { .. },
            LineWatch::AdvanceRequested { .. } | LineWatch::NotAdmitted { .. },
        )
        | (_, LineWatch::AtOwnLine) => seen,
    }
}

/// The line watch of one worker: what it has seen, and the stop of the
/// worker that a request starts. Clones share one state.
#[derive(Clone)]
pub(crate) struct LineWatcher {
    own: ReleaseLine,
    state: Arc<Mutex<LineSeen>>,
    /// The stop of the worker: the request of an advance asks for it.
    stop: CancellationToken,
}

impl LineWatcher {
    /// The watch of a worker of line `own`, whose stop is `stop`.
    pub(crate) fn new(own: ReleaseLine, stop: CancellationToken) -> Self {
        Self {
            own,
            state: Arc::new(Mutex::new(LineSeen::AtOwnLine)),
            stop,
        }
    }

    /// What the watch has seen.
    pub(crate) fn seen(&self) -> LineSeen {
        *self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Note one read of the stored stage. The first read that finds a
    /// request of an advance from the worker's line, or a line that does not
    /// admit it, asks for the stop of the worker; each change is logged.
    pub(crate) fn note(&self, stage: LineStage) {
        let watch = line_watch(stage, self.own);
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let before = *state;
        let after = seen_after(before, watch);
        *state = after;
        drop(state);
        match (before, after) {
            (LineSeen::AtOwnLine, LineSeen::Draining { to }) => {
                tracing::warn!(
                    release_line = %self.own,
                    target_line = %to,
                    "an advance of release line {} to {to} is requested: the worker stops \
                     claiming, drains, and exits with {RELEASE_LINE_SUPERSEDED_EXIT_CODE}",
                    self.own,
                );
                self.stop.cancel();
            }
            (LineSeen::AtOwnLine, LineSeen::NotAdmitted { stored }) => {
                tracing::error!(
                    release_line = %self.own,
                    stored = %stored,
                    "the stored release line does not admit this worker's line {}: {stored}; the \
                     line moved back while the worker ran; the worker stops claiming, drains, \
                     and ends with the refusal of that line",
                    self.own,
                );
                self.stop.cancel();
            }
            (
                LineSeen::AtOwnLine | LineSeen::Draining { .. } | LineSeen::NotAdmitted { .. },
                LineSeen::AdvancedWhileRunning { stored },
            ) => {
                tracing::error!(
                    release_line = %self.own,
                    stored = %stored,
                    "the database moved past this worker's release line {} while it ran: \
                     {stored}; the worker missed the advance request; it fails closed",
                    self.own,
                );
            }
            (_, LineSeen::AtOwnLine | LineSeen::Draining { .. } | LineSeen::NotAdmitted { .. })
            | (LineSeen::AdvancedWhileRunning { .. }, LineSeen::AdvancedWhileRunning { .. }) => {}
        }
    }
}

#[cfg(test)]
mod tests;
