//! The early coverage pass of a worker.
//!
//! A history leaf that is dropped outside the library makes the published
//! readers refuse with SQLSTATE `55H01`: every move to history (every
//! terminal write of every class) meets the duplicate guard, which probes
//! every leaf of the coverage horizon. The refusal ends at the next coverage
//! pass, which creates the leaf again or publishes the readers without it.
//! The periodic pass of the reaper runs once per
//! `partition_maintenance_interval_seconds` (60 s to 3600 s). The early pass
//! is the same pass, run sooner:
//!
//! - **Requests.** The outcome writer requests it for each end-write send
//!   that the database refused with `55H01` ([`EarlyCoverageWake::request`]),
//!   and the reaper pass that reads the published readers as not current
//!   requests it too.
//! - **Who runs it.** The reaper task of the worker: in its wait between two
//!   reaper passes, outside the reaper gate, and at the start of a reaper
//!   pass that read the readers as not current, before the recovery steps.
//!   One worker never runs two coverage passes at once. The per-leaf locks
//!   of the coverage pass serialize repairs with other workers.
//! - **The bound** ([`EarlyCoverageSpacing`]): at most one early pass per
//!   spacing. The first spacing is [`EARLY_COVERAGE_FIRST_SPACING`]. The
//!   spacing doubles, up to the maintenance interval, after a pass that did
//!   not end `Ensured`, and after a pass that a request follows within the
//!   spacing (the pass did not clear the cause). It goes back to the first
//!   spacing only after one full spacing with no request. A request inside
//!   the spacing makes the pass due at its end; it is not lost.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::futures::Notified;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::worker::end_write_span::END_SEND_LONGEST_WAIT;

/// The first spacing of the early pass: the longest wait between two sends
/// of a held end. A held end sends again at most once per this wait, so a
/// pass more often serves no send.
pub(crate) const EARLY_COVERAGE_FIRST_SPACING: Duration = END_SEND_LONGEST_WAIT;

/// The wake of the early coverage pass of one worker. The outcome writer
/// requests; the reaper task reads. One stored request stands for every
/// request since the last read.
#[derive(Clone, Debug, Default)]
pub(crate) struct EarlyCoverageWake(Arc<Notify>);

impl EarlyCoverageWake {
    /// A wake with no request.
    pub(crate) fn new() -> EarlyCoverageWake {
        EarlyCoverageWake::default()
    }

    /// Request an early pass. Never waits.
    pub(crate) fn request(&self) {
        self.0.notify_one();
    }

    /// Completes at once when a request is stored, else at the next request.
    /// Takes the request.
    pub(crate) fn requested(&self) -> Notified<'_> {
        self.0.notified()
    }
}

/// How a coverage pass ended, for the spacing of the next early pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CoveragePassVerdict {
    /// The pass ended `Ensured`: the leaves of its request conform and the
    /// readers are current.
    Ensured,
    /// The pass ended `Failed`, or had no outcome.
    NotEnsured,
}

/// When the next early pass is due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EarlyPassDue {
    /// No request since the last early pass.
    NotRequested,
    /// A request waits: the pass is due at this time (now or later).
    At(Instant),
}

/// The request of the next early pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassRequest {
    /// No request since the last early pass.
    Idle,
    /// The first request since the last early pass came at `since`.
    Waiting { since: Instant },
}

/// The last early pass of the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LastPass {
    /// No early pass yet.
    Never,
    /// The last early pass ended at `ended_at`. `grown` is whether the
    /// spacing doubled for it (a verdict other than `Ensured`, or a request
    /// within the spacing after it): the spacing doubles once per pass.
    Ended { ended_at: Instant, grown: bool },
}

/// The last request that the reaper read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LastRequest {
    Never,
    At(Instant),
}

/// The spacing of the early passes of one worker (module doc). Pure: every
/// method takes the instant from its caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EarlyCoverageSpacing {
    /// The longest spacing: `partition_maintenance_interval_seconds`, at
    /// least [`EARLY_COVERAGE_FIRST_SPACING`].
    longest: Duration,
    spacing: Duration,
    last_pass: LastPass,
    request: PassRequest,
    last_request: LastRequest,
}

impl EarlyCoverageSpacing {
    /// The spacing of a worker whose maintenance interval is `longest`: the
    /// first spacing, no pass and no request yet. Pure.
    pub(crate) fn new(longest: Duration) -> EarlyCoverageSpacing {
        EarlyCoverageSpacing {
            longest: longest.max(EARLY_COVERAGE_FIRST_SPACING),
            spacing: EARLY_COVERAGE_FIRST_SPACING,
            last_pass: LastPass::Never,
            request: PassRequest::Idle,
            last_request: LastRequest::Never,
        }
    }

    /// The spacing now.
    pub(crate) fn spacing(&self) -> Duration {
        self.spacing
    }

    /// A request read at `now`. Returns when the pass is due. Pure.
    ///
    /// - No request for one full spacing before `now`: the spacing goes back
    ///   to the first spacing.
    /// - The first request within the spacing after the last pass: the pass
    ///   did not clear the cause, so the spacing doubles (once per pass).
    pub(crate) fn request(&mut self, now: Instant) -> Instant {
        match self.last_request {
            LastRequest::At(at) if now.saturating_duration_since(at) >= self.spacing => {
                self.spacing = EARLY_COVERAGE_FIRST_SPACING;
            }
            LastRequest::At(_) | LastRequest::Never => {}
        }
        match self.last_pass {
            LastPass::Ended {
                ended_at,
                grown: false,
            } if now < ended_at + self.spacing => {
                self.grow();
                self.last_pass = LastPass::Ended {
                    ended_at,
                    grown: true,
                };
            }
            LastPass::Ended { .. } | LastPass::Never => {}
        }
        self.last_request = LastRequest::At(now);
        let since = match self.request {
            PassRequest::Idle => now,
            PassRequest::Waiting { since } => since,
        };
        self.request = PassRequest::Waiting { since };
        self.due_after(since)
    }

    /// When the next early pass is due. Pure.
    pub(crate) fn due(&self) -> EarlyPassDue {
        match self.request {
            PassRequest::Idle => EarlyPassDue::NotRequested,
            PassRequest::Waiting { since } => EarlyPassDue::At(self.due_after(since)),
        }
    }

    /// An early pass ended at `now` with `verdict`: the request is served,
    /// and a verdict other than `Ensured` doubles the spacing. Pure.
    pub(crate) fn pass_ended(&mut self, now: Instant, verdict: CoveragePassVerdict) {
        let grown = match verdict {
            CoveragePassVerdict::Ensured => false,
            CoveragePassVerdict::NotEnsured => {
                self.grow();
                true
            }
        };
        self.last_pass = LastPass::Ended {
            ended_at: now,
            grown,
        };
        self.request = PassRequest::Idle;
    }

    /// The due time of a request that waits since `since`: one spacing after
    /// the last pass, and not before the request. Pure.
    fn due_after(&self, since: Instant) -> Instant {
        match self.last_pass {
            LastPass::Never => since,
            LastPass::Ended { ended_at, .. } => since.max(ended_at + self.spacing),
        }
    }

    /// Double the spacing, at most [`EarlyCoverageSpacing::longest`].
    fn grow(&mut self) {
        self.spacing = self.spacing.saturating_mul(2).min(self.longest);
    }
}

#[cfg(test)]
mod tests;
