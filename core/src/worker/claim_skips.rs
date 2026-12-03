//! The task names that a worker leaves out of its claims for a bounded span.
//!
//! A claim selects rows by queue and class, not by task name, so a worker
//! can claim a row of a name that it does not register. The return of
//! unregistered claims sends such a row back to the queue while another
//! worker can run it (`RELEASED`), or while no worker can run it and its
//! grace runs (`AWAITING_CAPABLE_WORKER`). The worker then skips that name in
//! its next claims for [`SKIP_SPAN`] (`p_skip_task_names` of `horsies_claim`):
//! the rows of the name are left to the workers that can run them, and this
//! worker spends no claim or return on them in that span. After the span it
//! claims the name again, so a name whose last capable worker left fails its
//! rows at most one span after their grace, as before (`NO_CAPABLE_WORKER`,
//! then `WORKER_RESOLUTION_ERROR`).
//!
//! The list holds at most [`MAX_SKIPPED_TASK_NAMES`] names. A name that
//! finds the list full is not skipped: its rows are claimed and returned as
//! before the list existed.

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::time::Duration;

use tokio::time::Instant;

use crate::broker::claims::{SkippedTaskNames, MAX_SKIPPED_TASK_NAMES};
use crate::worker::claim_pass::NameAnswer;

#[cfg(test)]
mod tests;

/// How long a worker skips a task name after the return of a row of that
/// name to another worker. Each incapable worker claims and returns the rows
/// of the name at most once per span, so the workers that can run them get
/// them with no race against the incapable ones. A name whose last capable
/// worker stopped fails its rows at most this span after the stop.
pub(crate) const SKIP_SPAN: Duration = Duration::from_secs(30);

/// The skipped task names of one worker, each with the end of its span. At
/// most [`MAX_SKIPPED_TASK_NAMES`] names.
#[derive(Debug, Default)]
pub(crate) struct LearnedSkips {
    until: HashMap<String, Instant>,
}

/// What [`LearnedSkips::learn`] did with the answers of one pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LearnedCounts {
    /// Names whose span started or started again.
    pub(crate) skipped: usize,
    /// Names whose skip ended because no worker can run their rows.
    pub(crate) ended: usize,
    /// Names that the full list could not take: they are not skipped.
    pub(crate) refused: usize,
}

impl LearnedSkips {
    /// A list with no name.
    pub(crate) fn new() -> LearnedSkips {
        LearnedSkips::default()
    }

    /// The names to skip in a claim pass that starts at `now`. Drops each
    /// name whose span ended by `now`.
    ///
    /// Panics: the list holds more names than one pass skips, a defect of
    /// [`LearnedSkips::learn`], which never adds a name past the bound.
    pub(crate) fn current(&mut self, now: Instant) -> SkippedTaskNames {
        self.forget_ended(now);
        SkippedTaskNames::of_names(self.until.keys().cloned()).unwrap_or_else(|too_many| {
            panic!("the learned skip list holds at most {MAX_SKIPPED_TASK_NAMES} names: {too_many}")
        })
    }

    /// Apply the answers of one pass at `now`: a name that runs elsewhere, or
    /// whose rows wait for a capable worker, is skipped until `now` +
    /// [`SKIP_SPAN`] (a name already skipped starts its span again); a name
    /// that runs nowhere is not skipped any more. A new
    /// name that finds [`MAX_SKIPPED_TASK_NAMES`] names in the list is
    /// refused and counted.
    pub(crate) fn learn(
        &mut self,
        answers: &[(String, NameAnswer)],
        now: Instant,
    ) -> LearnedCounts {
        self.forget_ended(now);
        let mut counts = LearnedCounts {
            skipped: 0,
            ended: 0,
            refused: 0,
        };
        for (name, answer) in answers {
            match answer {
                NameAnswer::RunsElsewhere | NameAnswer::AwaitingCapableWorker(_) => {
                    let room = self.until.len() < MAX_SKIPPED_TASK_NAMES;
                    match (self.until.entry(name.clone()), room) {
                        (Entry::Occupied(mut skipped), _) => {
                            skipped.insert(now + SKIP_SPAN);
                            counts.skipped += 1;
                        }
                        (Entry::Vacant(free), true) => {
                            free.insert(now + SKIP_SPAN);
                            counts.skipped += 1;
                        }
                        (Entry::Vacant(_), false) => counts.refused += 1,
                    }
                }
                NameAnswer::RunsNowhere => {
                    counts.ended += usize::from(self.until.remove(name).is_some());
                }
            }
        }
        counts
    }

    /// Drop each name whose span ended by `now`.
    fn forget_ended(&mut self, now: Instant) {
        self.until.retain(|_, end| *end > now);
    }
}
