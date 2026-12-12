//! The task name ids that a worker skips in its claim statements for a bounded
//! span after claiming a task without a registered body.
//!
//! When a worker claims an attempt whose `task_name_id` has no body registered
//! on this worker, the worker releases the attempt unstarted with
//! `NO_BODY_RELEASE_DELAY_SECS` and records `task_name_id` here:
//! - Active skips are passed as `SkippedTaskNameIds` to `claim_attempts`
//!   (`NOT coalesce(e.task_name_id = ANY($skipped), false)`), capped at
//!   [`MAX_SKIPPED_TASK_NAME_IDS`].
//! - All task name ids observed without a body since worker start are tracked
//!   for `horsies_worker_states.tasks_without_body` (capped at
//!   `MONITORING_LIST_CAP`) alongside the uncapped total
//!   `tasks_without_body_count`.

use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use tokio::time::Instant;

use crate::broker::claims::{SkippedTaskNameIds, MAX_SKIPPED_TASK_NAME_IDS};
#[cfg(test)]
use crate::core::defaults::MONITORING_LIST_CAP;
use crate::core::defaults::REGISTRY_REFRESH_INTERVAL_SECS;

#[cfg(test)]
mod tests;

/// Default skip span before a worker retries claiming an unhosted `task_name_id`.
pub(crate) const SKIP_SPAN: Duration = Duration::from_secs(REGISTRY_REFRESH_INTERVAL_SECS * 3);

/// Summary of applying missing-body observations from one claim pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct LearnedCounts {
    /// Task name ids added or refreshed in the active skip set.
    pub(crate) skipped: usize,
    /// Task name ids explicitly cleared from the active skip set.
    pub(crate) ended: usize,
    /// Task name ids that could not enter the active skip set because it was at capacity.
    pub(crate) refused: usize,
}

#[cfg(test)]
/// Snapshot view of `tasks_without_body` for `horsies_worker_states`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct MissingBodySnapshot {
    /// Sorted list of task name ids capped at [`MONITORING_LIST_CAP`].
    pub(crate) ids: Vec<i32>,
    /// Uncapped total count of distinct task name ids observed without a body.
    pub(crate) total_count: usize,
}

/// Process-local skip list for task names lacking a registered body on this worker.
#[derive(Debug)]
pub(crate) struct LearnedSkips {
    span: Duration,
    until: HashMap<i32, Instant>,
    observed_without_body: BTreeSet<i32>,
}

impl Default for LearnedSkips {
    fn default() -> Self {
        Self::new()
    }
}

impl LearnedSkips {
    /// Empty skip list using the default [`SKIP_SPAN`].
    pub(crate) fn new() -> Self {
        Self::with_span(SKIP_SPAN)
    }

    /// Empty skip list using an explicit `span`.
    pub(crate) fn with_span(span: Duration) -> Self {
        Self {
            span,
            until: HashMap::new(),
            observed_without_body: BTreeSet::new(),
        }
    }

    /// Returns active skipped task name ids as of `now`, evicting expired entries.
    pub(crate) fn current(&mut self, now: Instant) -> SkippedTaskNameIds {
        self.forget_ended(now);
        SkippedTaskNameIds::from_ids(self.until.keys().copied()).unwrap_or_else(|err| {
            panic!("learned skip list exceeded {MAX_SKIPPED_TASK_NAME_IDS}: {err}")
        })
    }

    /// Records `task_name_ids` released due to missing local task bodies at `now`.
    pub(crate) fn learn_missing_bodies(
        &mut self,
        task_name_ids: &[i32],
        now: Instant,
    ) -> LearnedCounts {
        self.forget_ended(now);
        let mut counts = LearnedCounts::default();
        for &task_name_id in task_name_ids {
            self.observed_without_body.insert(task_name_id);
            let has_room = self.until.len() < MAX_SKIPPED_TASK_NAME_IDS;
            match (self.until.entry(task_name_id), has_room) {
                (Entry::Occupied(mut entry), _) => {
                    entry.insert(now + self.span);
                    counts.skipped += 1;
                }
                (Entry::Vacant(slot), true) => {
                    slot.insert(now + self.span);
                    counts.skipped += 1;
                }
                (Entry::Vacant(_), false) => {
                    counts.refused += 1;
                }
            }
        }
        counts
    }

    /// Clears `task_name_id` from the active skip list (for example after reload).
    pub(crate) fn clear(&mut self, task_name_id: i32) -> bool {
        self.until.remove(&task_name_id).is_some()
    }

    #[cfg(test)]
    /// Returns the capped list and uncapped count for `horsies_worker_states`.
    pub(crate) fn tasks_without_body_snapshot(&self) -> MissingBodySnapshot {
        let total_count = self.observed_without_body.len();
        let ids: Vec<i32> = self
            .observed_without_body
            .iter()
            .copied()
            .take(MONITORING_LIST_CAP)
            .collect();
        MissingBodySnapshot { ids, total_count }
    }

    fn forget_ended(&mut self, now: Instant) {
        self.until.retain(|_, end| *end > now);
    }
}
