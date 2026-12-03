//! The task names whose rows wait for a capable worker, as one worker saw
//! them, so that the worker warns once per name when the name starts to
//! wait.
//!
//! The return of unregistered claims sends a row back to wait for a capable
//! worker while no live worker can run it and its grace runs
//! (`AWAITING_CAPABLE_WORKER`). The claim pass answers its name with
//! [`NameAnswer::AwaitingCapableWorker`] and the wait of the row that waits
//! longest. A name that the list does not hold starts to wait: the worker
//! warns once, with the name, the queue and the grace left, and holds the
//! name until the grace of that row ends. A pass that answers the name
//! [`NameAnswer::RunsElsewhere`] (a capable worker came) or
//! [`NameAnswer::RunsNowhere`] (the grace passed) ends its wait, so the next
//! wait of the name warns again.
//!
//! The warning is per worker: each worker that claims a row of the name
//! warns once. A worker that skips the name ([`crate::worker::claim_skips`])
//! and so does not see the end of its wait holds the name until the end of
//! its grace.
//!
//! The list holds at most [`MAX_WAITING_TASK_NAMES`] names. A name that
//! finds the list full is not held: it warns at each pass that answers it.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio::time::Instant;

use crate::broker::claims::MAX_SKIPPED_TASK_NAMES;
use crate::core::config::recovery::NoCapableWorkerGraceMs;
use crate::worker::claim_pass::{NameAnswer, NameWait};

#[cfg(test)]
mod tests;

/// The most names that the list holds: as many as the skip list.
pub(crate) const MAX_WAITING_TASK_NAMES: usize = MAX_SKIPPED_TASK_NAMES;

/// The waiting task names of one worker, each with the end of its grace on
/// the monotonic clock. At most [`MAX_WAITING_TASK_NAMES`] names.
#[derive(Debug)]
pub(crate) struct NameWaits {
    grace: Duration,
    until: HashMap<String, Instant>,
}

/// A task name that started to wait for a capable worker in one pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WaitStarted {
    pub(crate) task_name: String,
    /// The queue of the row that waits longest.
    pub(crate) queue: String,
    /// The mark of that row (database time).
    pub(crate) since: DateTime<Utc>,
    /// The grace of that row that is left, by the worker clock: the grace
    /// minus the time since the mark, at least 0. A mark later than the
    /// worker clock counts as no time waited.
    pub(crate) grace_left: Duration,
}

/// What [`NameWaits::learn`] did with the answers of one pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WaitsLearned {
    /// The names that started to wait, in the order of the answers.
    pub(crate) started: Vec<WaitStarted>,
    /// Names of `started` that the full list could not hold: the next pass
    /// that answers them reports them again.
    pub(crate) not_held: usize,
}

impl NameWaits {
    /// A list with no name, for a worker with the grace `grace`.
    pub(crate) fn new(grace: NoCapableWorkerGraceMs) -> NameWaits {
        NameWaits {
            grace: Duration::from_millis(u64::from(grace.get())),
            until: HashMap::new(),
        }
    }

    /// Apply the answers of one pass at `now` (monotonic clock) and
    /// `now_utc` (worker clock). A wait of a name that the list does not
    /// hold starts: it is reported, and the name is held until `now` + its
    /// grace left. A wait of a held name is not reported. A name that runs
    /// elsewhere or nowhere leaves the list. Drops each name whose grace
    /// ended by `now` first.
    pub(crate) fn learn(
        &mut self,
        answers: &[(String, NameAnswer)],
        now: Instant,
        now_utc: DateTime<Utc>,
    ) -> WaitsLearned {
        self.until.retain(|_, end| *end > now);
        let mut learned = WaitsLearned {
            started: Vec::new(),
            not_held: 0,
        };
        for (name, answer) in answers {
            match answer {
                NameAnswer::AwaitingCapableWorker(wait) => match self.until.contains_key(name) {
                    true => {}
                    false => self.start(name, wait, now, now_utc, &mut learned),
                },
                NameAnswer::RunsElsewhere | NameAnswer::RunsNowhere => {
                    let _ended = self.until.remove(name);
                }
            }
        }
        learned
    }

    /// Report the wait `wait` of `name` in `learned`, and hold the name
    /// until the end of its grace when the list has room.
    fn start(
        &mut self,
        name: &str,
        wait: &NameWait,
        now: Instant,
        now_utc: DateTime<Utc>,
        learned: &mut WaitsLearned,
    ) {
        let waited = (now_utc - wait.since).to_std().unwrap_or(Duration::ZERO);
        let grace_left = self.grace.saturating_sub(waited);
        match self.until.len() < MAX_WAITING_TASK_NAMES {
            true => {
                let _previous = self.until.insert(name.to_owned(), now + grace_left);
            }
            false => learned.not_held += 1,
        }
        learned.started.push(WaitStarted {
            task_name: name.to_owned(),
            queue: wait.queue.clone(),
            since: wait.since,
            grace_left,
        });
    }
}

/// Log one warning per name that started to wait, and one warning when the
/// full list could not hold some of them.
pub(crate) fn log_waits_learned(learned: &WaitsLearned) {
    for started in &learned.started {
        tracing::warn!(
            task_name = %started.task_name,
            queue = %started.queue,
            awaiting_since = %started.since,
            grace_left_s = started.grace_left.as_secs(),
            "Rows of task {} on queue {} wait for a worker that can run them: no live worker \
             that is not draining registers the task, claims the queue and serves its class. \
             They go back to the queue until such a worker starts, for the \
             no_capable_worker_grace_ms of the worker that returns them; {} s of that grace \
             are left for the row that waits longest (waiting since {}). After the grace, each \
             row runs on the worker that claims it and fails with WORKER_RESOLUTION_ERROR. \
             This worker warns once per wait of the task",
            started.task_name,
            started.queue,
            started.grace_left.as_secs(),
            started.since,
        );
    }
    if learned.not_held > 0 {
        tracing::warn!(
            not_held = learned.not_held,
            "the list of waiting task names holds {MAX_WAITING_TASK_NAMES} names; {} more names \
             warn at each claim pass that returns their rows",
            learned.not_held,
        );
    }
}
