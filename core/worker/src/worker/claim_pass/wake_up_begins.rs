//! Concurrent begins of one wake-up claim pass.
//!
//! Each claimed wake-up that needs a database call (a begin, or the release of
//! an unserved version) runs in a `FuturesUnordered` on the caller's task, with
//! at most [`wake_up_begin_places`] open at once. Each begun wake-up goes to
//! the caller's receiver as soon as its own begin answers; no task is spawned
//! and nothing outlives the pass.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::vec::IntoIter;

use futures::stream::{FuturesUnordered, StreamExt};
use tokio_util::sync::CancellationToken;

use super::{
    prepared_wake_up_of, PreparedBegunWakeUp, RefusedStatement, RegisteredWorkflowVersions,
    WakeUpClaimPassOutcome,
};
use perennial_core_db::db::{CorePool, PoolSizing};
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest,
};
use perennial_core_model::core::config::child_sizing::FINALIZE_BATCH_FLUSHERS;
use perennial_core_model::core::crash_points::{crash_site, CrashPoint};
use perennial_core_store::broker::claims::{ClaimedWakeUp, ReplacedWakeUpRead};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    release_wake_up_unhosted, WakeUpReleaseOutcome,
};

/// How many wake-up begins of one claim turn may be open in the database at
/// once for `sizing`: the batch places of the pool without the connections of
/// the steady end-batch flushers, and at least one. Pure.
pub(crate) fn wake_up_begin_places(sizing: PoolSizing) -> usize {
    let places = sizing
        .batch_limit()
        .saturating_sub(FINALIZE_BATCH_FLUSHERS)
        .max(1);
    usize::try_from(places).unwrap_or(usize::MAX)
}

/// Which database call an open entry of the pass runs.
enum OpenAction {
    Begin,
    ReleaseUnserved,
}

/// The answer of one open database call of the pass.
enum OpenAnswer {
    Begin(Result<BeginWakeUpOutcome, BrokerError>),
    ReleaseUnserved(Result<WakeUpReleaseOutcome, BrokerError>),
}

/// One completed database call of the pass, with its claimed entry.
struct FinishedEntry {
    entry: ClaimedWakeUp,
    answer: OpenAnswer,
}

/// What the begins of one wake-up claim pass share.
pub(super) struct WakeUpBegins<'a> {
    pub pool: &'a CorePool,
    pub log: StatementLog,
    pub worker_id: i32,
    pub registered_versions: &'a RegisteredWorkflowVersions,
    pub crash_limit: Option<i16>,
    /// The probe of the replaced wake-ups of the claimed entries.
    pub replaced: &'a ReplacedWakeUpRead,
}

impl WakeUpBegins<'_> {
    /// Begins `claimed` in claim order, with at most [`wake_up_begin_places`]
    /// database calls open at once. Each begun wake-up goes to `on_begun` as
    /// soon as its own begin answers. Once `stop` is cancelled or a clearable
    /// failure occurs, no new call is sent and every open call is awaited.
    pub(super) async fn begin_all(
        &self,
        claimed: Vec<ClaimedWakeUp>,
        outcome: &mut WakeUpClaimPassOutcome,
        stop: &CancellationToken,
        mut on_begun: impl FnMut(PreparedBegunWakeUp),
    ) {
        let places = wake_up_begin_places(self.pool.sizing());
        let mut entries = claimed.into_iter();
        let mut unserved_seen: HashSet<i32> = HashSet::new();
        let mut open = FuturesUnordered::new();

        while open.len() < places {
            let Some((entry, action)) = self.next_open_call(&mut entries, outcome, stop) else {
                break;
            };
            open.push(self.run_one(entry, action));
        }
        while let Some(finished) = open.next().await {
            self.note_finished(finished, &mut unserved_seen, outcome, &mut on_begun);
            while open.len() < places {
                let Some((entry, action)) = self.next_open_call(&mut entries, outcome, stop) else {
                    break;
                };
                open.push(self.run_one(entry, action));
            }
        }
    }

    /// Pulls the next entry from `entries` that needs a database call.
    /// Fresh-process confirmations go straight into `outcome.confirmations`.
    /// Once `outcome.left_claimed()` is true, nothing more is pulled; when
    /// `stop` is cancelled, every remaining entry goes into `outcome.unbegun`.
    fn next_open_call(
        &self,
        entries: &mut IntoIter<ClaimedWakeUp>,
        outcome: &mut WakeUpClaimPassOutcome,
        stop: &CancellationToken,
    ) -> Option<(ClaimedWakeUp, OpenAction)> {
        if outcome.left_claimed() {
            return None;
        }
        let versions = self.registered_versions;
        loop {
            if stop.is_cancelled() {
                outcome.note_stopped();
                outcome.unbegun.extend(entries.by_ref());
                return None;
            }
            let entry = entries.next()?;
            let served = versions.is_empty() || versions.contains(entry.workflow_version_id);
            if served
                && self
                    .replaced
                    .needs_fresh_process_confirmation(entry.workflow_run_id)
            {
                self.log_broken_records(&entry);
                outcome.confirmations.push(entry);
                continue;
            }
            let action = match served {
                true => OpenAction::Begin,
                false => OpenAction::ReleaseUnserved,
            };
            return Some((entry, action));
        }
    }

    /// Runs the one database call of `entry` for `action`.
    async fn run_one(&self, entry: ClaimedWakeUp, action: OpenAction) -> FinishedEntry {
        let answer = match action {
            OpenAction::Begin => OpenAnswer::Begin(self.ask_to_begin(&entry).await),
            OpenAction::ReleaseUnserved => {
                OpenAnswer::ReleaseUnserved(self.release_unserved(&entry).await)
            }
        };
        FinishedEntry { entry, answer }
    }

    /// Sends the begin statement of `entry`.
    async fn ask_to_begin(&self, entry: &ClaimedWakeUp) -> Result<BeginWakeUpOutcome, BrokerError> {
        let versions = self.registered_versions;
        let served_ids = match versions.is_empty() {
            true => None,
            false => Some(versions.version_ids()),
        };
        begin_wake_up(
            self.pool,
            self.log,
            &BeginWakeUpRequest {
                workflow_run_id: entry.workflow_run_id,
                retention_class_id: entry.retention_class_id,
                worker_id: self.worker_id,
                claim_generation: entry.claim_generation,
                served_version_ids: served_ids,
                crash_limit: self.crash_limit,
            },
        )
        .await
    }

    /// Releases `entry` unhosted because this worker does not serve its version.
    async fn release_unserved(
        &self,
        entry: &ClaimedWakeUp,
    ) -> Result<WakeUpReleaseOutcome, BrokerError> {
        release_wake_up_unhosted(
            self.pool,
            self.log,
            entry.workflow_run_id,
            entry.retention_class_id,
            self.worker_id,
            entry.claim_generation,
            None,
            None,
        )
        .await
    }

    /// Notes the completed database call `finished` in `outcome`, handing a
    /// begun wake-up straight to `on_begun`.
    fn note_finished(
        &self,
        finished: FinishedEntry,
        unserved_seen: &mut HashSet<i32>,
        outcome: &mut WakeUpClaimPassOutcome,
        on_begun: &mut impl FnMut(PreparedBegunWakeUp),
    ) {
        let FinishedEntry { entry, answer } = finished;
        match answer {
            OpenAnswer::Begin(Ok(begin_res)) => {
                crash_site(CrashPoint::AfterWakeUpBeginCommit);
                self.note_begin(entry, begin_res, unserved_seen, outcome, on_begun);
            }
            OpenAnswer::Begin(Err(error)) if error.waited_in_the_server() => {
                outcome.behind_a_lock.push(entry);
            }
            OpenAnswer::Begin(Err(error)) => {
                self.note_begin_error(&entry, RefusedStatement::Begin, error, outcome);
            }
            OpenAnswer::ReleaseUnserved(Ok(_released)) => {
                if unserved_seen.insert(entry.workflow_version_id) {
                    outcome
                        .released_unserved_version_ids
                        .push(entry.workflow_version_id);
                }
                outcome.reconciled_without_dispatch += 1;
            }
            OpenAnswer::ReleaseUnserved(Err(error)) => {
                self.note_begin_error(&entry, RefusedStatement::Release, error, outcome);
            }
        }
    }

    /// Records a failed statement of `entry`: a permanent refusal goes into
    /// `outcome.refused`, and any clearable failure marks `outcome.end` failed
    /// so the worker stops sending new begins and reconciles the rest.
    fn note_begin_error(
        &self,
        entry: &ClaimedWakeUp,
        statement: RefusedStatement,
        error: BrokerError,
        outcome: &mut WakeUpClaimPassOutcome,
    ) {
        if let Err(error) = outcome.note_refused(entry, statement, error) {
            tracing::warn!(
                workflow_run_id = %entry.workflow_run_id,
                wake_up_generation = entry.claim_generation,
                %error,
                "a claimed wake-up did not begin ({error}); the worker runs the wake-ups \
                 that began, and reconciles the others"
            );
            outcome.note_failed(&error);
        }
    }

    /// Logs the breach of the stored wake-up records of `entry`, when the probe
    /// found one: the wake-up runs in a fresh process because they do not say
    /// whether it needs one.
    fn log_broken_records(&self, entry: &ClaimedWakeUp) {
        let Some(breach) = self.replaced.broken.get(&entry.workflow_run_id) else {
            return;
        };
        tracing::error!(
            workflow_run_id = %entry.workflow_run_id,
            wake_up_generation = entry.claim_generation,
            cause = %breach,
            "a claimed run has a broken wake-up record ({breach}); its next wake-up runs alone in \
             a fresh process",
        );
    }

    /// Notes the answer `begin_res` of the begin of `entry` in `outcome`,
    /// handing a begun wake-up straight to `on_begun`.
    fn note_begin(
        &self,
        entry: ClaimedWakeUp,
        begin_res: BeginWakeUpOutcome,
        unserved_seen: &mut HashSet<i32>,
        outcome: &mut WakeUpClaimPassOutcome,
        on_begun: &mut impl FnMut(PreparedBegunWakeUp),
    ) {
        match begin_res {
            BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => {
                outcome.begun_count += 1;
                on_begun(prepared_wake_up_of(entry, &begun));
            }
            BeginWakeUpOutcome::ReleasedToVersionRoute { target_version_id } => {
                let versions = self.registered_versions;
                let served = versions.is_empty() || versions.contains(target_version_id);
                if !served && unserved_seen.insert(target_version_id) {
                    outcome
                        .released_unserved_version_ids
                        .push(target_version_id);
                }
                outcome.reconciled_without_dispatch += 1;
            }
            BeginWakeUpOutcome::EndedOwedE2 { .. }
            | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
            | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
            | BeginWakeUpOutcome::LostClaim
            | BeginWakeUpOutcome::RunAbsent => {
                outcome.reconciled_without_dispatch += 1;
                outcome.settled_without_dispatch += 1;
            }
            // The begin gave the entry back, due at once.
            BeginWakeUpOutcome::Defect => outcome.reconciled_without_dispatch += 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::wake_up_begin_places;
    use perennial_core_db::db::{PoolSizing, Reserve};
    use perennial_core_model::core::config::child_sizing::WORKER_RESERVED_CONNECTIONS;

    #[test]
    fn begin_places_leave_the_worker_reserve_and_end_flushers_free_and_keep_at_least_one() {
        for (pool_size, expected) in [(20, 16), (10, 6), (6, 2), (5, 1), (4, 1), (3, 1)] {
            let sizing = PoolSizing::new(pool_size, Reserve::KeepFree(WORKER_RESERVED_CONNECTIONS))
                .expect("valid worker pool sizing");
            assert_eq!(
                wake_up_begin_places(sizing),
                expected,
                "worker pool of {pool_size} connections"
            );
        }
    }
}
