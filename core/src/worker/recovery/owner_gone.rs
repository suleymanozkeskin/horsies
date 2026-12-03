//! The owner-gone step of the reaper: the liveness read of each pass, the
//! memory of when and at which generation each worker was first read
//! without its liveness lock, and the recovery of the RUNNING and CLAIMED
//! rows of a worker judged gone.
//!
//! - Each pass reads the owners of CLAIMED and RUNNING rows whose liveness
//!   lock no session holds, each with the generation of its latest
//!   acquisition and the regain bound that acquisition recorded
//!   (`horsies_unheld_worker_owners`). The read takes no lock.
//! - A worker writes a new generation and its regain bound at each
//!   acquisition of its lock, and counts the acquisition only after that
//!   write committed. Two reads that return an owner at one generation judge
//!   it when the later one starts at least the owner's gone span after the
//!   end of the earlier one, and no read of this reaper between them found
//!   its lock held or returned another generation. The gone span is the
//!   owner's recorded regain bound plus the margin
//!   ([`owner_gone_span`], [`crate::worker::liveness::OWNER_GONE_MARGIN`]).
//!   A read of the
//!   generations after the later read (`horsies_worker_liveness_generations`)
//!   must still find that generation: a read takes the generation from its
//!   snapshot, which comes before its read of the lock table.
//! - Such an owner is gone. A live worker takes its lock again within its
//!   own regain bound, or it fails closed before the margin ends, so one
//!   loss of a live worker cannot span the two reads: the first read comes
//!   after the loss, and the loss comes after the last confirmation that
//!   the worker's bound counts from. Each regain between them commits a new
//!   generation, so two losses with a regain between them do not count as
//!   one loss. An owner with no recorded generation is never judged.
//! - A row with a generation and no recorded bound was written by a build
//!   before migration 1012. Every such build fails closed at its compiled
//!   regain bound of 60 s ([`UNRECORDED_REGAIN_BOUND`]), so its owner is
//!   judged by that bound plus the margin.
//! - With stale running recovery on, each RUNNING row of a gone owner goes
//!   through `horsies_finish_stale_attempt` with the evidence `OWNER_GONE`;
//!   with the stale claim requeue on, its CLAIMED rows go through
//!   `horsies_requeue_stale_claims` with the same evidence. Each statement
//!   judges again under the row lock that the row still belongs to the
//!   owner: at the claim generation that the scan read (RUNNING), or claimed
//!   before the owner was first read unheld (CLAIMED).
//! - The memory belongs to one reaper loop, in its process.
//! - At each retention sweep the reaper deletes the liveness rows of ended
//!   workers ([`forget_ended_workers`]). A deleted row judges no owner gone.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};

use super::fence::{Fenced, PassFence, PassUnit, Unfenced};
use super::{after_stale_attempt, candidate_log, stale_retry, StaleRecovery};
use crate::broker::core_rows::StatementLog;
use crate::broker::stale_recovery::{
    finish_stale_attempt, forget_ended_worker_liveness, read_liveness_generations,
    read_unheld_owners, requeue_gone_owner_pass, scan_gone_owner_running, FinishStaleAttempt,
    GoneOwner, GoneOwnerCandidate, LivenessGeneration, OwnerAcquisition, OwnerClaim,
    OwnerGeneration, OwnerListReach, OwnerRegainBound, RecoveredTask, RecoveryBatch,
    StaleClaimsRequeuePass, StaleEvidence, UnheldOwnerRead,
    STALE_CLAIMED_REQUEUE_MAX_BATCHES_PER_PASS, STALE_RUNNING_SCAN_BATCH, UNHELD_OWNER_BATCH,
};
use crate::broker::BrokerError;
use crate::core::codec::task_result_to_json_string;
use crate::core::config::recovery::RecoveryConfig;
use crate::core::python_text::python_isoformat_utc;
use crate::core::{OperationalCode, TaskError, TaskErrorKind, TaskResult};
use crate::db::CorePool;
use crate::log_targets::STALE_RUNNING_PASS;
use crate::telemetry::labels::RecoveryAction;
use crate::telemetry::worker::WorkerTelemetry;

/// Liveness rows that one sweep of [`forget_ended_workers`] deletes at most.
const LIVENESS_FORGET_BATCH: RecoveryBatch = match RecoveryBatch::new(1_000) {
    Some(batch) => batch,
    None => panic!("1000 rows is a recovery batch"),
};

/// The regain bound of an owner whose liveness row records none: a row
/// written by a build before migration 1012. Each such build (0.8.0 to
/// 0.8.2) fails closed at this compiled bound, for every worker. A build of
/// this release line records its own bound at each take.
pub(crate) const UNRECORDED_REGAIN_BOUND: Duration = Duration::from_secs(60);

/// The least time between the end of the first read and the start of the
/// read that judge an owner gone: the owner's recorded regain bound, or
/// [`UNRECORDED_REGAIN_BOUND`] for a row that records none, plus `margin`.
/// Pure.
pub(crate) fn owner_gone_span(regain_bound: OwnerRegainBound, margin: Duration) -> Duration {
    let bound = match regain_bound {
        OwnerRegainBound::Recorded(bound) => bound,
        OwnerRegainBound::NotRecorded => UNRECORDED_REGAIN_BOUND,
    };
    bound.saturating_add(margin)
}

/// Owners whose first unheld read one reaper keeps at most. A read that
/// would pass it clears the memory first: a judgement then only comes later,
/// never earlier.
const MAX_REMEMBERED_OWNERS: usize = 10_000;

/// The first read of a run of reads that found an owner's lock free at one
/// generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FirstUnheldRead {
    /// The end of the read: the latest instant at which it can have found
    /// the lock free.
    ended: Instant,
    /// The database time of the read. Only rows that the owner claimed
    /// before it are recovered by the owner's evidence.
    read_at: DateTime<Utc>,
    /// The owner's acquisition at the read: its generation and the regain
    /// bound it recorded. Every read of the run returned the owner at this
    /// acquisition.
    acquisition: OwnerAcquisition,
}

/// An owner that two reads at least its gone span apart found unheld at
/// one generation. It is gone when a read of the generations after the later
/// read still finds that generation ([`UnheldOwners::confirm`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct JudgedOwner {
    pub(crate) worker_id: String,
    pub(crate) generation: LivenessGeneration,
    /// The database time of the first read of the run.
    pub(crate) unheld_since: DateTime<Utc>,
}

/// When this reaper first read each owner's liveness lock free, in the run
/// of its reads that found it free at one generation.
#[derive(Debug, Default)]
pub(crate) struct UnheldOwners {
    first_read: BTreeMap<String, FirstUnheldRead>,
}

impl UnheldOwners {
    /// Record one liveness read that started at `started` and ended at
    /// `ended`, and return the owners it judges: each owner of the read at a
    /// recorded generation whose run at that generation began with a read
    /// that ended at least its gone span before `started`. The gone span is
    /// [`owner_gone_span`] of the regain bound that the owner's acquisition
    /// recorded and `margin`.
    ///
    /// An owner that the read covered and did not return was held at the
    /// read (or owns no row any more): its run ends. A cut read covers the
    /// owners up to its last one, in worker id order (byte order, as the
    /// read's C collation), so the run of an owner past the cut goes on. An
    /// owner returned at another acquisition (another generation, or another
    /// recorded bound) took its lock again since the first read of its run:
    /// a new run starts at this read. An owner returned with no recorded
    /// generation has no run.
    pub(crate) fn record(
        &mut self,
        read: &UnheldOwnerRead,
        started: Instant,
        ended: Instant,
        margin: Duration,
    ) -> Vec<JudgedOwner> {
        let returned: BTreeMap<&str, OwnerGeneration> = read
            .owners
            .iter()
            .map(|owner| (owner.worker_id.as_str(), owner.generation))
            .collect();
        let covered_through: Option<&str> = match read.reach {
            OwnerListReach::Complete => None,
            OwnerListReach::Cut => read.owners.last().map(|owner| owner.worker_id.as_str()),
        };
        self.first_read
            .retain(|worker_id, first| match returned.get(worker_id.as_str()) {
                Some(OwnerGeneration::Recorded(acquisition)) => *acquisition == first.acquisition,
                Some(OwnerGeneration::NotRecorded) => false,
                None => covered_through.is_some_and(|last| worker_id.as_str() > last),
            });
        if self.first_read.len().saturating_add(read.owners.len()) > MAX_REMEMBERED_OWNERS {
            self.first_read.clear();
        }
        let mut judged = Vec::new();
        for owner in &read.owners {
            let acquisition = match owner.generation {
                OwnerGeneration::Recorded(acquisition) => acquisition,
                OwnerGeneration::NotRecorded => continue,
            };
            let first =
                *self
                    .first_read
                    .entry(owner.worker_id.clone())
                    .or_insert(FirstUnheldRead {
                        ended,
                        read_at: owner.read_at,
                        acquisition,
                    });
            let span = owner_gone_span(first.acquisition.regain_bound, margin);
            if started.saturating_duration_since(first.ended) >= span {
                judged.push(JudgedOwner {
                    worker_id: owner.worker_id.clone(),
                    generation: first.acquisition.generation,
                    unheld_since: first.read_at,
                });
            }
        }
        judged
    }

    /// The judged owners that are gone: each one whose generation in
    /// `current`, read after the read that judged it, is still its judged
    /// generation. The run of every other judged owner ends: it took its
    /// lock again, or its liveness row was deleted, after that read.
    pub(crate) fn confirm(
        &mut self,
        judged: Vec<JudgedOwner>,
        current: &BTreeMap<String, LivenessGeneration>,
    ) -> Vec<GoneOwner> {
        let mut gone = Vec::with_capacity(judged.len());
        for owner in judged {
            match current.get(&owner.worker_id) {
                Some(generation) if *generation == owner.generation => gone.push(GoneOwner {
                    worker_id: owner.worker_id,
                    generation: owner.generation,
                    unheld_since: owner.unheld_since,
                }),
                Some(_) | None => {
                    let _ended: Option<FirstUnheldRead> = self.first_read.remove(&owner.worker_id);
                }
            }
        }
        gone
    }

    /// The owners whose run of unheld reads goes on, for tests.
    #[cfg(test)]
    pub(crate) fn remembered(&self) -> Vec<String> {
        self.first_read.keys().cloned().collect()
    }
}

/// What one owner-gone step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OwnerGoneStep {
    /// Owners that the step judged gone.
    pub(crate) gone_owners: u64,
    /// RUNNING rows of gone owners whose crash retry or failure committed.
    pub(crate) running_recovered: u64,
    /// CLAIMED rows of gone owners that went back to PENDING.
    pub(crate) claims_requeued: u64,
}

/// One owner-gone step on `pool`: the liveness read, the judgement of
/// `memory` with each owner's recorded regain bound plus `margin`
/// ([`UnheldOwners::record`]; the reaper passes
/// [`crate::worker::liveness::OWNER_GONE_MARGIN`]), the read of the
/// generations of the judged owners (only when the read judged one), then
/// for each gone owner the recovery
/// of its RUNNING rows (with `fail_stale_running`) and of its CLAIMED
/// rows (with `requeue_stale_claimed`). Each statement runs alone on
/// `pool` as reserved work and commits alone. A recovery statement that
/// fails is logged, and the step goes on with the next one. Each row whose
/// recovery committed is told to `telemetry` (`RunningRetried`,
/// `RunningFailed`, `ClaimRequeued`).
///
/// Errors: the [`BrokerError`] of the liveness read (the memory is
/// unchanged) or of the read of the generations (the memory holds the
/// liveness read; the next pass judges again). Nothing was written.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn owner_gone_step(
    pool: &CorePool,
    log: StatementLog,
    config: &RecoveryConfig,
    memory: &mut UnheldOwners,
    margin: Duration,
    telemetry: &WorkerTelemetry,
) -> Result<OwnerGoneStep, BrokerError> {
    owner_gone_step_under(pool, log, config, memory, margin, telemetry, &Unfenced)
        .await
        .map(Fenced::ran)
}

/// [`owner_gone_step`] under `fence`: each read, each scan, each candidate,
/// each wake and each requeue batch is admitted as a unit of the worker
/// parent. A refused unit stops the step; the units before it keep their
/// effects, and the memory holds the liveness read.
///
/// Errors: as [`owner_gone_step`].
pub(crate) async fn owner_gone_step_under<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    config: &RecoveryConfig,
    memory: &mut UnheldOwners,
    margin: Duration,
    telemetry: &WorkerTelemetry,
    fence: &F,
) -> Result<Fenced<OwnerGoneStep, F::Refusal>, BrokerError> {
    let gone = match judge_gone_owners(pool, log, memory, margin, fence).await? {
        Fenced::Ran(gone) => gone,
        Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
    };
    let mut step = OwnerGoneStep {
        gone_owners: u64::try_from(gone.len()).unwrap_or(u64::MAX),
        running_recovered: 0,
        claims_requeued: 0,
    };
    for owner in &gone {
        match recover_gone_owner(pool, log, config, owner, telemetry, fence).await {
            Fenced::Ran((running, claims)) => {
                step.running_recovered += running;
                step.claims_requeued += claims;
            }
            Fenced::Stopped(refusal) => return Ok(Fenced::Stopped(refusal)),
        }
    }
    Ok(Fenced::Ran(step))
}

/// The liveness read and, when it judged an owner, the read of the
/// generations: the owners that `memory` confirms gone. Each read is a unit
/// that `fence` admits.
///
/// Errors: as [`owner_gone_step`].
async fn judge_gone_owners<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    memory: &mut UnheldOwners,
    margin: Duration,
    fence: &F,
) -> Result<Fenced<Vec<GoneOwner>, F::Refusal>, BrokerError> {
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Ok(Fenced::Stopped(refusal));
    }
    let started = Instant::now();
    let read = read_unheld_owners(pool, log, UNHELD_OWNER_BATCH).await?;
    let ended = Instant::now();
    let judged = memory.record(&read, started, ended, margin);
    match judged.is_empty() {
        true => Ok(Fenced::Ran(Vec::new())),
        false => {
            if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
                return Ok(Fenced::Stopped(refusal));
            }
            let worker_ids: Vec<String> =
                judged.iter().map(|owner| owner.worker_id.clone()).collect();
            let current = read_liveness_generations(pool, log, &worker_ids).await?;
            Ok(Fenced::Ran(memory.confirm(judged, &current)))
        }
    }
}

/// The recovery of one gone owner: its RUNNING rows (with
/// `fail_stale_running`), then its CLAIMED rows (with
/// `requeue_stale_claimed`). Returns the rows recovered and the claims
/// requeued.
async fn recover_gone_owner<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    config: &RecoveryConfig,
    owner: &GoneOwner,
    telemetry: &WorkerTelemetry,
    fence: &F,
) -> Fenced<(u64, u64), F::Refusal> {
    tracing::warn!(
        target: STALE_RUNNING_PASS,
        worker_id = %owner.worker_id,
        generation = %owner.generation,
        unheld_since = %owner.unheld_since,
        "worker {} is gone: its liveness lock is free since {}, at generation {}",
        owner.worker_id,
        owner.unheld_since,
        owner.generation,
    );
    let running = match config.fail_stale_running {
        true => match recover_gone_owner_running(pool, log, owner, telemetry, fence).await {
            Fenced::Ran(recovered) => recovered,
            Fenced::Stopped(refusal) => return Fenced::Stopped(refusal),
        },
        false => 0,
    };
    let claims = match config.requeue_stale_claimed {
        true => match requeue_gone_owner_claims(pool, log, owner, telemetry, fence).await {
            Fenced::Ran(requeued) => requeued,
            Fenced::Stopped(refusal) => return Fenced::Stopped(refusal),
        },
        false => 0,
    };
    Fenced::Ran((running, claims))
}

/// Delete one batch of liveness rows of ended workers on `pool`
/// (`horsies_forget_ended_worker_liveness`): rows of workers that own no
/// CLAIMED or RUNNING row and whose liveness lock no session holds, at most
/// [`LIVENESS_FORGET_BATCH`]. From migration 1020, the first sweep that
/// finds such a row with a recorded regain bound marks it and keeps it; a
/// sweep after the mark is the regain bound old deletes it. The statement
/// runs alone as reserved work and commits alone; a full batch leaves the
/// rest to the next sweep.
///
/// Returns the number of rows deleted.
///
/// Errors: the statement's [`BrokerError`]; nothing was deleted, or the
/// outcome is unknown.
pub(crate) async fn forget_ended_workers(
    pool: &CorePool,
    log: StatementLog,
) -> Result<u32, BrokerError> {
    forget_ended_worker_liveness(pool, log, LIVENESS_FORGET_BATCH).await
}

/// Recover the RUNNING rows of a gone owner: at most one scan batch per
/// step; the rest is read again at the next pass, where the owner is still
/// gone. Returns the rows whose crash retry or failure committed, each
/// told to `telemetry`. The scan and each candidate are units that `fence`
/// admits.
async fn recover_gone_owner_running<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    owner: &GoneOwner,
    telemetry: &WorkerTelemetry,
    fence: &F,
) -> Fenced<u64, F::Refusal> {
    if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
        return Fenced::Stopped(refusal);
    }
    let candidates = match scan_gone_owner_running(pool, log, owner, STALE_RUNNING_SCAN_BATCH).await
    {
        Ok(candidates) => candidates,
        Err(error) => {
            tracing::error!(
                target: STALE_RUNNING_PASS,
                worker_id = %owner.worker_id,
                %error,
                "Reaper failed to read the RUNNING tasks of gone worker {}: {error}",
                owner.worker_id,
            );
            return Fenced::Ran(0);
        }
    };
    let mut recovered: u64 = 0;
    for candidate in &candidates {
        if let Err(refusal) = fence.admit(PassUnit::WorkerParentWork) {
            return Fenced::Stopped(refusal);
        }
        let attempt = candidate_log(&candidate.facts);
        let command = match gone_owner_attempt_command(candidate, owner) {
            Ok(command) => command,
            Err(error) => {
                tracing::error!(
                    target: STALE_RUNNING_PASS,
                    task_id = %candidate.facts.task_id,
                    attempt = attempt.attempt.get(),
                    trace_id = attempt.trace_id.log_field(),
                    %error,
                    "Failed to serialize crash result for task {}: {error}",
                    candidate.facts.task_id,
                );
                continue;
            }
        };
        match finish_stale_attempt(pool, log, &command).await {
            Ok(outcome) => {
                match after_stale_attempt(pool, log, &command, attempt, outcome, fence).await {
                    StaleRecovery::Recovered(action) => {
                        recovered += 1;
                        let facts = &candidate.facts;
                        telemetry.task_recovered(
                            facts.task_id,
                            &facts.task_name,
                            &facts.queue_name,
                            action,
                        );
                    }
                    StaleRecovery::NotRecovered => {}
                }
            }
            Err(error) => {
                tracing::error!(
                    target: STALE_RUNNING_PASS,
                    task_id = %candidate.facts.task_id,
                    attempt = attempt.attempt.get(),
                    trace_id = attempt.trace_id.log_field(),
                    worker_id = %owner.worker_id,
                    %error,
                    "Reaper failed to recover task {} of gone worker {}: {error}",
                    candidate.facts.task_id,
                    owner.worker_id,
                );
            }
        }
    }
    Fenced::Ran(recovered)
}

/// Requeue the CLAIMED rows of a gone owner; returns the rows requeued,
/// with those of the batches before a failure. Each row of each committed
/// batch is told to `telemetry` as `ClaimRequeued`. Each batch is a unit
/// that `fence` admits.
async fn requeue_gone_owner_claims<F: PassFence>(
    pool: &CorePool,
    log: StatementLog,
    owner: &GoneOwner,
    telemetry: &WorkerTelemetry,
    fence: &F,
) -> Fenced<u64, F::Refusal> {
    let told = |requeued: &[RecoveredTask]| {
        telemetry.tasks_recovered(requeued, RecoveryAction::ClaimRequeued);
    };
    match requeue_gone_owner_pass(pool, log, owner, told, fence).await {
        Ok(Fenced::Stopped(refusal)) => Fenced::Stopped(refusal),
        Ok(Fenced::Ran(StaleClaimsRequeuePass::Drained { requeued })) => Fenced::Ran(requeued),
        Ok(Fenced::Ran(StaleClaimsRequeuePass::BoundReached { requeued })) => {
            tracing::warn!(
                worker_id = %owner.worker_id,
                requeued,
                batches = STALE_CLAIMED_REQUEUE_MAX_BATCHES_PER_PASS,
                "the requeue of a gone worker's claims reached its per-pass bound; the next pass \
                 goes on",
            );
            Fenced::Ran(requeued)
        }
        Err(failed) => {
            tracing::error!(
                worker_id = %owner.worker_id,
                error = %failed,
                "Reaper failed to requeue the claims of gone worker {}: {failed}",
                owner.worker_id,
            );
            Fenced::Ran(failed.requeued_before)
        }
    }
}

/// The statement for one RUNNING row of a gone owner: the evidence
/// `OWNER_GONE` with the row's claim generation, the retry that the task's
/// policy admits for `WORKER_CRASHED`, and the crash result and reason.
///
/// Errors: the crash result does not serialize.
pub(crate) fn gone_owner_attempt_command(
    candidate: &GoneOwnerCandidate,
    owner: &GoneOwner,
) -> Result<FinishStaleAttempt, serde_json::Error> {
    let facts = &candidate.facts;
    let error_code = OperationalCode::WorkerCrashed.to_string();
    let unheld_since = python_isoformat_utc(owner.unheld_since);
    let failed_reason =
        format!("Worker process crashed (its liveness lock is free since {unheld_since})");
    let task_error = TaskError {
        exception: None,
        error_code: OperationalCode::WorkerCrashed.into(),
        message: Some(failed_reason.clone()),
        kind: TaskErrorKind::Plain,
        data: Some(crate::core::codec::JsonText::of_engine_value(
            &serde_json::json!({
                "liveness_lock_free_since": unheld_since,
                "worker_pid": facts.worker_pid,
                "worker_hostname": facts.worker_hostname,
                "worker_id": facts.claimed_by_worker_id,
                "started_at": python_isoformat_utc(facts.started_at),
                "detected_at": python_isoformat_utc(facts.db_now),
            }),
        )),
    };
    let result_json = task_result_to_json_string(&TaskResult::<()>::Err(task_error))?;
    Ok(FinishStaleAttempt {
        task_id: facts.task_id,
        evidence: StaleEvidence::OwnerGone(OwnerClaim {
            worker_id: owner.worker_id.clone(),
            claimed_at: candidate.claimed_at,
        }),
        retry: stale_retry(facts, &error_code),
        result_json,
        error_code,
        failed_reason: failed_reason.clone(),
        attempt_message: failed_reason.clone(),
        attempt_reason: failed_reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::stale_recovery::{StaleCandidate, StaleRetry, UnheldOwner};
    use chrono::TimeZone;
    use uuid::Uuid;

    /// The margin of the reaper.
    const MARGIN: Duration = crate::worker::liveness::OWNER_GONE_MARGIN;

    /// The regain bound that [`recorded`] owners recorded: 60 s, the bound
    /// of a declared outage tolerance of 25 s with one host.
    const BOUND: Duration = Duration::from_secs(60);

    /// The gone span of a [`recorded`] owner: [`BOUND`] plus [`MARGIN`].
    const SPAN: Duration = Duration::from_secs(75);

    fn at(seconds: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000 + seconds, 0)
            .single()
            .expect("a valid test time")
    }

    /// An owner's row at `generation`, with the regain bound [`BOUND`].
    fn recorded(generation: i64) -> OwnerGeneration {
        bound_of(generation, OwnerRegainBound::Recorded(BOUND))
    }

    /// An owner's row at `generation`, with `regain_bound`.
    fn bound_of(generation: i64, regain_bound: OwnerRegainBound) -> OwnerGeneration {
        OwnerGeneration::Recorded(OwnerAcquisition {
            generation: LivenessGeneration(generation),
            regain_bound,
        })
    }

    /// A read at database time `seconds` that returns `owners`, each with
    /// its generation.
    fn read(
        owners: &[(&str, OwnerGeneration)],
        seconds: i64,
        reach: OwnerListReach,
    ) -> UnheldOwnerRead {
        UnheldOwnerRead {
            owners: owners
                .iter()
                .map(|(worker_id, generation)| UnheldOwner {
                    worker_id: (*worker_id).to_owned(),
                    generation: *generation,
                    read_at: at(seconds),
                })
                .collect(),
            reach,
        }
    }

    fn judged_ids(judged: &[JudgedOwner]) -> Vec<&str> {
        judged
            .iter()
            .map(|owner| owner.worker_id.as_str())
            .collect()
    }

    /// The first read of an owner judges nothing; a read at least the span
    /// after the end of the first one, at the same generation, judges it,
    /// with the database time of the first read as its claim bound.
    #[test]
    fn an_owner_unheld_in_two_reads_a_span_apart_at_one_generation_is_judged() {
        let mut memory = UnheldOwners::default();
        let start = Instant::now();

        let first = memory.record(
            &read(&[("w-a", recorded(4))], 0, OwnerListReach::Complete),
            start,
            start + Duration::from_millis(5),
            MARGIN,
        );
        let early = start + SPAN;
        let too_early = memory.record(
            &read(&[("w-a", recorded(4))], 75, OwnerListReach::Complete),
            early,
            early,
            MARGIN,
        );
        let late = start + Duration::from_millis(5) + SPAN;
        let judged = memory.record(
            &read(&[("w-a", recorded(4))], 76, OwnerListReach::Complete),
            late,
            late,
            MARGIN,
        );

        assert!(first.is_empty());
        assert!(
            too_early.is_empty(),
            "the span counts from the end of the first read"
        );
        assert_eq!(
            judged,
            vec![JudgedOwner {
                worker_id: "w-a".to_owned(),
                generation: LivenessGeneration(4),
                unheld_since: at(0),
            }]
        );
    }

    /// The sequence of #1923: the first read finds the lock free (loss 1),
    /// the worker takes it again with a new generation and loses it again
    /// (loss 2), and a read a span later finds it free. The later read
    /// returns the new generation, so it judges nothing and starts a new
    /// run; the owner is judged only a span after that read.
    #[test]
    fn a_new_generation_between_two_reads_starts_the_run_again() {
        let mut memory = UnheldOwners::default();
        let start = Instant::now();

        let _loss_one = memory.record(
            &read(&[("w-a", recorded(4))], 0, OwnerListReach::Complete),
            start,
            start,
            MARGIN,
        );
        let loss_two_at = start + SPAN;
        let loss_two = memory.record(
            &read(&[("w-a", recorded(9))], 75, OwnerListReach::Complete),
            loss_two_at,
            loss_two_at,
            MARGIN,
        );
        let later = loss_two_at + SPAN;
        let judged = memory.record(
            &read(&[("w-a", recorded(9))], 150, OwnerListReach::Complete),
            later,
            later,
            MARGIN,
        );

        assert!(
            loss_two.is_empty(),
            "a regain between the two reads changed the generation"
        );
        assert_eq!(
            judged,
            vec![JudgedOwner {
                worker_id: "w-a".to_owned(),
                generation: LivenessGeneration(9),
                unheld_since: at(75),
            }]
        );
    }

    /// An owner with no liveness row has no generation to judge by: no run
    /// starts, and a run whose owner lost its row ends.
    #[test]
    fn an_owner_with_no_recorded_generation_is_never_judged() {
        let mut memory = UnheldOwners::default();
        let start = Instant::now();

        let _first = memory.record(
            &read(
                &[("w-a", OwnerGeneration::NotRecorded), ("w-b", recorded(2))],
                0,
                OwnerListReach::Complete,
            ),
            start,
            start,
            MARGIN,
        );
        let late = start + SPAN;
        let judged = memory.record(
            &read(
                &[
                    ("w-a", OwnerGeneration::NotRecorded),
                    ("w-b", OwnerGeneration::NotRecorded),
                ],
                75,
                OwnerListReach::Complete,
            ),
            late,
            late,
            MARGIN,
        );

        assert!(judged.is_empty(), "{judged:?}");
        assert!(memory.remembered().is_empty());
    }

    /// One run of reads of `owners`: the first at the start, ended at once,
    /// then one read at each of `offsets` after it. Returns the ids that
    /// each later read judged, in the order of the read.
    fn judged_after(owners: &[(&str, OwnerGeneration)], offsets: &[Duration]) -> Vec<Vec<String>> {
        let mut memory = UnheldOwners::default();
        let start = Instant::now();
        let _first = memory.record(
            &read(owners, 0, OwnerListReach::Complete),
            start,
            start,
            MARGIN,
        );
        offsets
            .iter()
            .map(|offset| {
                let read_at = start + *offset;
                let seconds = i64::try_from(offset.as_secs()).expect("a test offset fits i64");
                memory
                    .record(
                        &read(owners, seconds, OwnerListReach::Complete),
                        read_at,
                        read_at,
                        MARGIN,
                    )
                    .into_iter()
                    .map(|owner| owner.worker_id)
                    .collect()
            })
            .collect()
    }

    /// Each owner is judged by the regain bound that it recorded, not by
    /// one span for every owner: the owner of the fast profile (25 s) is
    /// judged 40 s after the first read, sooner than 75 s; the owner of the
    /// default bounds (95 s) is judged only at 110 s, later than 75 s, and
    /// not at its own bound.
    #[test]
    fn each_owner_is_judged_by_its_own_recorded_regain_bound() {
        let owners = [
            (
                "w-default",
                bound_of(1, OwnerRegainBound::Recorded(Duration::from_secs(95))),
            ),
            (
                "w-fast",
                bound_of(2, OwnerRegainBound::Recorded(Duration::from_secs(25))),
            ),
        ];
        let offsets = [
            Duration::from_millis(39_999),
            Duration::from_secs(40),
            Duration::from_secs(75),
            Duration::from_secs(95),
            Duration::from_millis(109_999),
            Duration::from_secs(110),
        ];

        let judged = judged_after(&owners, &offsets);

        let fast = vec!["w-fast".to_owned()];
        let both = vec!["w-default".to_owned(), "w-fast".to_owned()];
        assert_eq!(
            judged,
            vec![
                Vec::new(),
                fast.clone(),
                fast.clone(),
                fast.clone(),
                fast,
                both
            ]
        );
    }

    /// No owner is judged before its recorded regain bound plus the margin
    /// has passed since the first read, for the smallest bound, the bounds
    /// of the profiles and the largest bound of a declared tolerance.
    #[test]
    fn no_owner_is_judged_before_its_recorded_bound_and_the_margin() {
        let bounds_ms: [u64; 6] = [1, 17_000, 25_000, 60_000, 95_000, 3_635_000];
        for bound_ms in bounds_ms {
            let bound = Duration::from_millis(bound_ms);
            let owners = [("w-a", bound_of(3, OwnerRegainBound::Recorded(bound)))];
            let span = bound + MARGIN;

            let judged = judged_after(&owners, &[span - Duration::from_millis(1), span]);

            assert_eq!(
                judged,
                vec![Vec::new(), vec!["w-a".to_owned()]],
                "a recorded bound of {bound:?}"
            );
        }
    }

    /// A row of a build before migration 1012 has a generation and no
    /// bound: its owner is judged by the compiled bound of those builds
    /// (60 s) plus the margin, so at 75 s and not before.
    #[test]
    fn an_owner_whose_row_records_no_bound_is_judged_by_the_unrecorded_bound() {
        let owners = [("w-old", bound_of(5, OwnerRegainBound::NotRecorded))];

        let judged = judged_after(
            &owners,
            &[Duration::from_millis(74_999), Duration::from_secs(75)],
        );

        assert_eq!(judged, vec![Vec::new(), vec!["w-old".to_owned()]]);
        assert_eq!(UNRECORDED_REGAIN_BOUND, Duration::from_secs(60));
        assert_eq!(
            owner_gone_span(OwnerRegainBound::NotRecorded, MARGIN),
            Duration::from_secs(75)
        );
    }

    /// The run belongs to one acquisition: a read that returns the owner at
    /// its generation with another recorded bound starts a new run, so the
    /// shorter bound of the first read never judges it early.
    #[test]
    fn another_recorded_bound_at_one_generation_starts_the_run_again() {
        let mut memory = UnheldOwners::default();
        let start = Instant::now();
        let short = [(
            "w-a",
            bound_of(4, OwnerRegainBound::Recorded(Duration::from_secs(25))),
        )];
        let long = [(
            "w-a",
            bound_of(4, OwnerRegainBound::Recorded(Duration::from_secs(95))),
        )];

        let _first = memory.record(
            &read(&short, 0, OwnerListReach::Complete),
            start,
            start,
            MARGIN,
        );
        let changed_at = start + Duration::from_secs(30);
        let _changed = memory.record(
            &read(&long, 30, OwnerListReach::Complete),
            changed_at,
            changed_at,
            MARGIN,
        );
        let short_span_at = start + Duration::from_secs(40);
        let early = memory.record(
            &read(&long, 40, OwnerListReach::Complete),
            short_span_at,
            short_span_at,
            MARGIN,
        );
        let long_span_at = changed_at + Duration::from_secs(110);
        let judged = memory.record(
            &read(&long, 140, OwnerListReach::Complete),
            long_span_at,
            long_span_at,
            MARGIN,
        );

        assert!(early.is_empty(), "{early:?}");
        assert_eq!(
            judged,
            vec![JudgedOwner {
                worker_id: "w-a".to_owned(),
                generation: LivenessGeneration(4),
                unheld_since: at(30),
            }]
        );
    }

    /// The gone span is the recorded bound plus the margin, at the
    /// millisecond.
    #[test]
    fn the_gone_span_is_the_recorded_bound_plus_the_margin() {
        assert_eq!(
            owner_gone_span(
                OwnerRegainBound::Recorded(Duration::from_millis(25_001)),
                MARGIN
            ),
            Duration::from_millis(40_001)
        );
        assert_eq!(
            owner_gone_span(
                OwnerRegainBound::Recorded(Duration::from_secs(95)),
                Duration::ZERO
            ),
            Duration::from_secs(95)
        );
    }

    /// A read that finds the lock held again (the owner is not in a complete
    /// list) ends the run: the next unheld read starts a new one, even at
    /// the same generation.
    #[test]
    fn a_read_that_finds_the_lock_held_starts_the_run_again() {
        let mut memory = UnheldOwners::default();
        let start = Instant::now();

        let _first = memory.record(
            &read(&[("w-a", recorded(4))], 0, OwnerListReach::Complete),
            start,
            start,
            MARGIN,
        );
        let held = start + Duration::from_secs(30);
        let _held = memory.record(&read(&[], 30, OwnerListReach::Complete), held, held, MARGIN);
        let again = start + Duration::from_secs(60);
        let _again = memory.record(
            &read(&[("w-a", recorded(4))], 60, OwnerListReach::Complete),
            again,
            again,
            MARGIN,
        );
        let late = start + SPAN + Duration::from_secs(10);
        let judged = memory.record(
            &read(&[("w-a", recorded(4))], 85, OwnerListReach::Complete),
            late,
            late,
            MARGIN,
        );

        assert!(
            judged.is_empty(),
            "the new run started 60 s after the first read"
        );
        let later = again + SPAN;
        let judged = memory.record(
            &read(&[("w-a", recorded(4))], 135, OwnerListReach::Complete),
            later,
            later,
            MARGIN,
        );
        assert_eq!(judged_ids(&judged), vec!["w-a"]);
        assert_eq!(judged[0].unheld_since, at(60));
    }

    /// A cut read covers the owners up to its last one: an owner before the
    /// cut that it did not return ends its run, an owner past the cut keeps
    /// it.
    #[test]
    fn a_cut_read_ends_only_the_runs_that_it_covered() {
        let mut memory = UnheldOwners::default();
        let start = Instant::now();
        let _first = memory.record(
            &read(
                &[
                    ("w-a", recorded(1)),
                    ("w-b", recorded(2)),
                    ("w-d", recorded(3)),
                ],
                0,
                OwnerListReach::Complete,
            ),
            start,
            start,
            MARGIN,
        );

        let next = start + Duration::from_secs(30);
        let _cut = memory.record(
            &read(
                &[("w-a", recorded(1)), ("w-c", recorded(5))],
                30,
                OwnerListReach::Cut,
            ),
            next,
            next,
            MARGIN,
        );

        assert_eq!(memory.remembered(), vec!["w-a", "w-c", "w-d"]);
    }

    /// The read of the generations after the judging read keeps only the
    /// owners still at their judged generation: an owner that took its lock
    /// again since, or whose row was deleted, is not gone, and its run ends.
    #[test]
    fn only_an_owner_still_at_its_judged_generation_is_gone() {
        let mut memory = UnheldOwners::default();
        let start = Instant::now();
        let owners = [
            ("w-a", recorded(1)),
            ("w-b", recorded(2)),
            ("w-c", recorded(3)),
        ];
        let _first = memory.record(
            &read(&owners, 0, OwnerListReach::Complete),
            start,
            start,
            MARGIN,
        );
        let late = start + SPAN;
        let judged = memory.record(
            &read(&owners, 75, OwnerListReach::Complete),
            late,
            late,
            MARGIN,
        );
        let current = BTreeMap::from([
            ("w-a".to_owned(), LivenessGeneration(1)),
            ("w-b".to_owned(), LivenessGeneration(7)),
        ]);

        let gone = memory.confirm(judged, &current);

        assert_eq!(
            gone,
            vec![GoneOwner {
                worker_id: "w-a".to_owned(),
                generation: LivenessGeneration(1),
                unheld_since: at(0),
            }]
        );
        assert_eq!(memory.remembered(), vec!["w-a"]);
    }

    /// The command for a RUNNING row of a gone owner fences on the owner and
    /// the claim generation that the scan read, carries the crash code, and
    /// names the time the owner's lock was first read free.
    #[test]
    fn the_command_of_a_gone_owner_fences_on_its_claim_and_names_the_free_lock() {
        let claimed_at = at(-10);
        let candidate = GoneOwnerCandidate {
            facts: StaleCandidate {
                task_id: Uuid::from_u128(7),
                task_name: "gone.task".to_owned(),
                queue_name: "default".to_owned(),
                trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
                retry_count: 0,
                max_retries: 0,
                task_options: None,
                good_until: None,
                claimed_by_worker_id: Some("w-a".to_owned()),
                worker_pid: Some(41),
                worker_hostname: Some("host-a".to_owned()),
                worker_process_name: Some("worker".to_owned()),
                started_at: at(-5),
                db_now: at(80),
            },
            claimed_at,
        };
        let owner = GoneOwner {
            worker_id: "w-a".to_owned(),
            generation: LivenessGeneration(3),
            unheld_since: at(0),
        };

        let command =
            gone_owner_attempt_command(&candidate, &owner).expect("the crash result encodes");

        let reason = format!(
            "Worker process crashed (its liveness lock is free since {})",
            python_isoformat_utc(at(0))
        );
        assert_eq!(command.task_id, Uuid::from_u128(7));
        assert_eq!(
            command.evidence,
            StaleEvidence::OwnerGone(OwnerClaim {
                worker_id: "w-a".to_owned(),
                claimed_at,
            })
        );
        assert_eq!(command.retry, StaleRetry::NoRetry);
        assert_eq!(command.error_code, "WORKER_CRASHED");
        assert_eq!(command.failed_reason, reason);
        assert_eq!(command.attempt_message, reason);
        assert!(
            command.result_json.contains("liveness_lock_free_since"),
            "{}",
            command.result_json
        );
    }
}
