//! The ends of the wake-ups that the worker dispatched to its children:
//!
//! - an exit of a child that held wake-ups: one classification of the exit
//!   under solo-at-once probation, the incident when one is owed, and the
//!   end of each wake-up by its verdict: the release statement, or the keep
//!   of its entry for a fresh confirmation (code 16);
//! - an end that the child committed: the probation tracker notes it;
//! - an end that the child could not commit: the worker runs the release
//!   statement for it;
//! - a kept wake-up: the worker begins it under its new claim generation,
//!   to run alone in a fresh child;
//! - a wake-up that no child took: the worker releases it unhosted;
//! - the run frame of a begun wake-up.
//!
//! Every statement that the worker writes for a wake-up's end (and the
//! begin of a kept one) is held in the held end store and sent by the
//! resend rule of the end path ([`write_held_wake_up_end`]): a send whose
//! error may clear is sent again until it applies or the end was held for
//! `T_self`, which stops the worker by the liveness rule. A wake-up whose
//! end cannot be written never waits for the reaper while its worker
//! lives.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::future::Future;

use uuid::Uuid;

use super::{ChildExitInput, ExitedWakeUp, WorkerCoordinator, WorkerCoordinatorError};
use crate::worker::claim_pass::{prepared_wake_up_of, PreparedBegunWakeUp};
use crate::worker::end_write_span::{write_held_wake_up_end, HeldStatementWrite};
use crate::worker::executor::protocol::{WakeUpEndNotWrittenFrame, WakeUpFrame};
use crate::worker::executor::slots::WakeUpSettlement;
use crate::worker::probation::{WakeUpProbationRouting, WakeUpProbationVerdict};
use crate::worker::telemetry::WorkerTelemetry;
use perennial_core_durable::durable::wake_up::{
    begin_wake_up, keep_wake_up_for_fresh_confirmation, read_recorded_steps,
    record_wake_up_crash_or_quarantine, release_unreached_confirmation, yield_wake_up,
    BeginWakeUpOutcome, BeginWakeUpRequest, EngineStopCause, FreshConfirmationOutcome,
    FreshConfirmationRequest, RecordedSteps, WakeUpCrashRecordRequest, WakeUpFailureKind,
    WakeUpRecordKey, YieldWakeUpRequest,
};
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::length::whole_micros;
use perennial_core_model::events::RunTrace;
use perennial_core_store::broker::claims::ClaimedWakeUp;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::workflow_engine::unbegun_wake_up::{
    release_wake_up_unhosted, StepsRecorded, WakeUpExitFacts, WakeUpReleaseOutcome,
};

/// What the begin of a kept wake-up gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeptWakeUpBegin {
    /// The wake-up began under its new claim generation: it runs alone in a
    /// fresh child.
    Begun(PreparedBegunWakeUp),
    /// The begin took another case of its closed set (the run ended, was
    /// quarantined at its crash limit, the claim was lost, ...): no wake-up
    /// runs, and the begin wrote what its case owes.
    NothingToRun(BeginWakeUpOutcome),
}

/// What the worker writes for an end that a child could not commit.
enum NotWrittenEnd {
    /// The end of a wake-up that ran clean (a suspend, a re-arm, a yield):
    /// the worker does not know its next timer, so it yields the run, which
    /// is due again at once; its next wake-up computes the timer.
    Yield,
    /// A failure end: the release statement records it with its blame.
    Failure(WakeUpFailureKind),
}

impl WorkerCoordinator {
    /// Writes the end of each wake-up of an exit by its verdict; gives how
    /// each write ended.
    pub(super) async fn settle_wake_up_verdicts(
        &self,
        exit: &ChildExitInput<'_>,
        verdicts: &[WakeUpProbationVerdict],
    ) -> Vec<(Uuid, WakeUpSettlement)> {
        let wake_ups_by_id: HashMap<Uuid, &ExitedWakeUp> = exit
            .wake_ups
            .iter()
            .map(|wake_up| (wake_up.facts.workflow_run_id, wake_up))
            .collect();
        let mut wake_up_outcomes = Vec::with_capacity(verdicts.len());
        for verdict in verdicts {
            let exited = exited_wake_up_in(&wake_ups_by_id, verdict.workflow_run_id);
            let settlement = self.apply_wake_up_verdict(&exited.wake_up, verdict).await;
            self.held_ends.telemetry().wake_up_exit_settled(
                &exited.wake_up,
                verdict.seat_end,
                &settlement,
            );
            wake_up_outcomes.push((verdict.workflow_run_id, settlement));
        }
        wake_up_outcomes
    }

    /// Writes the end of `wake_up` by `verdict`. A write that fails is
    /// logged with its cause: the entry stays claimed by this worker.
    async fn apply_wake_up_verdict(
        &self,
        wake_up: &PreparedBegunWakeUp,
        verdict: &WakeUpProbationVerdict,
    ) -> WakeUpSettlement {
        let exit = exit_facts_of_verdict(verdict);
        let written = match verdict.routing {
            WakeUpProbationRouting::KeepForFreshConfirmation { .. } => {
                self.keep_for_fresh_confirmation(wake_up, exit).await
            }
            WakeUpProbationRouting::DeclaredRoute { .. }
            | WakeUpProbationRouting::IsolatedOnce { .. }
            | WakeUpProbationRouting::IsolatedForLife { .. } => self
                .release_with(wake_up, failure_of_verdict(verdict, exit))
                .await
                .map(WakeUpSettlement::Released),
        };
        match written {
            Ok(settlement) => settlement,
            Err(error) => {
                log_end_not_written(wake_up, verdict.seat_end, &error);
                WakeUpSettlement::NotWritten
            }
        }
    }

    /// Keeps the entry of `wake_up` claimed by this worker under a new
    /// claim generation, for its fresh confirmation (code 16).
    async fn keep_for_fresh_confirmation(
        &self,
        wake_up: &PreparedBegunWakeUp,
        exit: WakeUpExitFacts,
    ) -> Result<WakeUpSettlement, WorkerCoordinatorError> {
        let request = FreshConfirmationRequest {
            workflow_run_id: wake_up.workflow_run_id,
            retention_class_id: wake_up.retention_class_id,
            worker_id: self.worker_id,
            claim_generation: wake_up.claim_generation,
            exit,
            steps_recorded: StepsRecorded::CountFromJournal,
        };
        let (pool, log, request) = (&self.main_pool, self.log, &request);
        let kept = self
            .held_wake_up_end(wake_up.workflow_run_id, move || {
                keep_wake_up_for_fresh_confirmation(pool, log, request)
            })
            .await?;
        Ok(match kept {
            FreshConfirmationOutcome::Kept {
                new_claim_generation,
            } => WakeUpSettlement::KeptForFreshConfirmation {
                new_claim_generation,
            },
            FreshConfirmationOutcome::LostClaim => {
                // The keep statement changes the claim generation; a lost
                // commit reply makes its resend answer LOST_CLAIM while the
                // entry stays claimed by this worker under the new
                // generation. The reconcile after the run is forgotten
                // releases it back to its ISOLATED route.
                self.note_wake_up_held_error(wake_up.workflow_run_id);
                WakeUpSettlement::NotKept(FreshConfirmationOutcome::LostClaim)
            }
            not_kept @ (FreshConfirmationOutcome::AlreadyEnded
            | FreshConfirmationOutcome::RunAbsent) => WakeUpSettlement::NotKept(not_kept),
        })
    }

    /// Runs the release statement of `wake_up` for `failure`, with the crash
    /// limit of the worker's wake-up policy.
    async fn release_with(
        &self,
        wake_up: &PreparedBegunWakeUp,
        failure: WakeUpFailureKind,
    ) -> Result<WakeUpReleaseOutcome, WorkerCoordinatorError> {
        let request = WakeUpCrashRecordRequest {
            workflow_run_id: wake_up.workflow_run_id,
            retention_class_id: wake_up.retention_class_id,
            worker_id: self.worker_id,
            claim_generation: wake_up.claim_generation,
            crash_limit: self.wake_up_crash_limit(),
            failure,
        };
        let (pool, log, request) = (&self.main_pool, self.log, &request);
        self.held_wake_up_end(wake_up.workflow_run_id, move || {
            record_wake_up_crash_or_quarantine(pool, log, request)
        })
        .await
    }

    /// Sends the wake-up end statement `send` of `workflow_run_id` by the
    /// resend rule of the end path, held in the worker's held end store.
    ///
    /// Errors: [`WorkerCoordinatorError::WakeUpEndRefused`] for an error
    /// that no resend can clear;
    /// [`WorkerCoordinatorError::WakeUpEndHeldPastSelfStop`] and
    /// [`WorkerCoordinatorError::WakeUpEndNotHeld`] when the worker was asked
    /// to stop by the liveness rule.
    pub(super) async fn held_wake_up_end<T, F, Fut>(
        &self,
        workflow_run_id: Uuid,
        send: F,
    ) -> Result<T, WorkerCoordinatorError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, BrokerError>>,
    {
        match write_held_wake_up_end(&self.held_ends, workflow_run_id, send).await {
            HeldStatementWrite::Written(answer) => Ok(answer),
            HeldStatementWrite::Refused { error, sends } => {
                self.note_wake_up_held_error(workflow_run_id);
                Err(WorkerCoordinatorError::WakeUpEndRefused {
                    workflow_run_id,
                    error,
                    sends,
                })
            }
            HeldStatementWrite::ReachedSelfStop { stop, sends } => {
                self.note_wake_up_held_error(workflow_run_id);
                Err(WorkerCoordinatorError::WakeUpEndHeldPastSelfStop {
                    workflow_run_id,
                    stop,
                    sends,
                })
            }
            HeldStatementWrite::StoreAtBound { stop, sends } => {
                self.note_wake_up_held_error(workflow_run_id);
                Err(WorkerCoordinatorError::WakeUpEndNotHeld {
                    workflow_run_id,
                    stop,
                    sends,
                })
            }
        }
    }

    /// Writes the end that the child of `wake_up` could not commit
    /// (`not_written`): a clean end as a yield, a failure end by the
    /// release statement with its blame, each held and sent by the resend
    /// rule of the end path.
    ///
    /// Errors: the errors of [`Self::held_wake_up_end`]; the entry stays
    /// claimed by this worker, which stops for the two liveness causes.
    ///
    /// # Panics
    ///
    /// When the frame names an end that the engine commits itself (the end
    /// of the run, a quarantine, a new segment): the child host never owes
    /// those.
    pub async fn write_wake_up_end_not_written(
        &self,
        wake_up: &PreparedBegunWakeUp,
        not_written: &WakeUpEndNotWrittenFrame,
    ) -> Result<WakeUpReleaseOutcome, WorkerCoordinatorError> {
        let Some(code) = SeatEndCode::from_db_code(not_written.ended_how) else {
            panic!(
                "the frame of a wake-up end that was not written names the code {}, which the \
                 frame decode checked",
                not_written.ended_how
            );
        };
        match not_written_end(code) {
            NotWrittenEnd::Yield => {
                let request = YieldWakeUpRequest {
                    workflow_run_id: wake_up.workflow_run_id,
                    retention_class_id: wake_up.retention_class_id,
                    worker_id: self.worker_id,
                    claim_generation: wake_up.claim_generation,
                    steps_recorded: not_written.steps_recorded,
                    next_route_id: None,
                };
                let (pool, log, request) = (&self.main_pool, self.log, &request);
                self.held_wake_up_end(wake_up.workflow_run_id, move || {
                    yield_wake_up(pool, log, request)
                })
                .await
            }
            NotWrittenEnd::Failure(failure) => self.release_with(wake_up, failure).await,
        }
    }

    /// Adds the steps in the wake-up records `records` to the metric of
    /// recorded steps: the wake-ups of this worker whose steps only their
    /// records have. Reads one record after the other, with no read when the
    /// metrics are off.
    ///
    /// Call it once the ends are written and nothing waits for the caller: each
    /// read can take as long as its deadline. The first read that fails ends
    /// the reads: it is logged at the debug level, the metric misses the steps
    /// of the records that were not read, and nothing else fails.
    pub(crate) async fn count_recorded_steps(&self, records: &[WakeUpRecordKey]) {
        let telemetry = self.held_ends.telemetry();
        match telemetry {
            WorkerTelemetry::On(_) => {}
            WorkerTelemetry::Off => return,
        }
        for record in records {
            match read_recorded_steps(&self.main_pool, self.log, *record).await {
                Ok(RecordedSteps::Counted(steps)) => telemetry.recorded_steps_read(steps),
                Ok(RecordedSteps::NoRecord) => {}
                Err(error) => {
                    tracing::debug!(
                        workflow_run_id = %record.run.workflow_run_id,
                        wake_up_generation = record.wake_up_generation,
                        %error,
                        "the steps of a wake-up record were not read ({error}); the metric of \
                         recorded steps misses them"
                    );
                    return;
                }
            }
        }
    }

    /// Begins the kept wake-up `wake_up` under `new_claim_generation`, its
    /// fresh confirmation, held and sent by the resend rule of the end path.
    ///
    /// Errors: the errors of [`Self::held_wake_up_end`]; the entry stays
    /// claimed by this worker, which stops for the two liveness causes.
    pub async fn begin_kept_wake_up(
        &self,
        wake_up: &PreparedBegunWakeUp,
        new_claim_generation: i64,
    ) -> Result<KeptWakeUpBegin, WorkerCoordinatorError> {
        let request = BeginWakeUpRequest {
            workflow_run_id: wake_up.workflow_run_id,
            retention_class_id: wake_up.retention_class_id,
            worker_id: self.worker_id,
            claim_generation: new_claim_generation,
            served_version_ids: Some(self.registered_workflow_versions.version_ids()),
            crash_limit: Some(self.wake_up_crash_limit()),
        };
        let (pool, log, request) = (&self.main_pool, self.log, &request);
        let begun = self
            .held_wake_up_end(wake_up.workflow_run_id, move || {
                begin_wake_up(pool, log, request)
            })
            .await?;
        Ok(match begun {
            BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => {
                KeptWakeUpBegin::Begun(PreparedBegunWakeUp {
                    claim_generation: new_claim_generation,
                    workflow_version_id: begun.workflow_version_id,
                    pending_version_id: begun.pending_version_id,
                    form: begun.form,
                    run_state: begun.run_state,
                    began_at: begun.began_at,
                    wake_up_placement: begun.wake_up_placement,
                    wake_up_crash_count: begun.wake_up_crash_count,
                    wake_up_suspect_count: begun.wake_up_suspect_count,
                    deadline: begun.deadline,
                    end_window_ends_at: begun.end_window_ends_at,
                    had_older_running_defect: begun.had_older_running_defect,
                    run_trace_id: begun.run_trace_id,
                    run_span_id: begun.run_span_id,
                    wake_up_span_id: begun.wake_up_span_id,
                    ..wake_up.clone()
                })
            }
            other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
            | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
            | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
            | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
            | BeginWakeUpOutcome::LostClaim
            | BeginWakeUpOutcome::RunAbsent
            | BeginWakeUpOutcome::Defect) => KeptWakeUpBegin::NothingToRun(other),
        })
    }

    /// Begins the claimed fresh-process confirmation `claimed` (its
    /// replaced wake-up was lost in a reused child), on a fresh child that
    /// is ready, held and sent by the resend rule of the end path.
    ///
    /// Errors: the errors of [`Self::held_wake_up_end`]; the entry stays
    /// claimed by this worker, which stops for the two liveness causes.
    pub async fn begin_claimed_confirmation(
        &self,
        claimed: &ClaimedWakeUp,
    ) -> Result<KeptWakeUpBegin, WorkerCoordinatorError> {
        let request = BeginWakeUpRequest {
            workflow_run_id: claimed.workflow_run_id,
            retention_class_id: claimed.retention_class_id,
            worker_id: self.worker_id,
            claim_generation: claimed.claim_generation,
            served_version_ids: Some(self.registered_workflow_versions.version_ids()),
            crash_limit: Some(self.wake_up_crash_limit()),
        };
        let (pool, log, request) = (&self.main_pool, self.log, &request);
        let begun = self
            .held_wake_up_end(claimed.workflow_run_id, move || {
                begin_wake_up(pool, log, request)
            })
            .await?;
        Ok(match begun {
            BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => {
                KeptWakeUpBegin::Begun(prepared_wake_up_of(claimed.clone(), &begun))
            }
            other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
            | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
            | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
            | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
            | BeginWakeUpOutcome::LostClaim
            | BeginWakeUpOutcome::RunAbsent
            | BeginWakeUpOutcome::Defect) => KeptWakeUpBegin::NothingToRun(other),
        })
    }

    /// Releases the claim `claim_generation` of `workflow_run_id`, never
    /// begun, that no child took: back to waiting, due at once on its
    /// route, with no wake-up record (`release_wake_up_unhosted` of a claim
    /// that began nothing), held and sent by the resend rule of the end
    /// path.
    ///
    /// Errors: the errors of the held wake-up end write; the entry stays
    /// claimed by this worker for the reaper.
    pub async fn release_unbegun_claim(
        &self,
        workflow_run_id: Uuid,
        retention_class_id: i16,
        claim_generation: i64,
    ) -> Result<WakeUpReleaseOutcome, WorkerCoordinatorError> {
        let (pool, log, worker_id) = (&self.main_pool, self.log, self.worker_id);
        self.held_wake_up_end(workflow_run_id, move || {
            release_wake_up_unhosted(
                pool,
                log,
                workflow_run_id,
                retention_class_id,
                worker_id,
                claim_generation,
                None,
                None,
            )
        })
        .await
    }

    /// Releases the fresh-process confirmation that holds the claim
    /// `claim_generation` of `workflow_run_id`, begun or not, and that never
    /// reached its fresh child, with no wake-up record
    /// ([`release_unreached_confirmation`]): the record of the loss in a
    /// reused child stays the run's last record, so the next begin of the
    /// run is again a fresh-process confirmation, and the entry waits on the
    /// `ISOLATED` route. Held and sent by the resend rule of the end path.
    ///
    /// Errors: the errors of the held wake-up end write; the entry stays
    /// claimed by this worker for the reaper.
    pub async fn release_unreached_confirmation(
        &self,
        workflow_run_id: Uuid,
        retention_class_id: i16,
        claim_generation: i64,
    ) -> Result<WakeUpReleaseOutcome, WorkerCoordinatorError> {
        let (pool, log, worker_id) = (&self.main_pool, self.log, self.worker_id);
        self.held_wake_up_end(workflow_run_id, move || {
            release_unreached_confirmation(
                pool,
                log,
                workflow_run_id,
                retention_class_id,
                worker_id,
                claim_generation,
            )
        })
        .await
    }

    /// The run frame of the begun wake-up `wake_up`: its begin, its
    /// workflow code, and the timing of the worker's wake-up policy.
    pub fn wake_up_frame(&self, wake_up: &PreparedBegunWakeUp) -> WakeUpFrame {
        let Some(policy) = self.wake_up_policy else {
            panic!(
                "the worker began the wake-up of workflow run {} with no wake-up policy: a \
                 worker that registers workflow versions is refused without one",
                wake_up.workflow_run_id
            );
        };
        let max_steps_per_segment = match wake_up.form {
            perennial_core_model::core::declarations::WorkflowForm::DurableFunction => Some(
                *self
                    .segment_limits
                    .get(&(wake_up.workflow_name.clone(), wake_up.workflow_version))
                    .unwrap_or_else(|| {
                        panic!(
                        "the begun wake-up of durable function '{}' version {} has no declared \
                         segment limit in this worker",
                        wake_up.workflow_name, wake_up.workflow_version
                    )
                    }),
            ),
            perennial_core_model::core::declarations::WorkflowForm::Graph => None,
        };
        WakeUpFrame {
            workflow_run_id: wake_up.workflow_run_id,
            retention_class_id: wake_up.retention_class_id,
            max_steps_per_segment,
            workflow_version_id: wake_up.workflow_version_id,
            pending_version_id: wake_up.pending_version_id,
            workflow_name: wake_up.workflow_name.clone(),
            workflow_version: wake_up.workflow_version,
            form: wake_up.form,
            run_state: wake_up.run_state,
            wake_up_placement: wake_up.wake_up_placement,
            wake_up_crash_count: wake_up.wake_up_crash_count,
            wake_up_suspect_count: wake_up.wake_up_suspect_count,
            deadline: wake_up.deadline,
            end_window_ends_at: wake_up.end_window_ends_at,
            had_older_running_defect: wake_up.had_older_running_defect,
            worker_id: wake_up.worker_id,
            claim_generation: wake_up.claim_generation,
            began_at: wake_up.began_at,
            wake_up_time_limit_micros: whole_micros(policy.wake_up_time_limit),
            wake_up_time_slice_micros: whole_micros(policy.wake_up_time_slice),
            wake_up_linger_micros: whole_micros(policy.wake_up_linger),
            cancel_grace_micros: whole_micros(policy.cancel_grace),
            wake_up_crash_limit: policy.wake_up_crash_limit,
            trace: RunTrace::NoCarrier,
            run_trace_id: wake_up.run_trace_id,
            run_span_id: wake_up.run_span_id,
            wake_up_span_id: wake_up.wake_up_span_id,
        }
    }

    /// The crash limit of the worker's wake-up policy.
    ///
    /// # Panics
    ///
    /// When the worker has no wake-up policy: a worker that registers
    /// workflow versions is refused without one, and only such a worker
    /// begins wake-ups.
    fn wake_up_crash_limit(&self) -> i16 {
        match self.wake_up_policy {
            Some(policy) => policy.wake_up_crash_limit,
            None => panic!(
                "a wake-up end is written by a worker with no wake-up policy: a worker that \
                 registers workflow versions is refused without one"
            ),
        }
    }
}

/// The wake-up `workflow_run_id` of `wake_ups`.
///
/// # Panics
///
/// When no wake-up has that run: the classification gives one verdict per
/// wake-up it was given.
fn exited_wake_up_in<'a>(
    wake_ups: &HashMap<Uuid, &'a ExitedWakeUp>,
    workflow_run_id: Uuid,
) -> &'a ExitedWakeUp {
    match wake_ups.get(&workflow_run_id) {
        Some(wake_up) => wake_up,
        None => panic!(
            "the verdict of an exited child names workflow run {workflow_run_id}, which no \
             wake-up of the exit is"
        ),
    }
}

/// The exit facts of `verdict` in the form of the wake-up statements.
///
/// # Panics
///
/// When the facts are refused: the classification takes them from a real
/// exit, whose kind and value agree.
fn exit_facts_of_verdict(verdict: &WakeUpProbationVerdict) -> WakeUpExitFacts {
    match WakeUpExitFacts::new(verdict.exit_facts.kind, verdict.exit_facts.value) {
        Ok(exit) => exit,
        Err(refused) => panic!(
            "the exit facts of the verdict of workflow run {} are refused: {refused}",
            verdict.workflow_run_id
        ),
    }
}

/// The failure that the release statement records for `verdict`, with its
/// `exit`. It names no route: the release gives the next wake-up the route of
/// the run's version now, which a version move can have changed since this
/// wake-up began. The dead child reported no step count.
///
/// The record holds the exit only for an end whose row rule allows it
/// ([`SeatEndCode::allows_exit_facts`]): a database call that did not end cost the
/// child, and that exit says nothing of the run. Pure.
fn failure_of_verdict(
    verdict: &WakeUpProbationVerdict,
    exit: WakeUpExitFacts,
) -> WakeUpFailureKind {
    let exit = verdict.seat_end.allows_exit_facts().then_some(exit);
    match verdict.blamed {
        true => WakeUpFailureKind::BlamedCrash {
            ended_how: verdict.seat_end,
            exit,
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
        false => WakeUpFailureKind::UnblamedSeatEnd {
            ended_how: verdict.seat_end,
            exit,
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
    }
}

/// What the worker writes for the end `code` that a child could not
/// commit. A failure stopped the engine before it reported a step count. Pure.
///
/// # Panics
///
/// For an end that the engine commits itself (the end of the run, a
/// quarantine, a new segment): the child host never owes those.
fn not_written_end(code: SeatEndCode) -> NotWrittenEnd {
    let failure = |ended_how: SeatEndCode| match ended_how.is_blamed() {
        true => WakeUpFailureKind::BlamedCrash {
            ended_how,
            exit: None,
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
        false => WakeUpFailureKind::UnblamedSeatEnd {
            ended_how,
            exit: None,
            steps_recorded: StepsRecorded::CountFromJournal,
            next_due_at: None,
            next_route_id: None,
        },
    };
    let engine_stopped = |cause: EngineStopCause| {
        NotWrittenEnd::Failure(WakeUpFailureKind::EngineStopped {
            cause,
            steps_recorded: StepsRecorded::CountFromJournal,
        })
    };
    match code {
        SeatEndCode::Suspended | SeatEndCode::ReArmed | SeatEndCode::Yielded => {
            NotWrittenEnd::Yield
        }
        SeatEndCode::DatabaseCallFailed => engine_stopped(EngineStopCause::DatabaseCallFailed),
        SeatEndCode::DatabaseStatementRefused => {
            engine_stopped(EngineStopCause::DatabaseStatementRefused)
        }
        SeatEndCode::RecordUnreadable => engine_stopped(EngineStopCause::RecordUnreadable),
        SeatEndCode::ResultRefusedByValueCodec => {
            engine_stopped(EngineStopCause::ResultRefusedByValueCodec)
        }
        SeatEndCode::WorkflowRunEnded
        | SeatEndCode::QuarantinedWorkflowRun
        | SeatEndCode::NewSegment => panic!(
            "a child reported the end {} as not written, which the engine commits itself",
            code.as_str()
        ),
        SeatEndCode::WorkerShutdownDrainBound
        | SeatEndCode::CrashedAloneInFreshChildProcess
        | SeatEndCode::MemoryLimitAloneInFreshChildProcess
        | SeatEndCode::TimeLimitAloneInOwnCode
        | SeatEndCode::WorkerLost
        | SeatEndCode::NotHeldByWorker
        | SeatEndCode::LostWithSharedChildProcess
        | SeatEndCode::KilledAsNeighbourOfBlockedLoop
        | SeatEndCode::BlockedSharedEventLoop
        | SeatEndCode::StuckChildKilled
        | SeatEndCode::EndNotRecorded
        | SeatEndCode::LostInReusedChildProcess
        | SeatEndCode::TimeLimitOnSharedSeat
        | SeatEndCode::TimeLimitInDatabaseCall
        | SeatEndCode::BodyEnded
        | SeatEndCode::StoppedAtStopRequest
        | SeatEndCode::KilledAsNeighbourOfStuckOccupant
        | SeatEndCode::InlineStepStoppedByWakeUpTimeLimit
        | SeatEndCode::StoredInputUnreadable
        | SeatEndCode::SeatOccupantLeaseExpired
        | SeatEndCode::SeatDefect
        | SeatEndCode::InlineStepStoppedByDatabaseFailure => NotWrittenEnd::Failure(failure(code)),
    }
}

/// Logs an end of `wake_up` that the worker could not write.
fn log_end_not_written(
    wake_up: &PreparedBegunWakeUp,
    ended_how: SeatEndCode,
    error: &WorkerCoordinatorError,
) {
    let workflow_run_id = wake_up.workflow_run_id;
    tracing::error!(
        workflow_run_id = %workflow_run_id,
        wake_up_generation = wake_up.claim_generation,
        ended_how = ended_how.as_str(),
        %error,
        "the end {} of the wake-up of workflow run {workflow_run_id} was not written ({error}); \
         its entry stays claimed by this worker until the reaper releases it",
        ended_how.as_str()
    );
}

#[cfg(test)]
mod kept_claim_tests;
#[cfg(test)]
pub(super) mod route_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::catalog::ChildProcessExitKind;
    use perennial_core_model::core::lifecycle::ExitFacts;

    /// The record of a wake-up whose database call did not end is not blamed and
    /// holds no exit facts; the one of a wake-up whose code did not stop holds both.
    #[test]
    fn the_end_of_a_stuck_database_call_is_unblamed_and_has_no_exit_facts() {
        let killed = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).expect("a signal");
        let verdict = |seat_end: SeatEndCode| WakeUpProbationVerdict {
            workflow_run_id: Uuid::from_u128(1),
            seat_end,
            exit_facts: killed,
            blamed: seat_end.is_blamed(),
            routing: WakeUpProbationRouting::DeclaredRoute {
                next_suspect_count: 0,
                next_placement: 1,
            },
            requires_fresh_process: false,
        };
        let failure_of = |seat_end: SeatEndCode| {
            let verdict = verdict(seat_end);
            failure_of_verdict(&verdict, exit_facts_of_verdict(&verdict))
        };
        assert!(matches!(
            failure_of(SeatEndCode::TimeLimitInDatabaseCall),
            WakeUpFailureKind::UnblamedSeatEnd {
                ended_how: SeatEndCode::TimeLimitInDatabaseCall,
                exit: None,
                ..
            }
        ));
        assert!(matches!(
            failure_of(SeatEndCode::StuckChildKilled),
            WakeUpFailureKind::BlamedCrash {
                ended_how: SeatEndCode::StuckChildKilled,
                exit: Some(_),
                ..
            }
        ));
    }

    /// A clean end that a child could not commit is written as a yield; a
    /// failure end keeps its blame.
    #[test]
    fn an_end_that_a_child_could_not_commit_is_a_yield_or_its_failure() {
        assert!(matches!(
            not_written_end(SeatEndCode::Suspended),
            NotWrittenEnd::Yield
        ));
        assert!(matches!(
            not_written_end(SeatEndCode::Yielded),
            NotWrittenEnd::Yield
        ));
        assert!(matches!(
            not_written_end(SeatEndCode::TimeLimitAloneInOwnCode),
            NotWrittenEnd::Failure(WakeUpFailureKind::BlamedCrash {
                ended_how: SeatEndCode::TimeLimitAloneInOwnCode,
                steps_recorded: StepsRecorded::CountFromJournal,
                ..
            })
        ));
        assert!(matches!(
            not_written_end(SeatEndCode::TimeLimitInDatabaseCall),
            NotWrittenEnd::Failure(WakeUpFailureKind::UnblamedSeatEnd {
                ended_how: SeatEndCode::TimeLimitInDatabaseCall,
                ..
            })
        ));
        for stop in [
            EngineStopCause::DatabaseCallFailed,
            EngineStopCause::DatabaseStatementRefused,
            EngineStopCause::RecordUnreadable,
            EngineStopCause::ResultRefusedByValueCodec,
        ] {
            assert!(
                matches!(
                    not_written_end(stop.seat_end()),
                    NotWrittenEnd::Failure(WakeUpFailureKind::EngineStopped {
                        cause,
                        steps_recorded: StepsRecorded::CountFromJournal,
                    }) if cause == stop
                ),
                "{stop:?}"
            );
        }
    }

    /// The engine commits the end of the run itself: a report of it as not
    /// written is a defect.
    #[test]
    #[should_panic(expected = "which the engine commits itself")]
    fn an_end_that_the_engine_commits_is_never_owed_by_the_worker() {
        let _end = not_written_end(SeatEndCode::WorkflowRunEnded);
    }
}
