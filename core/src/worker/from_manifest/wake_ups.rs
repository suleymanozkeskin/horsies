//! The begun wake-ups of a worker: their dispatch to a seat of its
//! children, and the settlement of each end.
//!
//! - The claim loop claims and begins wake-ups strictly into the free seats
//!   of each budget (zero prefetch) and dispatches each at once
//!   ([`dispatch_wake_up`]): the worker builds its run frame (its begin, its
//!   workflow code, the timing of the wake-up policy) and submits it to the
//!   pool of the budget that claimed it, which counts it against its free
//!   seats from then on. A fresh-process confirmation is not begun by the
//!   claim: it goes to the confirmations of the worker
//!   ([`super::confirmations`]).
//! - Each dispatched wake-up has one task that settles its end: an end that
//!   the child could not commit is written by the worker; a wake-up whose
//!   child exited is settled once with every occupant of the exit
//!   ([`settle_wake_up_exit_share`]), and a wake-up kept for its fresh
//!   confirmation goes to the confirmations of the worker; a wake-up that
//!   never reached a child (the stop of the pools) is released unhosted,
//!   due again at once for any worker and with no wake-up record
//!   ([`UnhostedWakeUps`]); a wake-up whose child was killed ends once the
//!   exit is seen, or at the seat lease bound, and only a worker that stops
//!   before that leaves it to the reaper.
//! - Once the seat is free, that task reads the steps of an end whose frame
//!   has no count from the wake-up record, for the metric of recorded steps
//!   ([`count_steps_of_end`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use uuid::Uuid;

use super::child_exits::{settle_wake_up_exit_share, Dispatched};
use super::confirmations::{dispatch_confirmation, Confirmation};
use super::freed_seats::{FreedSeats, LeftOfRun};
use crate::worker::cancel_router::WakeUpFenceKey;
use crate::worker::children::WakeUpSeats;
use crate::worker::claim_pass::PreparedBegunWakeUp;
use crate::worker::executor::protocol::WakeUpEndNotWrittenFrame;
use crate::worker::executor::slots::{
    wake_up_end, ChildOfRun, NotRunCause, SubmittedWakeUp, WakeUpEnd, WakeUpExitShare,
    WakeUpSettlement,
};
use crate::worker::held_ends::EndSubject;
use crate::worker::telemetry::WorkerTelemetry;
use crate::worker::worker::{VersionWithdrawn, WorkerCoordinator, WorkerCoordinatorError};
use perennial_core_durable::durable::wake_up::WakeUpRecordKey;
use perennial_core_durable::host::running_body::wake_up_report::WakeUpEndedFrame;
use perennial_core_model::catalog::SeatEndCode;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::broker::contract_breach::ContractBreach;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::workflow_engine::unbegun_wake_up::{StepsRecorded, WakeUpReleaseOutcome};

/// What the worker did with the begun wake-ups that no child took (the
/// stop or the failure of the pools), each released unhosted: its run is
/// due again at once for any worker.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UnhostedWakeUps {
    /// The release applied: the entry left this worker's claim (back to
    /// waiting, or settled by the release statement).
    pub release_applied: usize,
    /// The release found the entry or its run no longer held by this claim
    /// (lost claim, entry or run absent, run ended): nothing was owed.
    pub not_held: usize,
    /// The release statement was refused for good, or held for `T_self`;
    /// the reaper releases the entry once a
    /// peer declares this worker dead.
    pub left_to_the_reaper: usize,
}

impl UnhostedWakeUps {
    /// Counts the release `released` of the wake-up `key` that no child took
    /// for `not_run`. A release that was not written, or that met a run row of
    /// another claim, is logged.
    fn count(
        &mut self,
        key: WakeUpFenceKey,
        not_run: NotRunCause,
        released: Result<WakeUpReleaseOutcome, WorkerCoordinatorError>,
    ) {
        match released {
            Ok(
                WakeUpReleaseOutcome::Released
                | WakeUpReleaseOutcome::Suspended
                | WakeUpReleaseOutcome::Quarantined,
            ) => self.release_applied += 1,
            Ok(
                WakeUpReleaseOutcome::AlreadyEnded
                | WakeUpReleaseOutcome::LostClaim
                | WakeUpReleaseOutcome::WakeUpAbsent
                | WakeUpReleaseOutcome::RunAbsent,
            ) => self.not_held += 1,
            // The release gave the entry back to every worker.
            Ok(WakeUpReleaseOutcome::Defect) => {
                log_run_of_another_claim(key, not_run);
                self.release_applied += 1;
            }
            Err(error) => {
                log_left_to_the_reaper(key, &error);
                self.left_to_the_reaper += 1;
            }
        }
    }
}

/// What the dispatch of wake-ups shares with the tasks that settle them.
#[derive(Clone)]
pub(super) struct WakeUpDispatch {
    pub(super) coordinator: Arc<WorkerCoordinator>,
    pub(super) seats: WakeUpSeats,
    pub(super) dispatched: Arc<Dispatched>,
    /// Notified when the end of a wake-up came back from its pool: a seat
    /// may be free.
    pub(super) freed: Arc<FreedSeats>,
    pub(super) unhosted: Arc<Mutex<UnhostedWakeUps>>,
    /// The tasks that settle the ends, waited for at the stop.
    pub(super) tasks: super::supervision::SettleTasks,
    /// The telemetry of the worker.
    pub(super) telemetry: WorkerTelemetry,
}

/// How a worker serves wake-ups.
#[derive(Clone)]
pub(super) enum WakeUpService {
    /// Its children run its wake-ups.
    Dispatching(WakeUpDispatch),
    /// The worker stopped before it served: it claimed no wake-up.
    NotServed,
}

impl WakeUpService {
    /// The service of a worker whose children give `seats`.
    pub(super) fn of(seats: WakeUpSeats, shared: WakeUpServiceParts) -> Self {
        Self::Dispatching(WakeUpDispatch {
            coordinator: shared.coordinator,
            seats,
            dispatched: shared.dispatched,
            freed: shared.freed,
            unhosted: Arc::new(Mutex::new(UnhostedWakeUps::default())),
            tasks: shared.tasks,
            telemetry: shared.telemetry,
        })
    }

    /// The wake-ups released unhosted until now.
    pub(super) fn unhosted(&self) -> UnhostedWakeUps {
        match self {
            Self::Dispatching(dispatch) => *dispatch
                .unhosted
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
            Self::NotServed => UnhostedWakeUps::default(),
        }
    }
}

/// What the wake-up service shares with the rest of the serve loops.
pub(super) struct WakeUpServiceParts {
    pub(super) coordinator: Arc<WorkerCoordinator>,
    pub(super) dispatched: Arc<Dispatched>,
    pub(super) freed: Arc<FreedSeats>,
    pub(super) tasks: super::supervision::SettleTasks,
    pub(super) telemetry: WorkerTelemetry,
}

/// Dispatches the begun `wake_up` that the budget `budget` claimed to a
/// seat of that budget, and starts the task that settles its end.
pub(super) fn dispatch_wake_up(
    dispatch: &WakeUpDispatch,
    budget: ExecutionMode,
    wake_up: PreparedBegunWakeUp,
) {
    dispatch.dispatched.wake_ups.keep(wake_up.clone());
    let frame = dispatch.coordinator.wake_up_frame(&wake_up);
    let dispatched_at = tokio::time::Instant::now();
    let submitted = dispatch.seats.submit(budget, frame, ChildOfRun::AnyChild);
    dispatch.tasks.spawn(
        EndSubject::WakeUp(wake_up.workflow_run_id),
        settle_wake_up(dispatch.clone(), wake_up, submitted, dispatched_at),
    );
}

/// What the settlement of the end of a wake-up leaves to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SettledEnd {
    pub(super) after: AfterWakeUp,
    pub(super) steps: StepsOfEnd,
    /// What the end left of the run in the queue of the wake-ups.
    pub(super) left: LeftOfRun,
}

impl SettledEnd {
    /// The settlement of a wake-up that is over, with its steps in `steps`. The
    /// next wake-up of its run can be due. Pure.
    const fn over(steps: StepsOfEnd) -> Self {
        Self {
            after: AfterWakeUp::Settled,
            steps,
            left: LeftOfRun::MaybeADueWakeUp,
        }
    }
}

/// Where the metric of recorded steps gets the steps of a settled wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StepsOfEnd {
    /// The metric has the count of the frame, or this worker wrote no end.
    NothingToRead,
    /// Only the wake-up record has them.
    InTheRecord,
}

/// What the worker does after the end of a wake-up was settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AfterWakeUp {
    Settled,
    /// The wake-up was lost in a reused child, and its entry is kept by
    /// this worker under `generation` for its fresh confirmation.
    KeptForConfirmation {
        generation: i64,
    },
}

/// Waits for the end of the submitted `wake_up` and settles it; a wake-up
/// kept for its fresh confirmation goes to the confirmations. The freed seat
/// is notified only by [`forget_settled`], after the run is forgotten: a
/// claim loop that wakes earlier would see the run still held.
async fn settle_wake_up(
    dispatch: WakeUpDispatch,
    wake_up: PreparedBegunWakeUp,
    submitted: SubmittedWakeUp,
    dispatched_at: tokio::time::Instant,
) {
    let end = wake_up_end(submitted).await;
    #[cfg(any(test, feature = "test-support"))]
    super::seat_notify_probe::before_end_write(
        super::seat_notify_probe::SettlePath::WakeUp,
        &wake_up.workflow_name,
        wake_up.workflow_run_id,
        &dispatch.dispatched,
    )
    .await;
    dispatch
        .telemetry
        .wake_up_ended(&end, &wake_up, dispatched_at);
    let record = record_of(&wake_up);
    let settled = settle_end(&dispatch, &wake_up, end).await;
    #[cfg(any(test, feature = "test-support"))]
    super::forget_hold::before_forget(&wake_up.workflow_name, wake_up.workflow_run_id).await;
    #[cfg(any(test, feature = "test-support"))]
    super::seat_notify_probe::before_forget(
        super::seat_notify_probe::SettlePath::WakeUp,
        &wake_up.workflow_name,
        wake_up.workflow_run_id,
        &dispatch.dispatched,
    )
    .await;
    after_settled(&dispatch, wake_up, &settled);
    count_steps_of_end(&dispatch, record, settled.steps).await;
}

/// The key of the record of the begun `wake_up`. Pure.
pub(super) const fn record_of(wake_up: &PreparedBegunWakeUp) -> WakeUpRecordKey {
    WakeUpRecordKey {
        run: WorkflowRunLocation {
            workflow_run_id: wake_up.workflow_run_id,
            retention_class_id: wake_up.retention_class_id,
        },
        wake_up_generation: wake_up.claim_generation,
    }
}

/// Adds the steps of the settled wake-up of `record` to the metric when only
/// the record has them ([`WorkerCoordinator::count_recorded_steps`]). The
/// caller has freed the seat and forgotten the run.
pub(super) async fn count_steps_of_end(
    dispatch: &WakeUpDispatch,
    record: WakeUpRecordKey,
    steps: StepsOfEnd,
) {
    match steps {
        StepsOfEnd::NothingToRead => {}
        StepsOfEnd::InTheRecord => dispatch.coordinator.count_recorded_steps(&[record]).await,
    }
}

/// Acts on `settled`, the settle of the end of `wake_up`: forgets a settled
/// wake-up; dispatches the confirmation of a kept one.
pub(super) fn after_settled(
    dispatch: &WakeUpDispatch,
    wake_up: PreparedBegunWakeUp,
    settled: &SettledEnd,
) {
    match settled.after {
        AfterWakeUp::Settled => forget_settled(dispatch, wake_up.workflow_run_id, settled.left),
        AfterWakeUp::KeptForConfirmation { generation } => dispatch_confirmation(
            dispatch,
            Confirmation::Kept {
                lost: wake_up,
                generation,
            },
        ),
    }
}

/// Forgets `run`, whose wake-up's end was settled or whose claim was
/// released, drains the notices that the release owes (the child of the wake-up
/// does not), and gives its seat back to the claim loop with what the end left
/// of the run: the claim skipped the run while this worker held it
/// ([`ClaimWakeUpsRequest::runs_held_by_worker`]), and its entry may be due now.
///
/// [`ClaimWakeUpsRequest::runs_held_by_worker`]: perennial_core_store::broker::claims::ClaimWakeUpsRequest::runs_held_by_worker
pub(super) fn forget_settled(dispatch: &WakeUpDispatch, run: Uuid, left: LeftOfRun) {
    dispatch.dispatched.wake_ups.forget(run);
    dispatch.coordinator.note_wake_up_run_forgotten(run);
    match left {
        // The release of the wake-up can have armed the next one, or a waiting
        // run at the limit of this one.
        LeftOfRun::MaybeADueWakeUp | LeftOfRun::MaybeADueAttempt => {
            dispatch.coordinator.poke_owed_notices();
        }
        // The write of the end of the run started its own drain.
        LeftOfRun::Nothing => {}
    }
    dispatch.freed.give_back(left);
}

/// Settles `end`, the end of the begun `wake_up`.
///
/// # Panics
///
/// At `NotBegun`: only a confirmation that is not begun yet gives it, and
/// `wake_up` began.
pub(super) async fn settle_end(
    dispatch: &WakeUpDispatch,
    wake_up: &PreparedBegunWakeUp,
    end: WakeUpEnd,
) -> SettledEnd {
    match end {
        WakeUpEnd::Ended(committed_by_the_child) => {
            let steps = steps_of_committed_end(&committed_by_the_child);
            SettledEnd {
                left: LeftOfRun::of_wake_up(&committed_by_the_child),
                ..SettledEnd::over(steps)
            }
        }
        WakeUpEnd::EndNotWritten(not_written) => {
            SettledEnd::over(write_not_written(&dispatch.coordinator, wake_up, &not_written).await)
        }
        WakeUpEnd::LostWithChild(share) => settle_exit(dispatch, &share).await,
        WakeUpEnd::NotDispatched(cause) => {
            release_unhosted(dispatch, wake_up, cause).await;
            SettledEnd::over(StepsOfEnd::NothingToRead)
        }
        WakeUpEnd::CodeMissing => {
            withdraw_version_of(dispatch, wake_up);
            release_unhosted(dispatch, wake_up, NotRunCause::NoChildOfItsKind).await;
            SettledEnd::over(StepsOfEnd::NothingToRead)
        }
        WakeUpEnd::EndUnknown { pid } => {
            tracing::error!(
                workflow_run_id = %wake_up.workflow_run_id,
                wake_up_generation = wake_up.claim_generation,
                pid = pid.get(),
                "the worker stops while the exit of the killed child of the wake-up is not seen; \
                 the child may still run the wake-up, so nothing is written, and the reaper \
                 releases its entry once the worker is declared dead"
            );
            dispatch
                .coordinator
                .note_wake_up_may_still_run(wake_up.workflow_run_id);
            SettledEnd::over(StepsOfEnd::NothingToRead)
        }
        WakeUpEnd::NotBegun => panic!(
            "the begun wake-up of workflow run {} (generation {}) ended as not begun",
            wake_up.workflow_run_id, wake_up.claim_generation
        ),
    }
}

/// Takes no more wake-ups of the workflow version of `wake_up`, whose code a
/// child of this worker does not have, and logs the version once. A deploy in
/// place under a running worker makes such a child: it started after the code
/// changed. A worker of the new or of the old code runs the version.
pub(super) fn withdraw_version_of(dispatch: &WakeUpDispatch, wake_up: &PreparedBegunWakeUp) {
    match dispatch
        .coordinator
        .withdraw_workflow_version(wake_up.workflow_version_id)
    {
        VersionWithdrawn::Now => tracing::error!(
            workflow_run_id = %wake_up.workflow_run_id,
            wake_up_generation = wake_up.claim_generation,
            workflow = %wake_up.workflow_name,
            version = wake_up.workflow_version,
            "a child process of this worker has no code of workflow '{}' version {}, which this \
             worker registered: the code changed under the running worker. The wake-up goes back, \
             and this worker takes no more wake-ups of the version. Restart the worker",
            wake_up.workflow_name,
            wake_up.workflow_version,
        ),
        VersionWithdrawn::Before => {}
    }
}

/// Where the steps of an end that the child committed are: in its frame when
/// the engine counted them, else only in the record. Pure.
fn steps_of_committed_end(frame: &WakeUpEndedFrame) -> StepsOfEnd {
    let Some(ended_how) = SeatEndCode::from_db_code(frame.ended_how) else {
        return StepsOfEnd::NothingToRead;
    };
    match StepsRecorded::at_end(ended_how, frame.steps_recorded) {
        StepsRecorded::Known(_in_the_frame) => StepsOfEnd::NothingToRead,
        StepsRecorded::CountFromJournal => StepsOfEnd::InTheRecord,
    }
}

/// Writes the end that the child of `wake_up` could not commit; gives where
/// its steps are. A failed write is logged with its cause: no record has the
/// steps yet.
async fn write_not_written(
    coordinator: &WorkerCoordinator,
    wake_up: &PreparedBegunWakeUp,
    not_written: &WakeUpEndNotWrittenFrame,
) -> StepsOfEnd {
    tracing::warn!(
        workflow_run_id = %wake_up.workflow_run_id,
        wake_up_generation = wake_up.claim_generation,
        detail = not_written.detail.as_str(),
        "the child could not commit the end of the wake-up ({}); the worker writes it",
        not_written.detail.as_str()
    );
    match coordinator
        .write_wake_up_end_not_written(wake_up, not_written)
        .await
    {
        Ok(_written) => StepsOfEnd::InTheRecord,
        Err(error) => {
            log_left_to_the_reaper(key_of(wake_up), &error);
            StepsOfEnd::NothingToRead
        }
    }
}

/// Settles the exit of a child of a wake-up (`share`); a wake-up lost in a
/// reused child is kept for its fresh confirmation. A dead child reported no
/// steps: only the record has them.
async fn settle_exit(dispatch: &WakeUpDispatch, share: &WakeUpExitShare) -> SettledEnd {
    let settlement =
        settle_wake_up_exit_share(&dispatch.coordinator, &dispatch.dispatched, share).await;
    match settlement {
        WakeUpSettlement::KeptForFreshConfirmation {
            new_claim_generation,
        } => SettledEnd {
            after: AfterWakeUp::KeptForConfirmation {
                generation: new_claim_generation,
            },
            ..SettledEnd::over(StepsOfEnd::InTheRecord)
        },
        // An answer that this write changed nothing leaves the record to an
        // earlier write, whose reply was lost.
        WakeUpSettlement::Released(_) | WakeUpSettlement::NotKept(_) => {
            SettledEnd::over(StepsOfEnd::InTheRecord)
        }
        WakeUpSettlement::NotWritten => SettledEnd::over(StepsOfEnd::NothingToRead),
    }
}

/// Releases unhosted the `wake_up` that no child took for `cause`, and
/// counts the release ([`count_release`]).
async fn release_unhosted(
    dispatch: &WakeUpDispatch,
    wake_up: &PreparedBegunWakeUp,
    cause: NotRunCause,
) {
    let released = dispatch.coordinator.release_unhosted_wake_up(wake_up).await;
    count_release(dispatch, key_of(wake_up), cause, released);
}

/// The run and the generation that name `wake_up`. Pure.
fn key_of(wake_up: &PreparedBegunWakeUp) -> WakeUpFenceKey {
    WakeUpFenceKey::new(wake_up.workflow_run_id, wake_up.claim_generation)
}

/// Counts the release `released` of the wake-up `key` that no child took
/// for `cause` ([`UnhostedWakeUps::count`]).
pub(super) fn count_release(
    dispatch: &WakeUpDispatch,
    key: WakeUpFenceKey,
    cause: NotRunCause,
    released: Result<WakeUpReleaseOutcome, WorkerCoordinatorError>,
) {
    let mut unhosted = dispatch
        .unhosted
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    unhosted.count(key, cause, released);
}

/// Logs that the row of the run of `key` shows another claim than the one that this worker
/// held for a wake-up that no child took for `not_run`.
fn log_run_of_another_claim(key: WakeUpFenceKey, not_run: NotRunCause) {
    let breach = ContractBreach::impossible(
        format!("workflow run {}", key.workflow_run_id),
        "its row shows a newer wake-up generation than its claim, or another worker at it",
    );
    tracing::error!(
        workflow_run_id = %key.workflow_run_id,
        wake_up_generation = key.claim_generation,
        %not_run,
        cause = %breach,
        "the released claim of a wake-up does not fit its run ({breach}); any worker claims the \
         run again",
    );
}

/// Logs an end of the wake-up `key` that the worker could not write: its
/// sends were refused for good, or the worker stops by the liveness rule (the
/// end was held for `T_self`, or did not fit the held end store).
pub(super) fn log_left_to_the_reaper(key: WakeUpFenceKey, error: &WorkerCoordinatorError) {
    let run = key.workflow_run_id;
    tracing::error!(
        workflow_run_id = %run,
        wake_up_generation = key.claim_generation,
        %error,
        "the end of the wake-up of workflow run {run} was not written ({error}); the reaper \
         releases its entry once the worker is declared dead"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_store::test_support::LogCapture;

    /// The release gives the entry of such a run back, so the worker counts it
    /// and goes on with its other runs.
    #[test]
    fn a_release_that_meets_a_run_row_of_another_claim_is_logged_and_counted() {
        let key = WakeUpFenceKey::new(Uuid::from_u128(7), 3);
        let capture = LogCapture::new();
        let mut unhosted = UnhostedWakeUps::default();
        {
            let _guard = capture.set_default();
            let released = Ok(WakeUpReleaseOutcome::Defect);
            unhosted.count(key, NotRunCause::PoolStopping, released);
        }

        let counted = UnhostedWakeUps {
            release_applied: 1,
            ..UnhostedWakeUps::default()
        };
        assert_eq!(unhosted, counted);
        let lines =
            capture.lines_starting(tracing::Level::ERROR, "the released claim of a wake-up");
        assert!(
            lines
                .iter()
                .any(|line| line.message.contains(&key.workflow_run_id.to_string())),
            "{lines:?}"
        );
    }
}
