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
//!   due again at once for any worker ([`UnhostedWakeUps`]); a wake-up whose
//!   child was killed and whose exit was not seen is left to the reaper.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::Notify;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use super::child_exits::{settle_wake_up_exit_share, Dispatched};
use super::confirmations::{dispatch_confirmation, Confirmation};
use crate::telemetry::worker::WorkerTelemetry;
use crate::worker::cancel_router::WakeUpFenceKey;
use crate::worker::children::WakeUpSeats;
use crate::worker::claim_pass::PreparedBegunWakeUp;
use crate::worker::executor::protocol::WakeUpEndNotWrittenFrame;
use crate::worker::executor::slots::{
    wake_up_end, ChildOfRun, ExecutionMode, NotRunCause, SubmittedWakeUp, WakeUpEnd,
    WakeUpExitShare, WakeUpSettlement,
};
use crate::worker::worker::{WorkerCoordinator, WorkerCoordinatorError};
use crate::workflow_engine::wake_up::WakeUpReleaseOutcome;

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

/// What the dispatch of wake-ups shares with the tasks that settle them.
#[derive(Clone)]
pub(super) struct WakeUpDispatch {
    pub(super) coordinator: Arc<WorkerCoordinator>,
    pub(super) seats: WakeUpSeats,
    pub(super) dispatched: Arc<Dispatched>,
    /// Notified when the end of a wake-up came back from its pool: a seat
    /// may be free.
    pub(super) freed: Arc<Notify>,
    pub(super) unhosted: Arc<Mutex<UnhostedWakeUps>>,
    /// The tasks that settle the ends, waited for at the stop.
    pub(super) tasks: TaskTracker,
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
    pub(super) freed: Arc<Notify>,
    pub(super) tasks: TaskTracker,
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
    let _task = dispatch.tasks.spawn(settle_wake_up(
        dispatch.clone(),
        wake_up,
        submitted,
        dispatched_at,
    ));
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
    #[cfg(test)]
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
    let after = settle_end(&dispatch, &wake_up, end).await;
    #[cfg(test)]
    super::forget_hold::before_forget(&wake_up.workflow_name, wake_up.workflow_run_id).await;
    #[cfg(test)]
    super::seat_notify_probe::before_forget(
        super::seat_notify_probe::SettlePath::WakeUp,
        &wake_up.workflow_name,
        wake_up.workflow_run_id,
        &dispatch.dispatched,
    )
    .await;
    after_settled(&dispatch, wake_up, after);
}

/// Acts on `after`, what the settle of the end of `wake_up` left: forgets a
/// settled wake-up; dispatches the confirmation of a kept one.
pub(super) fn after_settled(
    dispatch: &WakeUpDispatch,
    wake_up: PreparedBegunWakeUp,
    after: AfterWakeUp,
) {
    match after {
        AfterWakeUp::Settled => forget_settled(dispatch, wake_up.workflow_run_id),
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
/// released, and wakes the claim loop: the claim skipped the run while this
/// worker held it ([`ClaimWakeUpsRequest::runs_held_by_worker`]), and its
/// entry may be due now.
///
/// [`ClaimWakeUpsRequest::runs_held_by_worker`]: crate::broker::claims::ClaimWakeUpsRequest::runs_held_by_worker
pub(super) fn forget_settled(dispatch: &WakeUpDispatch, run: Uuid) {
    dispatch.dispatched.wake_ups.forget(run);
    dispatch.coordinator.note_wake_up_run_forgotten(run);
    dispatch.freed.notify_one();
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
) -> AfterWakeUp {
    match end {
        WakeUpEnd::Ended(_committed_by_the_child) => AfterWakeUp::Settled,
        WakeUpEnd::EndNotWritten(not_written) => {
            write_not_written(&dispatch.coordinator, wake_up, &not_written).await;
            AfterWakeUp::Settled
        }
        WakeUpEnd::LostWithChild(share) => settle_exit(dispatch, &share).await,
        WakeUpEnd::NotDispatched(cause) => {
            release_unhosted(dispatch, wake_up, cause).await;
            AfterWakeUp::Settled
        }
        WakeUpEnd::EndUnknown { pid } => {
            tracing::error!(
                workflow_run_id = %wake_up.workflow_run_id,
                wake_up_generation = wake_up.claim_generation,
                pid = pid.get(),
                "the child of the wake-up was killed and its exit was not seen; it may still run \
                 the wake-up, so nothing is written, and the reaper releases its entry once the \
                 worker is declared dead"
            );
            AfterWakeUp::Settled
        }
        WakeUpEnd::NotBegun => panic!(
            "the begun wake-up of workflow run {} (generation {}) ended as not begun",
            wake_up.workflow_run_id, wake_up.claim_generation
        ),
    }
}

/// Writes the end that the child of `wake_up` could not commit. A failed
/// write is logged with its cause.
async fn write_not_written(
    coordinator: &WorkerCoordinator,
    wake_up: &PreparedBegunWakeUp,
    not_written: &WakeUpEndNotWrittenFrame,
) {
    tracing::warn!(
        workflow_run_id = %wake_up.workflow_run_id,
        wake_up_generation = wake_up.claim_generation,
        detail = not_written.detail.as_str(),
        "the child could not commit the end of the wake-up ({}); the worker writes it",
        not_written.detail.as_str()
    );
    if let Err(error) = coordinator
        .write_wake_up_end_not_written(wake_up, not_written)
        .await
    {
        log_left_to_the_reaper(key_of(wake_up), &error);
    }
}

/// Settles the exit of a child of a wake-up (`share`); a wake-up lost in a
/// reused child is kept for its fresh confirmation.
async fn settle_exit(dispatch: &WakeUpDispatch, share: &WakeUpExitShare) -> AfterWakeUp {
    let settlement =
        settle_wake_up_exit_share(&dispatch.coordinator, &dispatch.dispatched, share).await;
    match settlement {
        WakeUpSettlement::KeptForFreshConfirmation {
            new_claim_generation,
        } => AfterWakeUp::KeptForConfirmation {
            generation: new_claim_generation,
        },
        WakeUpSettlement::Released(_)
        | WakeUpSettlement::NotKept(_)
        | WakeUpSettlement::NotWritten => AfterWakeUp::Settled,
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

/// Counts the release `released` of the wake-up `key` that no child took for
/// `cause`.
///
/// # Panics
///
/// When the release statement answers `Defect` (a newer generation of the
/// run began, or another worker holds this generation): this worker held
/// the claim and no child had the wake-up.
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
    match released {
        Ok(
            WakeUpReleaseOutcome::Released
            | WakeUpReleaseOutcome::Suspended
            | WakeUpReleaseOutcome::Quarantined,
        ) => unhosted.release_applied += 1,
        Ok(
            WakeUpReleaseOutcome::AlreadyEnded
            | WakeUpReleaseOutcome::LostClaim
            | WakeUpReleaseOutcome::WakeUpAbsent
            | WakeUpReleaseOutcome::RunAbsent,
        ) => unhosted.not_held += 1,
        Ok(WakeUpReleaseOutcome::Defect) => panic!(
            "the unhosted release of the wake-up of workflow run {} ({cause:?}) answered Defect: \
             a newer generation began or another worker holds this one, yet no child had the \
             wake-up",
            key.workflow_run_id
        ),
        Err(error) => {
            log_left_to_the_reaper(key, &error);
            unhosted.left_to_the_reaper += 1;
        }
    }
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
