//! The begun wake-ups of a worker: their dispatch to a seat of its
//! children, and the settlement of each end.
//!
//! - The claim loop claims and begins wake-ups strictly into the free seats
//!   of each budget (zero prefetch) and dispatches each at once
//!   ([`dispatch_wake_up`]): the worker builds its run frame (its begin, its
//!   workflow code, the timing of the wake-up policy) and submits it to the
//!   pool of the budget that claimed it, which counts it against its free
//!   seats from then on. A wake-up of a fresh confirmation goes to a fresh
//!   isolated child.
//! - Each dispatched wake-up has one task that settles its end: an end that
//!   the child committed is noted in the wake-up probation; an end that the
//!   child could not commit is written by the worker; a wake-up whose child
//!   exited is settled once with every occupant of the exit
//!   ([`settle_wake_up_exit_share`]), and a wake-up kept for its fresh
//!   confirmation is begun again and dispatched to a fresh child; a wake-up
//!   that never reached a child (the stop of the pools) is released
//!   unhosted, due again at once for any worker ([`UnhostedWakeUps`]); a
//!   wake-up whose child was killed and whose exit was not seen is left to
//!   the reaper.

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
use crate::catalog::SeatEndCode;
use crate::worker::children::WakeUpSeats;
use crate::worker::claim_pass::PreparedBegunWakeUp;
use crate::worker::executor::protocol::{WakeUpEndNotWrittenFrame, WakeUpEndedFrame};
use crate::worker::executor::slots::{
    wake_up_end, ChildOfRun, ExecutionClass, NotRunCause, SubmittedWakeUp, WakeUpEnd,
    WakeUpExitShare, WakeUpSettlement,
};
use crate::worker::worker::{KeptWakeUpBegin, WorkerCoordinator, WorkerCoordinatorError};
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
}

/// How a worker serves wake-ups.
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
}

/// Dispatches the begun `wake_up` that the budget `budget` claimed to a
/// seat of that budget on the child `child`, and starts the task that
/// settles its end.
pub(super) fn dispatch_wake_up(
    dispatch: &WakeUpDispatch,
    budget: ExecutionClass,
    wake_up: PreparedBegunWakeUp,
    child: ChildOfRun,
) {
    let frame = dispatch.coordinator.wake_up_frame(&wake_up);
    dispatch.dispatched.wake_ups.keep(wake_up.clone());
    let submitted = dispatch.seats.submit(budget, frame, child);
    let _task = dispatch
        .tasks
        .spawn(settle_wake_up(dispatch.clone(), wake_up, submitted));
}

/// What the worker does after the end of a wake-up was settled.
enum AfterWakeUp {
    Settled,
    /// The wake-up was kept and begun again for its fresh confirmation: it
    /// runs alone in a fresh child.
    FreshConfirmation(PreparedBegunWakeUp),
}

/// Waits for the end of the submitted `wake_up` and settles it; a wake-up
/// begun again for its fresh confirmation is dispatched to a fresh child.
async fn settle_wake_up(
    dispatch: WakeUpDispatch,
    wake_up: PreparedBegunWakeUp,
    submitted: SubmittedWakeUp,
) {
    let end = wake_up_end(submitted).await;
    dispatch.freed.notify_one();
    let after = settle_end(&dispatch, &wake_up, end).await;
    dispatch.dispatched.wake_ups.forget(wake_up.workflow_run_id);
    match after {
        AfterWakeUp::Settled => {}
        AfterWakeUp::FreshConfirmation(kept) => {
            dispatch_wake_up(
                &dispatch,
                ExecutionClass::Isolated,
                kept,
                ChildOfRun::FreshChild,
            );
        }
    }
}

/// Settles `end`, the end of `wake_up`.
async fn settle_end(
    dispatch: &WakeUpDispatch,
    wake_up: &PreparedBegunWakeUp,
    end: WakeUpEnd,
) -> AfterWakeUp {
    match end {
        WakeUpEnd::Ended(ended) => {
            note_ended(&dispatch.coordinator, wake_up, &ended);
            AfterWakeUp::Settled
        }
        WakeUpEnd::EndNotWritten(not_written) => {
            write_not_written(&dispatch.coordinator, wake_up, &not_written).await;
            AfterWakeUp::Settled
        }
        WakeUpEnd::LostWithChild(share) => settle_exit(dispatch, wake_up, &share).await,
        WakeUpEnd::NotDispatched(cause) => {
            release_unhosted(dispatch, wake_up, cause).await;
            AfterWakeUp::Settled
        }
        WakeUpEnd::EndUnknown { pid } => {
            tracing::error!(
                workflow_run_id = %wake_up.workflow_run_id,
                pid = pid.get(),
                "the child of the wake-up was killed and its exit was not seen; it may still run \
                 the wake-up, so nothing is written, and the reaper releases its entry once the \
                 worker is declared dead"
            );
            AfterWakeUp::Settled
        }
    }
}

/// Notes the end that the child of `wake_up` committed.
///
/// # Panics
///
/// When the frame's code is not a seat end code: the frame decode checked
/// it.
fn note_ended(
    coordinator: &WorkerCoordinator,
    wake_up: &PreparedBegunWakeUp,
    ended: &WakeUpEndedFrame,
) {
    let Some(code) = SeatEndCode::from_db_code(ended.ended_how) else {
        panic!(
            "the end frame of the wake-up of workflow run {} names the code {}, which the frame \
             decode checked",
            wake_up.workflow_run_id, ended.ended_how
        );
    };
    coordinator.note_wake_up_ended(wake_up, code);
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
        detail = not_written.detail.as_str(),
        "the child could not commit the end of the wake-up ({}); the worker writes it",
        not_written.detail.as_str()
    );
    if let Err(error) = coordinator
        .write_wake_up_end_not_written(wake_up, not_written)
        .await
    {
        log_left_to_the_reaper(wake_up.workflow_run_id, &error);
    }
}

/// Settles the exit of the child of `wake_up` (`share`), and begins a
/// wake-up kept for its fresh confirmation.
async fn settle_exit(
    dispatch: &WakeUpDispatch,
    wake_up: &PreparedBegunWakeUp,
    share: &WakeUpExitShare,
) -> AfterWakeUp {
    let settlement =
        settle_wake_up_exit_share(&dispatch.coordinator, &dispatch.dispatched, share).await;
    match settlement {
        WakeUpSettlement::KeptForFreshConfirmation {
            new_claim_generation,
        } => begin_kept(&dispatch.coordinator, wake_up, new_claim_generation).await,
        WakeUpSettlement::Released(_)
        | WakeUpSettlement::NotKept(_)
        | WakeUpSettlement::NotWritten => AfterWakeUp::Settled,
    }
}

/// Begins the kept `wake_up` under `new_claim_generation`.
async fn begin_kept(
    coordinator: &WorkerCoordinator,
    wake_up: &PreparedBegunWakeUp,
    new_claim_generation: i64,
) -> AfterWakeUp {
    match coordinator
        .begin_kept_wake_up(wake_up, new_claim_generation)
        .await
    {
        Ok(KeptWakeUpBegin::Begun(kept)) => AfterWakeUp::FreshConfirmation(kept),
        Ok(KeptWakeUpBegin::NothingToRun(outcome)) => {
            tracing::info!(
                workflow_run_id = %wake_up.workflow_run_id,
                outcome = ?outcome,
                "the wake-up kept for its fresh confirmation has nothing to run"
            );
            AfterWakeUp::Settled
        }
        Err(error) => {
            log_left_to_the_reaper(wake_up.workflow_run_id, &error);
            AfterWakeUp::Settled
        }
    }
}

/// Releases unhosted the `wake_up` that no child took for `cause`, and
/// counts the release.
///
/// # Panics
///
/// When the release statement answers `Defect` (a newer generation of the
/// run began, or another worker holds this generation): this worker began
/// the wake-up and no child had it.
async fn release_unhosted(
    dispatch: &WakeUpDispatch,
    wake_up: &PreparedBegunWakeUp,
    cause: NotRunCause,
) {
    let run = wake_up.workflow_run_id;
    let released = dispatch.coordinator.release_unhosted_wake_up(wake_up).await;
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
            "the unhosted release of the begun wake-up of workflow run {run} ({cause:?}) answered \
             Defect: a newer generation began or another worker holds this one, yet no child had \
             the wake-up"
        ),
        Err(error) => {
            log_left_to_the_reaper(run, &error);
            unhosted.left_to_the_reaper += 1;
        }
    }
}

/// Logs a wake-up end that the worker could not write: its sends were
/// refused for good, or the worker stops by the liveness rule (the end was
/// held for `T_self`, or did not fit the held end store).
fn log_left_to_the_reaper(run: Uuid, error: &WorkerCoordinatorError) {
    tracing::error!(
        workflow_run_id = %run,
        %error,
        "the end of the wake-up of workflow run {run} was not written ({error}); the reaper \
         releases its entry once the worker is declared dead"
    );
}
