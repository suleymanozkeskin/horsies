//! The fresh-process confirmations of a serving worker: the wake-up after a
//! loss in a reused child (seat end 16), claimed by this worker (the record
//! of the run's last begun wake-up has seat end 16) or kept by it at the
//! loss. A confirmation runs alone in a fresh isolated child, and is begun
//! only once that child is ready ([`BeginOnReady`]). One that reaches no
//! child (no isolated pool, the stop or the failure of the pools), begun or
//! not, is released with no wake-up record, due at once on the `ISOLATED`
//! route of its run ([`WorkerCoordinator::release_unreached_confirmation`]), or
//! on the declared one when the run is about to end.
//!
//! The code-16 record stays the run's last record, so any worker that claims
//! the run next starts it alone in a fresh isolated child, which a worker with
//! shared children only starts on demand:
//! isolation is never traded for progress.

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

use super::child_exits::Dispatched;
use super::freed_seats::LeftOfRun;
use super::wake_ups::{
    after_settled, count_release, count_steps_of_end, forget_settled, log_left_to_the_reaper,
    record_of, settle_end, withdraw_version_of, WakeUpDispatch,
};
use crate::worker::cancel_router::WakeUpFenceKey;
use crate::worker::claim_pass::PreparedBegunWakeUp;
use crate::worker::executor::slots::{
    wake_up_end, BeginOnReady, ConfirmationBegin, ConfirmationBeginFuture, NotRunCause,
    SubmittedWakeUp, WakeUpEnd,
};
use crate::worker::held_ends::EndSubject;
use crate::worker::worker::{KeptWakeUpBegin, WorkerCoordinator, WorkerCoordinatorError};
use perennial_core_store::broker::claims::ClaimedWakeUp;

/// A fresh-process confirmation that this worker holds and has not begun.
#[derive(Debug, Clone)]
pub(super) enum Confirmation {
    /// Claimed by this worker: the record of the run's last begun wake-up
    /// has seat end 16.
    Claimed(ClaimedWakeUp),
    /// Kept by this worker at the loss of `lost` in a reused child, under
    /// the new claim generation `generation`.
    Kept {
        lost: PreparedBegunWakeUp,
        generation: i64,
    },
}

impl Confirmation {
    /// The run and the generation that name the wake-up.
    fn key(&self) -> WakeUpFenceKey {
        WakeUpFenceKey::new(self.workflow_run_id(), self.claim_generation())
    }

    fn workflow_run_id(&self) -> Uuid {
        match self {
            Self::Claimed(claimed) => claimed.workflow_run_id,
            Self::Kept { lost, .. } => lost.workflow_run_id,
        }
    }

    fn retention_class_id(&self) -> i16 {
        match self {
            Self::Claimed(claimed) => claimed.retention_class_id,
            Self::Kept { lost, .. } => lost.retention_class_id,
        }
    }

    fn claim_generation(&self) -> i64 {
        match self {
            Self::Claimed(claimed) => claimed.claim_generation,
            Self::Kept { generation, .. } => *generation,
        }
    }

    /// Begins the confirmation on the begin statement of its claim.
    async fn begin(
        &self,
        coordinator: &WorkerCoordinator,
    ) -> Result<KeptWakeUpBegin, WorkerCoordinatorError> {
        match self {
            Self::Claimed(claimed) => coordinator.begin_claimed_confirmation(claimed).await,
            Self::Kept { lost, generation } => {
                coordinator.begin_kept_wake_up(lost, *generation).await
            }
        }
    }
}

/// The begun wake-up of a confirmation, once its begin began it: shared by
/// the begin, which the slot runs, and the task that settles its end.
type BegunCell = Arc<Mutex<Option<PreparedBegunWakeUp>>>;

/// Holds the confirmation `confirmation` and submits it to the isolated
/// pool, whose slot begins it once its fresh child is ready; starts the task
/// that settles its end ([`settle_confirmation`]).
pub(super) fn dispatch_confirmation(dispatch: &WakeUpDispatch, confirmation: Confirmation) {
    let run = confirmation.workflow_run_id();
    match &confirmation {
        Confirmation::Claimed(_) => dispatch.dispatched.wake_ups.hold_unbegun(run),
        // The lost wake-up stays kept until its confirmation begins.
        Confirmation::Kept { .. } => {}
    }
    let dispatched_at = tokio::time::Instant::now();
    let cell: BegunCell = Arc::new(Mutex::new(None));
    let begin = begin_on_ready(
        Arc::clone(&dispatch.coordinator),
        Arc::clone(&dispatch.dispatched),
        confirmation.clone(),
        Arc::clone(&cell),
    );
    let submitted = dispatch.seats.submit_confirmation(begin);
    dispatch.tasks.spawn(
        EndSubject::WakeUp(run),
        settle_confirmation(
            dispatch.clone(),
            confirmation,
            cell,
            submitted,
            dispatched_at,
        ),
    );
}

/// The begin of `confirmation` that its slot runs on the ready fresh child:
/// a begun confirmation is held in `dispatched` in the place of what this
/// worker held for its run, noted in `cell`, and gives its run frame.
fn begin_on_ready(
    coordinator: Arc<WorkerCoordinator>,
    dispatched: Arc<Dispatched>,
    confirmation: Confirmation,
    cell: BegunCell,
) -> BeginOnReady {
    let key = confirmation.key();
    let begin = move || -> ConfirmationBeginFuture {
        Box::pin(async move {
            match confirmation.begin(&coordinator).await {
                Ok(KeptWakeUpBegin::Begun(begun)) => {
                    match &confirmation {
                        Confirmation::Claimed(_) => dispatched.wake_ups.begun(begun.clone()),
                        Confirmation::Kept { .. } => {
                            dispatched.wake_ups.replace_with_kept(begun.clone());
                        }
                    }
                    let frame = coordinator.wake_up_frame(&begun);
                    *cell.lock().unwrap_or_else(PoisonError::into_inner) = Some(begun);
                    ConfirmationBegin::Begun(Box::new(frame))
                }
                Ok(KeptWakeUpBegin::NothingToRun(outcome)) => {
                    tracing::info!(
                        workflow_run_id = %key.workflow_run_id,
                        wake_up_generation = key.claim_generation,
                        outcome = ?outcome,
                        "the fresh-process confirmation has nothing to run"
                    );
                    ConfirmationBegin::NotBegun
                }
                Err(error) => {
                    log_left_to_the_reaper(key, &error);
                    ConfirmationBegin::NotBegun
                }
            }
        })
    };
    BeginOnReady::new(key.workflow_run_id, Box::new(begin))
}

/// Waits for the end of the submitted `confirmation` and settles it: a
/// confirmation that reached no child, begun or not, is released with no
/// wake-up record ([`release_unreached`]); a begun one that reached its child
/// is settled as every begun wake-up. The freed seat is notified only by
/// [`forget_settled`], after the run is forgotten: a claim loop that wakes
/// earlier would see the run still held.
///
/// # Panics
///
/// When a child ended a confirmation that was never begun: the slot sends
/// the run frame only after the begin.
async fn settle_confirmation(
    dispatch: WakeUpDispatch,
    confirmation: Confirmation,
    cell: BegunCell,
    submitted: SubmittedWakeUp,
    dispatched_at: tokio::time::Instant,
) {
    let end = wake_up_end(submitted).await;
    #[cfg(any(test, feature = "test-support"))]
    before_confirmation_end_write(&cell, &dispatch.dispatched).await;
    let run = confirmation.workflow_run_id();
    let begun = cell.lock().unwrap_or_else(PoisonError::into_inner).take();
    match (end, begun) {
        (WakeUpEnd::NotBegun, _) => {
            forget_settled(&dispatch, run, LeftOfRun::MaybeADueWakeUp);
        }
        (WakeUpEnd::NotDispatched(cause), _begun_or_not) => {
            release_unreached(&dispatch, &confirmation, cause).await;
            forget_settled(&dispatch, run, LeftOfRun::MaybeADueWakeUp);
        }
        (WakeUpEnd::CodeMissing, Some(begun)) => {
            withdraw_version_of(&dispatch, &begun);
            let cause = NotRunCause::NoChildOfItsKind;
            release_unreached(&dispatch, &confirmation, cause).await;
            forget_settled(&dispatch, run, LeftOfRun::MaybeADueWakeUp);
        }
        (end, Some(begun)) => {
            dispatch
                .telemetry
                .wake_up_ended(&end, &begun, dispatched_at);
            let record = record_of(&begun);
            let settled = settle_end(&dispatch, &begun, end).await;
            #[cfg(any(test, feature = "test-support"))]
            super::seat_notify_probe::before_forget(
                super::seat_notify_probe::SettlePath::WakeUpConfirmation,
                &begun.workflow_name,
                begun.workflow_run_id,
                &dispatch.dispatched,
            )
            .await;
            after_settled(&dispatch, begun, &settled);
            count_steps_of_end(&dispatch, record, settled.steps).await;
        }
        (
            end @ (WakeUpEnd::Ended(_)
            | WakeUpEnd::EndNotWritten(_)
            | WakeUpEnd::CodeMissing
            | WakeUpEnd::LostWithChild(_)
            | WakeUpEnd::EndUnknown { .. }),
            None,
        ) => panic!(
            "a child ended the fresh-process confirmation of workflow run {run}, which was \
             never begun: {end:?}"
        ),
    }
}

/// Holds the settle task of a begun confirmation before its end write when a
/// test armed a [`super::seat_notify_probe::SettlePath::WakeUpConfirmation`]
/// hold for its workflow.
#[cfg(any(test, feature = "test-support"))]
async fn before_confirmation_end_write(cell: &BegunCell, dispatched: &Arc<Dispatched>) {
    let target = cell
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .map(|begun| (begun.workflow_name.clone(), begun.workflow_run_id));
    if let Some((workflow_name, run)) = target {
        super::seat_notify_probe::before_end_write(
            super::seat_notify_probe::SettlePath::WakeUpConfirmation,
            &workflow_name,
            run,
            dispatched,
        )
        .await;
    }
}

/// Releases `confirmation`, which no child took for `cause`, with no wake-up
/// record; counts the release.
async fn release_unreached(
    dispatch: &WakeUpDispatch,
    confirmation: &Confirmation,
    cause: NotRunCause,
) {
    let key = confirmation.key();
    tracing::info!(
        workflow_run_id = %key.workflow_run_id,
        wake_up_generation = key.claim_generation,
        cause = ?cause,
        "the fresh-process confirmation reached no fresh isolated child ({cause:?}); the worker \
         releases its claim with no record, so that it waits on its ISOLATED route"
    );
    let released = dispatch
        .coordinator
        .release_unreached_confirmation(
            key.workflow_run_id,
            confirmation.retention_class_id(),
            key.claim_generation,
        )
        .await;
    count_release(dispatch, key, cause, released);
}
