//! The fresh-process confirmations of task attempts in a serving worker:
//! the retry of an attempt lost in a reused child (the superseded row of the
//! attempt it replaces holds seat end 16), claimed by this worker. A
//! confirmation runs alone in a fresh isolated child, and is begun only
//! once that child is ready, the same form as the confirmation of a wake-up
//! (`super::confirmations`):
//!
//! - one that reaches no child (no isolated pool, a full queue, the stop or
//!   the failure of the pools) was never begun, and its claim is released
//!   with no attempt row, due at once on its route, so the code-16 row stays
//!   the rule of its next claim;
//! - one that its begin began is settled as every dispatched attempt: its
//!   own end through the outcome writer, the exit of its child through the
//!   one settlement of that exit.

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

use super::child_exits::{settle_exit_share, Dispatched, DispatchedAttempt};
use super::claimed::{claimed_task_of, options_of, QueueNames};
use super::serve::{log_settlement, offer_lost_span};
use crate::worker::children::{attempt_end, WorkerChildren};
use crate::worker::claim_pass::AttemptConfirmation;
use crate::worker::executor::handler_child::WorkerEndedSpans;
use crate::worker::executor::protocol::TaskInputText;
use crate::worker::executor::slots::{
    watched_placement, AttemptBegin, AttemptBeginFuture, AttemptBeginOnReady,
    AttemptConfirmationRun, AttemptEnd, ClaimedTask, NotRunCause, OutcomeWriter, PlacementReceipt,
    Submitted,
};
use crate::worker::held_ends::HeldEnds;
use crate::worker::worker::{AttemptConfirmationBegin, WorkerCoordinator};

/// What the dispatch of a task confirmation reads of the serve loop.
pub(super) struct ConfirmationServing<'a> {
    pub(super) coordinator: &'a Arc<WorkerCoordinator>,
    pub(super) writer: &'a OutcomeWriter,
    pub(super) children: &'a WorkerChildren,
    pub(super) held_ends: &'a HeldEnds,
    pub(super) queue_names: &'a QueueNames,
    pub(super) attempts: &'a TaskTracker,
    pub(super) dispatched: &'a Arc<Dispatched>,
    pub(super) freed: &'a Arc<Notify>,
    /// Where the facts of the span of an attempt that the worker ended go.
    pub(super) ended_spans: &'a WorkerEndedSpans,
}

/// What the begin and the settle of one task confirmation own.
#[derive(Clone)]
struct ConfirmationPaths {
    coordinator: Arc<WorkerCoordinator>,
    writer: OutcomeWriter,
    queue_names: QueueNames,
    dispatched: Arc<Dispatched>,
    freed: Arc<Notify>,
    ended_spans: WorkerEndedSpans,
}

/// The claimed task of a confirmation, once its begin began it: shared by
/// the begin, which the slot runs, and the task that settles its end.
type BegunCell = Arc<Mutex<Option<ClaimedTask>>>;

/// Submits the task confirmation `confirmation` to the isolated pool, whose
/// slot begins it once its fresh child is ready, and starts the task that
/// settles its end ([`settle_confirmation`]).
pub(super) fn dispatch_attempt_confirmation(
    serving: &ConfirmationServing<'_>,
    confirmation: AttemptConfirmation,
) {
    let paths = ConfirmationPaths {
        coordinator: Arc::clone(serving.coordinator),
        writer: serving.writer.clone(),
        queue_names: serving.queue_names.clone(),
        dispatched: Arc::clone(serving.dispatched),
        freed: Arc::clone(serving.freed),
        ended_spans: serving.ended_spans.clone(),
    };
    let cell: BegunCell = Arc::new(Mutex::new(None));
    let read = &confirmation.read;
    let run = AttemptConfirmationRun {
        task_id: read.claimed.task_run_id,
        claim_generation: read.claimed.claim_generation,
        options: options_of(&read.options_encoded),
        log: confirmation.read.log(),
        input: TaskInputText::new(confirmation.input.clone()),
        begin: begin_on_ready(paths.clone(), confirmation.clone(), Arc::clone(&cell)),
    };
    serving
        .coordinator
        .hold_claim(run.task_id, run.claim_generation);
    let (watch, receipt) = watched_placement(serving.held_ends);
    let submitted = serving.children.submit_confirmation_watched(run, watch);
    let _task = serving.attempts.spawn(settle_confirmation(
        paths,
        confirmation,
        cell,
        submitted,
        receipt,
    ));
}

/// The begin of `confirmation` that its slot runs on the ready fresh child:
/// a begun attempt is kept in the dispatched attempts (an exit of its child
/// settles it), noted in `cell`, and gives its claimed task.
fn begin_on_ready(
    paths: ConfirmationPaths,
    confirmation: AttemptConfirmation,
    cell: BegunCell,
) -> AttemptBeginOnReady {
    let begin = move || -> AttemptBeginFuture {
        Box::pin(async move {
            let id = confirmation.read.claimed.task_run_id;
            let log = confirmation.read.log();
            paths.coordinator.release_held_claim(id);
            match paths
                .coordinator
                .begin_attempt_confirmation(&confirmation)
                .await
            {
                Ok(AttemptConfirmationBegin::Begun(attempt)) => {
                    let task = claimed_task_of(&attempt, &paths.queue_names);
                    paths.dispatched.attempts.keep(DispatchedAttempt {
                        attempt,
                        task: task.clone(),
                    });
                    *cell.lock().unwrap_or_else(PoisonError::into_inner) = Some(task.clone());
                    AttemptBegin::Begun(Box::new(task))
                }
                Ok(AttemptConfirmationBegin::StoppedBeforeLaunch { write }) => {
                    tracing::info!(
                        task_run_id = %id,
                        attempt = log.attempt.get(),
                        workflow_run_id = log.step.run_field(),
                        step_seq = log.step.seq_field(),
                        trace_id = log.trace_id.log_field(),
                        write = ?write,
                        "the fresh-process confirmation was stopped before its launch"
                    );
                    AttemptBegin::NotBegun
                }
                Ok(AttemptConfirmationBegin::NotBegun(outcome)) => {
                    tracing::info!(
                        task_run_id = %id,
                        attempt = log.attempt.get(),
                        workflow_run_id = log.step.run_field(),
                        step_seq = log.step.seq_field(),
                        trace_id = log.trace_id.log_field(),
                        outcome = ?outcome,
                        "the fresh-process confirmation of the attempt has nothing to run"
                    );
                    AttemptBegin::NotBegun
                }
                Err(error) => {
                    tracing::warn!(
                        task_run_id = %id,
                        attempt = log.attempt.get(),
                        workflow_run_id = log.step.run_field(),
                        step_seq = log.step.seq_field(),
                        trace_id = log.trace_id.log_field(),
                        %error,
                        "the begin of the fresh-process confirmation failed ({error}); its entry \
                         is left to its claim lease"
                    );
                    AttemptBegin::NotBegun
                }
            }
        })
    };
    AttemptBeginOnReady::new(Box::new(begin))
}

/// Waits for the end of the submitted `confirmation` and settles it: one
/// that reached no child is released with no attempt row; a begun one is
/// settled as every dispatched attempt. The placement (with its hand-over
/// of the held ends) is kept until the end is written.
///
/// # Panics
///
/// When a child ended a confirmation that was never begun: the slot sends
/// the run frame only after the begin.
async fn settle_confirmation(
    paths: ConfirmationPaths,
    confirmation: AttemptConfirmation,
    cell: BegunCell,
    submitted: Submitted,
    receipt: PlacementReceipt,
) {
    let (placement, end) = tokio::join!(receipt.placement(), attempt_end(submitted));
    let id = confirmation.read.claimed.task_run_id;
    #[cfg(test)]
    super::seat_notify_probe::before_end_write(
        super::seat_notify_probe::SettlePath::Confirmation,
        &confirmation.read.claimed.task_name,
        id,
        &paths.dispatched,
    )
    .await;
    let begun = cell.lock().unwrap_or_else(PoisonError::into_inner).take();
    match (end, begun) {
        (AttemptEnd::NotBegun, _) => {}
        (AttemptEnd::NotDispatched(cause), None) => {
            release_unbegun(&paths, &confirmation, cause).await;
        }
        (AttemptEnd::LostWithChild(share), Some(task)) => {
            let (settlement, decision) =
                settle_exit_share(&paths.coordinator, &paths.dispatched, &share).await;
            offer_lost_span(&paths.ended_spans, &task, &placement.placement(), decision);
            log_settlement(&task, settlement);
        }
        (
            own @ (AttemptEnd::NotDispatched(_)
            | AttemptEnd::Result { .. }
            | AttemptEnd::TimedOut { .. }
            | AttemptEnd::EndUnknown { .. }
            | AttemptEnd::ReleasedAtDrain { .. }
            | AttemptEnd::Cancelled(_)
            | AttemptEnd::ClaimLost(_)),
            Some(task),
        ) => {
            let settlement = paths.writer.settle(&task, own).await;
            log_settlement(&task, settlement);
        }
        (
            end @ (AttemptEnd::Result { .. }
            | AttemptEnd::TimedOut { .. }
            | AttemptEnd::LostWithChild(_)
            | AttemptEnd::EndUnknown { .. }
            | AttemptEnd::ReleasedAtDrain { .. }
            | AttemptEnd::Cancelled(_)
            | AttemptEnd::ClaimLost(_)),
            None,
        ) => panic!(
            "a child ended the fresh-process confirmation of task run {id}, which was never \
             begun: {end:?}"
        ),
    }
    drop(placement);
    paths.coordinator.release_held_claim(id);
    super::serve::forget_attempt_then_notify(
        || paths.dispatched.attempts.forget(id),
        || paths.freed.notify_one(),
    );
}

/// Releases the claim of `confirmation`, never begun, that no child took
/// for `cause`, with no attempt row.
async fn release_unbegun(
    paths: &ConfirmationPaths,
    confirmation: &AttemptConfirmation,
    cause: NotRunCause,
) {
    let id = confirmation.read.claimed.task_run_id;
    let log = confirmation.read.log();
    match paths
        .coordinator
        .release_unbegun_attempt_confirmation(confirmation)
        .await
    {
        Ok(released) => tracing::info!(
            task_run_id = %id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            cause = ?cause,
            released = ?released,
            "the fresh-process confirmation reached no fresh isolated child ({cause:?}); its \
             claim is released with no attempt row"
        ),
        Err(error) => tracing::warn!(
            task_run_id = %id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            cause = ?cause,
            %error,
            "the claim of a fresh-process confirmation that reached no child was not released \
             ({error}); it waits for its claim lease"
        ),
    }
}
