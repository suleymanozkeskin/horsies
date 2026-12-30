//! The fresh-process confirmations of task attempts in a serving worker:
//! the retry of an attempt lost in a reused child (the superseded row of the
//! attempt it replaces holds seat end 16), claimed by this worker. A
//! confirmation runs alone in a fresh isolated child, and is begun only
//! once that child is ready, the same form as the confirmation of a wake-up
//! (`super::confirmations`):
//!
//! - one that reaches no child (no isolated pool, a full queue, the stop or
//!   the failure of the pools) is released with no attempt row, due at once
//!   on its route, so the code-16 row stays the rule of its next claim. The
//!   release takes a claimed and a begun row: a slot that ends during the
//!   begin does not tell whether the begin committed;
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
use std::time::{Duration, Instant};

use super::child_exits::{settle_exit_share, Dispatched, DispatchedAttempt};
use super::claimed::{claimed_task_of_cached, options_of_cached, QueueNames};
use super::freed_seats::{FreedSeats, LeftOfRun};
use super::serve::{log_settlement, offer_lost_span};
use super::supervision::SettleTasks;
use crate::worker::children::{attempt_end, WorkerChildren};
use crate::worker::claim_pass::{due_after_a_failure, AttemptConfirmation, ReadAttempt};
use crate::worker::end_write_span::HeldEndWrite;
use crate::worker::executor::handler_child::WorkerEndedSpans;
use crate::worker::executor::protocol::TaskInputText;
use crate::worker::executor::slots::{
    watched_placement, AttemptBegin, AttemptBeginFuture, AttemptBeginOnReady,
    AttemptConfirmationRun, AttemptEnd, ChildPlacement, ClaimedTask, OutcomeWriter,
    PlacementReceipt, Settlement, Submitted,
};
use crate::worker::held_ends::{EndSubject, HeldEnds};
use crate::worker::telemetry::release_reason_of;
use crate::worker::worker::{AttemptConfirmationBegin, ConfirmationBeginError, WorkerCoordinator};
use perennial_core_model::core::task::retry::StoredOptionsCache;
use perennial_core_store::broker::claims::{BeginAttemptOutcome, ReleaseDue};
use perennial_core_store::broker::terminalization::EndTaskRunItemOutcome;
use perennial_core_telemetry::telemetry::labels::ClaimReleaseReason;

/// What the dispatch of a task confirmation reads of the serve loop.
pub(super) struct ConfirmationServing<'a> {
    pub(super) coordinator: &'a Arc<WorkerCoordinator>,
    pub(super) writer: &'a OutcomeWriter,
    pub(super) children: &'a WorkerChildren,
    pub(super) held_ends: &'a HeldEnds,
    pub(super) queue_names: &'a QueueNames,
    pub(super) options_cache: &'a Arc<StoredOptionsCache>,
    pub(super) settle_tasks: &'a SettleTasks,
    pub(super) dispatched: &'a Arc<Dispatched>,
    pub(super) freed: &'a Arc<FreedSeats>,
    /// Where the facts of the span of an attempt that the worker ended go.
    pub(super) ended_spans: &'a WorkerEndedSpans,
}

/// What the begin and the settle of one task confirmation own.
#[derive(Clone)]
struct ConfirmationPaths {
    coordinator: Arc<WorkerCoordinator>,
    writer: OutcomeWriter,
    queue_names: QueueNames,
    options_cache: Arc<StoredOptionsCache>,
    dispatched: Arc<Dispatched>,
    freed: Arc<FreedSeats>,
    ended_spans: WorkerEndedSpans,
}

/// What the begin of a confirmation left for the task that settles it.
#[derive(Debug)]
enum BeginLeft {
    /// The begin did not run, or its slot dropped it before its answer: the
    /// row is claimed or begun.
    NoAnswer,
    /// The attempt began: its claimed task.
    Begun(Box<ClaimedTask>),
    /// The begin began no attempt, and the worker still holds the claim: it
    /// is to release for `reason`, due again as `due` says.
    ClaimHeld {
        due: ReleaseDue,
        reason: ClaimReleaseReason,
    },
    /// The begin began no attempt, and the story of the claim ended so.
    Settled(Settlement),
}

/// What the begin left: shared by the begin, which the slot runs, and the
/// task that settles its end.
type BeginCell = Arc<Mutex<BeginLeft>>;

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
        options_cache: Arc::clone(serving.options_cache),
        dispatched: Arc::clone(serving.dispatched),
        freed: Arc::clone(serving.freed),
        ended_spans: serving.ended_spans.clone(),
    };
    let cell: BeginCell = Arc::new(Mutex::new(BeginLeft::NoAnswer));
    let AttemptConfirmation { read, input } = confirmation;
    let run = AttemptConfirmationRun {
        task_id: read.claimed.task_run_id,
        claim_generation: read.claimed.claim_generation,
        options: options_of_cached(
            serving.options_cache,
            read.options_id,
            &read.options_encoded,
        ),
        log: read.log(),
        input: TaskInputText::new(input),
        begin: begin_on_ready(paths.clone(), read.clone(), Arc::clone(&cell)),
    };
    read.hold.renew_lease_from(Instant::now());
    let subject = EndSubject::TaskRun(read.claimed.task_run_id);
    let (watch, receipt) = watched_placement(serving.held_ends, subject);
    let submitted = serving.children.submit_confirmation_watched(run, watch);
    serving.settle_tasks.spawn(
        subject,
        settle_confirmation(paths, read, cell, submitted, receipt),
    );
}

/// The begin of `read` that its slot runs on the ready fresh child:
/// a begun attempt is kept in the dispatched attempts (an exit of its child
/// settles it) and gives its claimed task. What the begin left is noted in
/// `cell`.
fn begin_on_ready(
    paths: ConfirmationPaths,
    read: ReadAttempt,
    cell: BeginCell,
) -> AttemptBeginOnReady {
    let begin = move || -> AttemptBeginFuture {
        Box::pin(async move {
            let begun = paths.coordinator.begin_attempt_confirmation(&read).await;
            let left = left_by_begin(&paths, &read, begun);
            let answer = match &left {
                BeginLeft::Begun(task) => AttemptBegin::Begun(task.clone()),
                BeginLeft::NoAnswer | BeginLeft::ClaimHeld { .. } | BeginLeft::Settled(_) => {
                    AttemptBegin::NotBegun
                }
            };
            *cell.lock().unwrap_or_else(PoisonError::into_inner) = left;
            answer
        })
    };
    AttemptBeginOnReady::new(Box::new(begin))
}

/// What `begun`, the answer of the begin of `read`, leaves. A begun
/// attempt is kept in the dispatched attempts; every other answer is logged.
fn left_by_begin(
    paths: &ConfirmationPaths,
    read: &ReadAttempt,
    begun: Result<AttemptConfirmationBegin, ConfirmationBeginError>,
) -> BeginLeft {
    let claimed = &read.claimed;
    let log = read.log();
    match begun {
        Ok(AttemptConfirmationBegin::Begun(attempt)) => {
            let task = claimed_task_of_cached(&attempt, &paths.queue_names, &paths.options_cache);
            paths.dispatched.attempts.keep(DispatchedAttempt {
                attempt: *attempt,
                task: task.clone(),
            });
            BeginLeft::Begun(Box::new(task))
        }
        Ok(AttemptConfirmationBegin::StoppedBeforeLaunch { write }) => {
            tracing::info!(
                task_run_id = %claimed.task_run_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                write = ?write,
                "the fresh-process confirmation was stopped before its launch"
            );
            BeginLeft::Settled(match write {
                // Nothing was written: the entry stays begun.
                HeldEndWrite::Written(
                    EndTaskRunItemOutcome::LeafNotMade { .. }
                    | EndTaskRunItemOutcome::LeafGone { .. },
                )
                | HeldEndWrite::ReplacementWritten(
                    EndTaskRunItemOutcome::LeafNotMade { .. }
                    | EndTaskRunItemOutcome::LeafGone { .. },
                ) => Settlement::WriteFailed,
                // The entry holds a stop request, so the run ends cancelled, also by an end
                // that took the place of the reported one.
                HeldEndWrite::Written(_) | HeldEndWrite::ReplacementWritten(_) => {
                    Settlement::RecordedByCancel
                }
                HeldEndWrite::Refused { .. }
                | HeldEndWrite::ReachedSelfStop { .. }
                | HeldEndWrite::BatcherClosed { .. }
                | HeldEndWrite::StoreAtBound { .. } => Settlement::LeftToRecovery,
            })
        }
        Ok(AttemptConfirmationBegin::NotDue) => BeginLeft::ClaimHeld {
            due: ReleaseDue::AtOnce,
            reason: ClaimReleaseReason::NotDue,
        },
        Ok(AttemptConfirmationBegin::NotBegun(outcome)) => left_by_no_attempt(read, &outcome),
        Err(error) => {
            tracing::warn!(
                task_run_id = %claimed.task_run_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                %error,
                "the begin of the fresh-process confirmation failed ({error})"
            );
            left_by_failed_begin(&error)
        }
    }
}

/// What `outcome`, an answer of the begin of `read` that began no attempt, leaves. A
/// missing partition is no cause of the run: the worker still holds the claim, and it
/// goes back, due again after the release delay, as in a claim pass. After every other
/// answer the worker holds no claim. Logs the answer.
fn left_by_no_attempt(read: &ReadAttempt, outcome: &BeginAttemptOutcome) -> BeginLeft {
    let log = read.log();
    if let BeginAttemptOutcome::MissingLeaf { leaf_name } = outcome {
        tracing::warn!(
            task_run_id = %read.claimed.task_run_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            partition = leaf_name.as_str(),
            "the partition perennial.{leaf_name} is missing, and the fresh-process confirmation \
             of the attempt needs it; the attempt waits again after the release delay until the \
             partition is there"
        );
        return BeginLeft::ClaimHeld {
            due: due_after_a_failure(Duration::ZERO),
            reason: ClaimReleaseReason::PartitionMissing,
        };
    }
    tracing::info!(
        task_run_id = %read.claimed.task_run_id,
        attempt = log.attempt.get(),
        workflow_run_id = log.step.run_field(),
        step_seq = log.step.seq_field(),
        trace_id = log.trace_id.log_field(),
        outcome = ?outcome,
        "the fresh-process confirmation of the attempt has nothing to run"
    );
    BeginLeft::Settled(Settlement::NotHeld)
}

/// What the failed begin `error` leaves. A refused begin wrote nothing, so the
/// worker still holds the claim. Pure.
fn left_by_failed_begin(error: &ConfirmationBeginError) -> BeginLeft {
    match error {
        ConfirmationBeginError::Refused { waited, .. } => BeginLeft::ClaimHeld {
            due: due_after_a_failure(*waited),
            reason: ClaimReleaseReason::DatabaseRefused,
        },
        ConfirmationBeginError::HeldPastSelfStop { .. }
        | ConfirmationBeginError::NotHeld { .. }
        | ConfirmationBeginError::StoppedEndNotMade { .. } => {
            BeginLeft::Settled(Settlement::LeftToRecovery)
        }
    }
}

/// Waits for the end of the submitted `read` and settles it
/// ([`settlement_of_end`]). The placement (with its hand-over of the held
/// ends) is kept until the end is written, and the claim is held until then:
/// the freed seat wakes the claim loop after the claim is forgotten.
async fn settle_confirmation(
    paths: ConfirmationPaths,
    read: ReadAttempt,
    cell: BeginCell,
    submitted: Submitted,
    receipt: PlacementReceipt,
) {
    let (placement, end) = tokio::join!(receipt.placement(), attempt_end(submitted));
    let id = read.claimed.task_run_id;
    #[cfg(any(test, feature = "test-support"))]
    super::seat_notify_probe::before_end_write(
        super::seat_notify_probe::SettlePath::Confirmation,
        &read.claimed.task_name,
        id,
        &paths.dispatched,
    )
    .await;
    let left = std::mem::replace(
        &mut *cell.lock().unwrap_or_else(PoisonError::into_inner),
        BeginLeft::NoAnswer,
    );
    let settlement = settlement_of_end(&paths, &read, end, left, &placement.placement()).await;
    drop(placement);
    read.hold.settled_as(settlement);
    drop(read);
    super::serve::forget_attempt_then_notify(
        || paths.dispatched.attempts.forget(id, settlement),
        || paths.freed.give_back(LeftOfRun::of_attempt(settlement)),
    );
}

/// Settles `end`, the end of `read` that its pool gave, after its
/// begin left `left`: one that reached no child is released with no attempt
/// row; a begun one is settled as every dispatched attempt.
///
/// # Panics
///
/// When a child ended a confirmation that was never begun, or a begun one
/// ends as not begun: the slot sends the run frame only after the begin, and
/// it answers `NotBegun` only when the begin began nothing.
async fn settlement_of_end(
    paths: &ConfirmationPaths,
    read: &ReadAttempt,
    end: AttemptEnd,
    left: BeginLeft,
    placed: &ChildPlacement,
) -> Settlement {
    match (end, left) {
        (AttemptEnd::NotBegun | AttemptEnd::NotDispatched(_), BeginLeft::Settled(settlement)) => {
            settlement
        }
        (
            AttemptEnd::NotBegun | AttemptEnd::NotDispatched(_),
            BeginLeft::ClaimHeld { due, reason },
        ) => {
            let cause = "its begin began no attempt";
            release_unreached(paths, read, (due, reason), cause).await
        }
        (AttemptEnd::NotDispatched(cause), BeginLeft::NoAnswer) => {
            let release = (ReleaseDue::AtOnce, release_reason_of(cause));
            let cause = format!("it reached no fresh isolated child: {cause}");
            release_unreached(paths, read, release, &cause).await
        }
        (AttemptEnd::LostWithChild(share), BeginLeft::Begun(task)) => {
            let (settlement, decision) =
                settle_exit_share(&paths.coordinator, &paths.dispatched, &share).await;
            offer_lost_span(&paths.ended_spans, &task, placed, decision);
            log_settlement(&task, settlement);
            settlement
        }
        (
            own @ (AttemptEnd::NotDispatched(_)
            | AttemptEnd::Result { .. }
            | AttemptEnd::TimedOut { .. }
            | AttemptEnd::EndUnknown { .. }
            | AttemptEnd::ReleasedAtDrain { .. }
            | AttemptEnd::Cancelled(_)
            | AttemptEnd::ClaimLost(_)),
            BeginLeft::Begun(task),
        ) => {
            let settlement = paths.writer.settle(&task, own).await;
            log_settlement(&task, settlement);
            settlement
        }
        (
            end @ (AttemptEnd::NotBegun
            | AttemptEnd::Result { .. }
            | AttemptEnd::TimedOut { .. }
            | AttemptEnd::LostWithChild(_)
            | AttemptEnd::EndUnknown { .. }
            | AttemptEnd::ReleasedAtDrain { .. }
            | AttemptEnd::Cancelled(_)
            | AttemptEnd::ClaimLost(_)),
            left @ (BeginLeft::NoAnswer
            | BeginLeft::Begun(_)
            | BeginLeft::ClaimHeld { .. }
            | BeginLeft::Settled(_)),
        ) => panic!(
            "the fresh-process confirmation of task run {} ended as {end:?}, and its begin left \
             {left:?}",
            read.claimed.task_run_id
        ),
    }
}

/// Releases the claim of `read`, which no child took for `cause`,
/// with no attempt row, due again as `due` says. The writer logs what came of
/// the release, and counts it under `reason`.
async fn release_unreached(
    paths: &ConfirmationPaths,
    read: &ReadAttempt,
    (due, reason): (ReleaseDue, ClaimReleaseReason),
    cause: &str,
) -> Settlement {
    let claimed = &read.claimed;
    let log = read.log();
    read.hold.stop_renewing();
    tracing::info!(
        task_run_id = %claimed.task_run_id,
        attempt = log.attempt.get(),
        workflow_run_id = log.step.run_field(),
        step_seq = log.step.seq_field(),
        trace_id = log.trace_id.log_field(),
        cause,
        "the fresh-process confirmation ran on no child ({cause}); the worker releases its claim \
         with no attempt row"
    );
    paths.writer.release_unreached(claimed, due, reason).await
}

#[cfg(test)]
mod tests {
    use super::super::claimed_ahead::tests::attempt;
    use super::*;
    use perennial_core_model::core::task::execution::ExecutionMode;
    use perennial_core_store::test_support::LogCapture;

    /// The begin of a confirmation finds a partition missing: the claim goes back after
    /// the release delay, and the log names the partition. A lost claim leaves nothing to
    /// give back.
    #[test]
    fn a_confirmation_whose_partition_is_missing_gives_its_claim_back() {
        let read = attempt(ExecutionMode::Isolated).read;
        let leaf_name = "perennial_task_run_ends_c1".to_owned();
        let capture = LogCapture::new();
        let guard = capture.set_default();

        let left = left_by_no_attempt(&read, &BeginAttemptOutcome::MissingLeaf { leaf_name });
        let lost = left_by_no_attempt(&read, &BeginAttemptOutcome::LostClaim);

        drop(guard);
        let BeginLeft::ClaimHeld { due, reason } = left else {
            panic!("the claim is held and goes back, got {left:?}");
        };
        assert_eq!(due, due_after_a_failure(Duration::ZERO));
        assert_eq!(reason, ClaimReleaseReason::PartitionMissing);
        let lines = capture.lines_starting(
            tracing::Level::WARN,
            "the partition perennial.perennial_task_run_ends_c1 is missing",
        );
        assert_eq!(lines.len(), 1, "{:?}", capture.events());
        assert!(
            matches!(lost, BeginLeft::Settled(Settlement::NotHeld)),
            "{lost:?}"
        );
    }
}
