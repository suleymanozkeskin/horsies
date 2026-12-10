//! The serve loops of a booted worker and its graceful stop.
//!
//! - The task claim loop: before each claim turn it reads the claim gate
//!   (the liveness gate and the held ends) and the free capacity of the
//!   pools; each begun attempt goes to the pool of its class with a watched
//!   placement, and its end is written by the outcome writer of the slots
//!   on the coordinator's end batcher. With no work it waits for a freed
//!   seat, a ready child or [`CLAIM_POLL_INTERVAL`].
//! - The recovery turn, every `check_interval_ms`: the reaper pass of the
//!   coordinator, with the relay of the held commands of the horsies
//!   database. A failed turn is logged; the next turn runs.
//! - The stop: the pools stop by their drain timeout, the end path waits
//!   for the ends in flight before the end batcher closes, the attempt
//!   tasks end, the beats stop, the spawner stops, the pools close.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::boot::{BootedWorker, ServingParts, SPAWNER_STOP_BOUND};
use super::claimed::{child_run_of, ChildRun, QueueNames};
use super::WorkerStopped;
use crate::worker::children::{attempt_end, WorkerChildren};
use crate::worker::config::CLAIM_POLL_INTERVAL;
use crate::worker::executor::slots::{
    watched_placement, ChildOfRun, ClaimedTask, OutcomeWriter, PlacementReceipt, Settlement,
    Submitted,
};
use crate::worker::held_ends::{ClaimGate, HeldEnds};
use crate::worker::worker::{DispatchableAttempt, WorkerClaimTurn, WorkerCoordinator};

/// What the serve loops share.
struct Serving<'a> {
    coordinator: &'a Arc<WorkerCoordinator>,
    writer: &'a OutcomeWriter,
    children: &'a WorkerChildren,
    held_ends: &'a HeldEnds,
    queue_names: &'a QueueNames,
    /// The task of each dispatched attempt, until its end was written.
    attempts: &'a TaskTracker,
    /// Notified when the end of an attempt came back from its pool: a seat
    /// may be free.
    freed: &'a Arc<Notify>,
}

/// Serves `booted` until `stop` is cancelled or an operator asks the drain
/// of the worker, then stops it gracefully ([`stop_worker`]).
pub(super) async fn serve_until_stopped(
    booted: BootedWorker,
    stop: &CancellationToken,
) -> WorkerStopped {
    let drain = booted.beats.liveness.drain_token();
    let attempts = TaskTracker::new();
    let freed = Arc::new(Notify::new());
    {
        let parts = &booted.serving;
        let serving = Serving {
            coordinator: &parts.coordinator,
            writer: &parts.writer,
            children: &parts.children,
            held_ends: &parts.held_ends,
            queue_names: &parts.queue_names,
            attempts: &attempts,
            freed: &freed,
        };
        let serve_stop = stop.child_token();
        let ended = async {
            tokio::select! {
                () = stop.cancelled() => {}
                () = drain.cancelled() => {}
            }
            serve_stop.cancel();
        };
        let ((), (), ()) = tokio::join!(
            ended,
            claim_loop(&serving, &serve_stop),
            recovery_loop(&parts.coordinator, parts.recovery_every, &serve_stop),
        );
    }
    stop_serving(booted, attempts).await
}

/// Claims and dispatches attempts until `stop` is cancelled.
async fn claim_loop(serving: &Serving<'_>, stop: &CancellationToken) {
    while !stop.is_cancelled() {
        match claim_once(serving, stop).await {
            ClaimStep::ClaimAgain => {}
            ClaimStep::WaitForWork => wait_for_work(serving, stop).await,
        }
    }
}

/// What the claim loop does after one step.
enum ClaimStep {
    /// The turn dispatched attempts: claim again at once.
    ClaimAgain,
    /// No attempt was claimed, or none may be: wait for work.
    WaitForWork,
}

/// One step of the claim loop: the claim gate, the free capacity, one claim
/// turn of at most the free capacity, then the dispatch of each attempt.
async fn claim_once(serving: &Serving<'_>, stop: &CancellationToken) -> ClaimStep {
    match serving.coordinator.claim_gate() {
        ClaimGate::Open => {}
        ClaimGate::LivenessClosed
        | ClaimGate::HeldEndsFull { .. }
        | ClaimGate::HeldBytesFull { .. } => return ClaimStep::WaitForWork,
    }
    let free = serving.children.free_capacity();
    let total = [free.isolated, free.shared_async, free.shared_thread]
        .into_iter()
        .map(|seats| usize::try_from(seats).unwrap_or(usize::MAX))
        .fold(0_usize, usize::saturating_add);
    let Some(room) = NonZeroUsize::new(total) else {
        return ClaimStep::WaitForWork;
    };
    match serving.coordinator.run_claim_turn(stop, room).await {
        Ok(turn) => dispatch_turn(serving, turn),
        Err(error) => {
            tracing::warn!(%error, "a claim turn of the worker failed ({error}); it claims again");
            ClaimStep::WaitForWork
        }
    }
}

/// Dispatches each attempt of `turn`; claims again at once when it held
/// any.
fn dispatch_turn(serving: &Serving<'_>, turn: WorkerClaimTurn) -> ClaimStep {
    let dispatched = turn.ready_to_dispatch.len();
    for dispatchable in turn.ready_to_dispatch {
        dispatch(serving, dispatchable);
    }
    match dispatched {
        0 => ClaimStep::WaitForWork,
        _ => ClaimStep::ClaimAgain,
    }
}

/// Sends one begun attempt to the pool of its class, and starts the task
/// that writes its end. An attempt whose input is not text is ended at once
/// as `STORED_INPUT_UNREADABLE`.
///
/// # Panics
///
/// When a dispatchable attempt has no decoded input: the claim pass gives
/// only attempts with an input to dispatch.
fn dispatch(serving: &Serving<'_>, dispatchable: DispatchableAttempt) {
    let attempt = &dispatchable.attempt;
    let Some(input) = attempt.decoded_input.as_deref() else {
        panic!(
            "the dispatchable attempt of task run {} has no decoded input",
            attempt.task_run_id
        );
    };
    match child_run_of(attempt, input, serving.queue_names) {
        ChildRun::Ready(claimed) => {
            let task = claimed.task.clone();
            let (watch, receipt) = watched_placement(serving.held_ends);
            let child = match dispatchable.requires_fresh_isolated_process {
                true => ChildOfRun::FreshChild,
                false => ChildOfRun::AnyChild,
            };
            let submitted = serving.children.submit_watched(*claimed, child, watch);
            let _task = serving.attempts.spawn(settle_attempt(
                serving.writer.clone(),
                task,
                submitted,
                receipt,
                Arc::clone(serving.freed),
            ));
        }
        ChildRun::InputNotText => {
            let coordinator = Arc::clone(serving.coordinator);
            let attempt = dispatchable.attempt;
            let _task = serving.attempts.spawn(async move {
                if let Err(error) = coordinator.settle_input_not_text(&attempt).await {
                    tracing::error!(
                        task_run_id = %attempt.task_run_id,
                        %error,
                        "the end of an attempt whose input is not text was not written: {error}"
                    );
                }
            });
        }
    }
}

/// Waits for the end of one submitted attempt and writes it; the placement
/// (with its hand-over of the held ends) is kept until the end is written.
async fn settle_attempt(
    writer: OutcomeWriter,
    task: ClaimedTask,
    submitted: Submitted,
    receipt: PlacementReceipt,
    freed: Arc<Notify>,
) {
    let (placement, end) = tokio::join!(receipt.placement(), attempt_end(submitted));
    freed.notify_one();
    let settlement = writer.settle(&task, end).await;
    drop(placement);
    log_settlement(&task, settlement);
}

/// Logs a settlement that left the row to recovery or wrote nothing that
/// the attempt owed.
fn log_settlement(task: &ClaimedTask, settlement: Settlement) {
    match settlement {
        Settlement::Written(_)
        | Settlement::NothingOwed
        | Settlement::NotHeld
        | Settlement::RecordedByCancel => {}
        Settlement::LeftToRecovery
        | Settlement::EndWriteSpanEnded(_)
        | Settlement::EndBatcherClosed(_)
        | Settlement::HeldEndsAtBound
        | Settlement::WriteFailed => tracing::warn!(
            task_id = %task.task_id,
            attempt = task.retry.attempt().get(),
            trace_id = task.trace_id.log_field(),
            settlement = ?settlement,
            "the end of the attempt was not written; its row waits for recovery"
        ),
    }
}

/// Waits for a freed seat, a ready child, [`CLAIM_POLL_INTERVAL`] or `stop`.
async fn wait_for_work(serving: &Serving<'_>, stop: &CancellationToken) {
    tokio::select! {
        () = stop.cancelled() => {}
        () = serving.freed.notified() => {}
        () = serving.children.board().child_ready() => {}
        () = tokio::time::sleep(CLAIM_POLL_INTERVAL) => {}
    }
}

/// Runs one recovery turn every `every` until `stop` is cancelled.
async fn recovery_loop(coordinator: &WorkerCoordinator, every: Duration, stop: &CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(every) => {}
        }
        if let Err(error) = coordinator.run_recovery_turn(Instant::now()).await {
            tracing::warn!(%error, "a recovery turn of the worker failed ({error}); the next turn runs");
        }
    }
}

/// Stops a serving worker: the pools by their drain timeout, the end path
/// after its ends in flight, the attempt tasks, then [`close_worker`].
async fn stop_serving(booted: BootedWorker, attempts: TaskTracker) -> WorkerStopped {
    let BootedWorker {
        connection,
        beats,
        serving,
    } = booted;
    let ServingParts {
        coordinator,
        children,
        spawner,
        drain_timeout,
        ..
    } = serving;
    let children = children.stop(drain_timeout).await;
    let end_path = coordinator.shutdown().await;
    attempts.close();
    attempts.wait().await;
    beats.stop();
    let spawner = spawner.stop(SPAWNER_STOP_BOUND);
    let pools = connection.close().await;
    WorkerStopped {
        children,
        end_path,
        spawner,
        pools,
    }
}

/// Stops a worker whose first generation of children did not finish
/// booting: no attempt was dispatched.
pub(super) async fn stop_worker(booted: BootedWorker) -> WorkerStopped {
    stop_serving(booted, TaskTracker::new()).await
}
