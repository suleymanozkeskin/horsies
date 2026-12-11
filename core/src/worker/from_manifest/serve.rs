//! The serve loops of a booted worker and its graceful stop.
//!
//! - The claim loop: before each claim turn it reads the claim gate (the
//!   liveness gate and the held ends) and the free capacity of the pools.
//!   For each budget it claims and begins the due wake-ups of the routes
//!   that the budget serves, strictly into its free seats, and dispatches
//!   each begun wake-up to the pool of the budget at once
//!   ([`dispatch_wake_up`]); the pool counts it against its free seats.
//!   Then it claims tasks into the free
//!   seats that are left; each begun attempt goes to the pool of its
//!   class with a watched placement, and its end is written by the outcome
//!   writer of the slots on the coordinator's end batcher. With no work it
//!   waits for a claim wake (a doorbell of a served route, a queue pause
//!   notice, a reconnect of the listener), a freed seat, a ready child or
//!   [`CLAIM_POLL_INTERVAL`], the safety poll of a lost notice. After a claim
//!   wake it takes at most [`DOORBELLS_TAKEN_PER_WAKE`] more pending wakes,
//!   which the next claim turn answers too.
//! - Linger preemption: after the claims, each budget whose pool holds
//!   attempts past its free seats, and each budget with no free seat whose
//!   task route doorbell rang since the last claim step (an attempt of the
//!   budget waits and its claim finds no seat), asks its wake-ups to
//!   suspend at once if they linger ([`LiveWakeUps::preempt_lingering_of`]):
//!   a lingering wake-up never holds the seat that its own step needs. A
//!   lost doorbell costs at most the linger time.
//! - The recovery turn, every `check_interval_ms`: the reaper pass of the
//!   coordinator, with its expiry, deadline, arrival, grow, idle key and
//!   change-waiter passes and the relay of the held commands of the horsies
//!   database. A failed turn is logged; the next turn runs.
//! - The registry refresh, every `REGISTRY_REFRESH_INTERVAL`: the takeover
//!   of the task name rows and the cluster settings row of dead registrants
//!   ([`run_registry_refresh`]).
//! - Beside them: the relay of the held commands of the horsies database at
//!   each relay notice, the relays of the separate app databases and, when
//!   the manifest asks for it, the scheduler, until the serve stop.
//! - The stop: the pools stop by their drain timeout (a running wake-up is
//!   cancelled and ends; a wake-up that no child took is released
//!   unhosted), the stop notice router stops, the
//!   subscriptions are dropped, the end path waits for the ends in flight
//!   before the end batcher closes and the relays close, the attempt tasks
//!   end, the beats stop, the spawner stops, the pools close.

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

use super::attempt_confirmations::{dispatch_attempt_confirmation, ConfirmationServing};
use super::boot::{BootedWorker, ServingParts, SPAWNER_STOP_BOUND};
use super::child_exits::{settle_exit_share, Dispatched, DispatchedAttempt};
use super::claimed::{child_run_of, ChildRun, QueueNames};
use super::confirmations::{dispatch_confirmation, Confirmation};
use super::notices::{relay_held_commands_at_notices, HeldCommandRelayEnd, ServingNotices};
use super::registry_refresh::run_registry_refresh;
use super::services::{run_relays, AppOutboxRelaysEnd};
use super::wake_ups::{dispatch_wake_up, WakeUpDispatch, WakeUpService, WakeUpServiceParts};
use super::workflows::modes_of_budget;
use super::WorkerStopped;
use crate::worker::cancel_router::LiveWakeUps;
use crate::worker::children::{attempt_end, WorkerChildren};
use crate::worker::config::{CLAIM_POLL_INTERVAL, DOORBELLS_TAKEN_PER_WAKE};
use crate::worker::doorbells::{note_wake, ClaimWake, ClaimWakes, ListenerGap, RungBudgets};
use crate::worker::executor::slots::route::ClaimPlan;
use crate::worker::executor::slots::{
    watched_placement, AttemptEnd, ChildOfRun, ClaimedTask, ExecutionClass, FreeCapacity,
    OutcomeWriter, PlacementReceipt, Settlement, Submitted,
};
use crate::worker::held_ends::{ClaimGate, HeldEnds};
use crate::worker::linger_wakes::{route_linger_wakes, LingerWakeEnd};
use crate::worker::worker::{DispatchableAttempt, WorkerClaimTurn, WorkerCoordinator};

/// What the serve loops share.
struct Serving<'a> {
    coordinator: &'a Arc<WorkerCoordinator>,
    writer: &'a OutcomeWriter,
    children: &'a WorkerChildren,
    held_ends: &'a HeldEnds,
    queue_names: &'a QueueNames,
    claim_plan: ClaimPlan,
    /// The attempts that the worker claims ahead of its free seats (the
    /// profile's claim-ahead option); they wait in the pools.
    claim_ahead: u32,
    /// The dispatch of the begun wake-ups to the children.
    wake_ups: &'a WakeUpService,
    /// The task of each dispatched attempt and wake-up, until its end was
    /// written.
    attempts: &'a TaskTracker,
    /// The dispatched attempts and wake-ups, until each end is written: the
    /// facts of the occupants of a child exit.
    dispatched: &'a Arc<Dispatched>,
    /// Notified when the end of an attempt came back from its pool: a seat
    /// may be free.
    freed: &'a Arc<Notify>,
    /// The wake-ups that the children hold, by the budget of their seat.
    live_wake_ups: &'a LiveWakeUps,
}

/// How the services beside the claim loop ended.
struct ServicesEnd {
    app_outbox_relays: AppOutboxRelaysEnd,
    held_command_relay: HeldCommandRelayEnd,
    linger_wakes: LingerWakeEnd,
}

/// Serves `booted` until `stop` is cancelled or an operator asks the drain
/// of the worker, then stops it gracefully ([`stop_serving`]).
pub(super) async fn serve_until_stopped(
    mut booted: BootedWorker,
    stop: &CancellationToken,
) -> WorkerStopped {
    let drain = booted.beats.liveness.drain_token();
    let attempts = TaskTracker::new();
    let dispatched = Arc::new(Dispatched::default());
    let freed = Arc::new(Notify::new());
    let wake_ups = WakeUpService::of(
        booted.serving.children.wake_up_seats(),
        WakeUpServiceParts {
            coordinator: Arc::clone(&booted.serving.coordinator),
            dispatched: Arc::clone(&dispatched),
            freed: Arc::clone(&freed),
            tasks: attempts.clone(),
        },
    );
    let services = {
        let parts = &mut booted.serving;
        let ServingNotices {
            claim_wakes,
            held_commands,
            linger_wakes,
        } = &mut parts.notices;
        let serving = Serving {
            coordinator: &parts.coordinator,
            writer: &parts.writer,
            children: &parts.children,
            held_ends: &parts.held_ends,
            queue_names: &parts.queue_names,
            claim_plan: parts.claim_plan,
            claim_ahead: parts.claim_ahead,
            wake_ups: &wake_ups,
            attempts: &attempts,
            dispatched: &dispatched,
            freed: &freed,
            live_wake_ups: &booted.beats.wake_ups,
        };
        let serve_stop = stop.child_token();
        let ended = async {
            tokio::select! {
                () = stop.cancelled() => {}
                () = drain.cancelled() => {}
            }
            serve_stop.cancel();
        };
        let ((), (), (), (), (), app_outbox_relays, held_command_relay, (), linger_wakes) = tokio::join!(
            ended,
            claim_loop(&serving, claim_wakes, &serve_stop),
            recovery_loop(&parts.coordinator, parts.recovery_every, &serve_stop),
            renew_claims_loop(&parts.coordinator, &serve_stop),
            run_registry_refresh(&parts.registry_refresh, &serve_stop),
            run_relays(&parts.coordinator, &serve_stop),
            relay_held_commands_at_notices(&parts.coordinator, held_commands, &serve_stop),
            parts.scheduler.run_until(&serve_stop),
            route_linger_wakes(linger_wakes, &booted.beats.wake_ups, &serve_stop),
        );
        ServicesEnd {
            app_outbox_relays,
            held_command_relay,
            linger_wakes,
        }
    };
    stop_serving(booted, attempts, services, &wake_ups).await
}

/// Claims wake-ups and attempts until `stop` is cancelled. After a wait
/// that took a gap of a reconnect of the listener, it first reconciles the
/// wake-ups that the worker claimed ([`reconcile_claimed_wake_ups`]).
async fn claim_loop(serving: &Serving<'_>, wakes: &mut ClaimWakes, stop: &CancellationToken) {
    let mut rung = RungBudgets::default();
    while !stop.is_cancelled() {
        match claim_once(serving, &std::mem::take(&mut rung), stop).await {
            ClaimStep::ClaimAgain => {}
            ClaimStep::WaitForWork => {
                let taken = wait_for_work(serving, wakes, stop).await;
                match taken.gap {
                    ListenerGap::Reconnected => reconcile_claimed_wake_ups(serving).await,
                    ListenerGap::NoGap => {}
                }
                rung = taken.rung;
            }
        }
    }
}

/// Releases each wake-up that the worker claimed and holds nowhere: no
/// seat, no wait for a seat and no keep for a fresh confirmation holds it
/// (the dispatched wake-ups, by run). A claim whose reply a dropped
/// connection lost leaves such an entry, which no worker claims until this
/// worker is declared dead; the release puts it back to waiting, due at
/// once. Runs between claim steps, so no claim turn is in flight. A failed
/// reconcile is logged with its cause; the next reconnect runs it again.
async fn reconcile_claimed_wake_ups(serving: &Serving<'_>) {
    let held = serving.dispatched.wake_ups.held_runs();
    match serving
        .coordinator
        .reconcile_wake_ups_after_reconnect(&held)
        .await
    {
        Ok(reconciled) => tracing::info!(
            kept = reconciled.kept_hosted,
            released = reconciled.released_unhosted,
            skipped = reconciled.skipped,
            "the claimed wake-ups of the worker were reconciled after a reconnect"
        ),
        Err(error) => tracing::warn!(
            %error,
            "the claimed wake-ups of the worker were not reconciled after a reconnect ({error}); \
             the next reconnect reconciles them"
        ),
    }
}

/// What the claim loop does after one step.
enum ClaimStep {
    /// The step began wake-ups or dispatched attempts: claim again at once.
    ClaimAgain,
    /// Nothing was claimed, or nothing may be: wait for work.
    WaitForWork,
}

/// One step of the claim loop: the claim gate, the free capacity, the
/// wake-up claims of each budget, then one task claim turn of at most the
/// free seats that no waiting wake-up holds, the dispatch of each attempt,
/// and the linger preemption of the budgets that need a seat (`rung`: the
/// budgets whose task route doorbells rang before this step).
async fn claim_once(
    serving: &Serving<'_>,
    rung: &RungBudgets,
    stop: &CancellationToken,
) -> ClaimStep {
    match serving.coordinator.claim_gate() {
        ClaimGate::Open => {}
        ClaimGate::LivenessClosed
        | ClaimGate::HeldEndsFull { .. }
        | ClaimGate::HeldBytesFull { .. } => return ClaimStep::WaitForWork,
    }
    let free = serving.children.free_capacity();
    let begun = claim_wake_ups(serving, free, stop).await;
    let dispatched = match NonZeroUsize::new(task_room(serving, free)) {
        None => 0,
        Some(room) => match serving.coordinator.run_claim_turn(stop, room).await {
            Ok(turn) => dispatch_turn(serving, turn),
            Err(error) => {
                tracing::warn!(%error, "a claim turn of the worker failed ({error}); it claims again");
                0
            }
        },
    };
    preempt_lingering_wake_ups(serving, free, rung);
    match (begun, dispatched) {
        (0, 0) => ClaimStep::WaitForWork,
        _ => ClaimStep::ClaimAgain,
    }
}

/// Asks the wake-ups of each budget that needs a seat to suspend at once if
/// they linger: a lingering wake-up must not keep a seat that an attempt of
/// its budget needs. A budget needs a seat when its pool holds attempts
/// past its free seats, or when it had no free seat (`free`, read before
/// the claims of this step) and a doorbell of one of its task routes rang
/// (`rung`): the claim of that route found no seat.
fn preempt_lingering_wake_ups(serving: &Serving<'_>, free: FreeCapacity, rung: &RungBudgets) {
    for budget in serving.claim_plan.budgets() {
        let demand = SeatDemand {
            waiting_past_free: serving.children.waiting_past_free_of(budget),
            open_seats: open_seats(free, budget),
            doorbell: match rung.rang(budget) {
                true => Doorbell::Rang,
                false => Doorbell::Quiet,
            },
        };
        match demand.needs_a_seat() {
            NeedsASeat::Yes => {
                let _signalled: usize = serving.live_wake_ups.preempt_lingering_of(budget);
            }
            NeedsASeat::No => {}
        }
    }
}

/// Whether a doorbell of a task route of a budget rang before a claim step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Doorbell {
    Rang,
    Quiet,
}

/// Whether the attempts of a budget need a seat that a lingering wake-up
/// holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NeedsASeat {
    Yes,
    No,
}

/// The seat demand of one budget at a claim step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SeatDemand {
    /// The attempts that wait in the pool past its free seats.
    pub(super) waiting_past_free: u32,
    /// The free seats before the claims of the step.
    pub(super) open_seats: usize,
    pub(super) doorbell: Doorbell,
}

impl SeatDemand {
    /// The budget needs a seat when attempts wait in its pool past its
    /// free seats, or when it had no free seat and a doorbell of one of its
    /// task routes rang. Pure.
    pub(super) const fn needs_a_seat(self) -> NeedsASeat {
        match (self.waiting_past_free, self.open_seats, self.doorbell) {
            (1.., _, _) | (0, 0, Doorbell::Rang) => NeedsASeat::Yes,
            (0, 1.., _) | (0, 0, Doorbell::Quiet) => NeedsASeat::No,
        }
    }
}

/// The free seats of `budget`: the pools count the wake-ups and the tasks
/// that wait for a seat against them.
fn open_seats(free: FreeCapacity, budget: ExecutionClass) -> usize {
    usize::try_from(free.of(budget)).unwrap_or(usize::MAX)
}

/// The room of the task claim: the free seats of every budget, and the
/// claim-ahead room that the tasks waiting in the pools past their free
/// seats leave. The claim turn takes at most the claim budget of the
/// worker.
fn task_room(serving: &Serving<'_>, free: FreeCapacity) -> usize {
    let free_seats = serving
        .claim_plan
        .budgets()
        .into_iter()
        .map(|budget| open_seats(free, budget))
        .fold(0_usize, usize::saturating_add);
    let ahead = claim_ahead_room(serving.claim_ahead, serving.children.tasks_claimed_ahead());
    free_seats.saturating_add(ahead)
}

/// The attempts that the claim may take ahead of the free seats: the
/// claim-ahead option `claim_ahead` less the tasks `waiting` that already
/// wait in the pools past their free seats. Pure.
pub(super) fn claim_ahead_room(claim_ahead: u32, waiting: u32) -> usize {
    usize::try_from(claim_ahead.saturating_sub(waiting)).unwrap_or(usize::MAX)
}

/// Claims and begins, for each budget of the claim plan, the due wake-ups
/// of the routes that the budget serves, strictly into its open seats (zero
/// prefetch), and dispatches each to the pool of the budget; a claimed
/// fresh-process confirmation goes to the isolated pool not begun. Returns
/// how many it claimed for a seat.
async fn claim_wake_ups(
    serving: &Serving<'_>,
    free: FreeCapacity,
    stop: &CancellationToken,
) -> usize {
    let dispatch = match serving.wake_ups {
        WakeUpService::Dispatching(dispatch) => dispatch,
        WakeUpService::NotServed => return 0,
    };
    let mut begun = 0_usize;
    for budget in serving.claim_plan.budgets() {
        begun =
            begun.saturating_add(claim_wake_ups_of(serving, dispatch, budget, free, stop).await);
    }
    begun
}

/// Claims and begins the due wake-ups of the routes that `budget` serves,
/// strictly into its open seats, and dispatches each to the pool of the
/// budget. Returns how many it began. A failed turn is logged; the next
/// step claims again.
async fn claim_wake_ups_of(
    serving: &Serving<'_>,
    dispatch: &WakeUpDispatch,
    budget: ExecutionClass,
    free: FreeCapacity,
    stop: &CancellationToken,
) -> usize {
    let open = open_seats(free, budget);
    if open == 0 {
        return 0;
    }
    let modes = modes_of_budget(serving.claim_plan, budget);
    let turn = match serving
        .coordinator
        .run_wake_up_claim_turn(&modes, open, stop)
        .await
    {
        Ok(turn) => turn,
        Err(error) => {
            tracing::warn!(
                %error,
                "a wake-up claim turn of the worker failed ({error}); it claims again"
            );
            return 0;
        }
    };
    let begun = turn
        .ready_to_dispatch
        .len()
        .saturating_add(turn.confirmations.len());
    for wake_up in turn.ready_to_dispatch {
        dispatch_wake_up(dispatch, budget, wake_up);
    }
    for claimed in turn.confirmations {
        dispatch_confirmation(dispatch, Confirmation::Claimed(claimed));
    }
    begun
}

/// Dispatches each attempt of `turn`, and submits each claimed task
/// confirmation to the isolated pool not begun; returns how many it
/// dispatched or submitted.
fn dispatch_turn(serving: &Serving<'_>, turn: WorkerClaimTurn) -> usize {
    let dispatched = turn
        .ready_to_dispatch
        .len()
        .saturating_add(turn.confirmations.len());
    for dispatchable in turn.ready_to_dispatch {
        dispatch(serving, dispatchable);
    }
    for confirmation in turn.confirmations {
        let parts = ConfirmationServing {
            coordinator: serving.coordinator,
            writer: serving.writer,
            children: serving.children,
            held_ends: serving.held_ends,
            queue_names: serving.queue_names,
            attempts: serving.attempts,
            dispatched: serving.dispatched,
            freed: serving.freed,
        };
        dispatch_attempt_confirmation(&parts, confirmation);
    }
    dispatched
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
            serving.dispatched.attempts.keep(DispatchedAttempt {
                attempt: dispatchable.attempt.clone(),
                task: task.clone(),
            });
            let (watch, receipt) = watched_placement(serving.held_ends);
            let child = match dispatchable.requires_fresh_isolated_process {
                true => ChildOfRun::FreshChild,
                false => ChildOfRun::AnyChild,
            };
            let submitted = serving.children.submit_watched(*claimed, child, watch);
            let paths = EndPaths {
                writer: serving.writer.clone(),
                coordinator: Arc::clone(serving.coordinator),
                dispatched: Arc::clone(serving.dispatched),
                freed: Arc::clone(serving.freed),
            };
            let _task = serving
                .attempts
                .spawn(settle_attempt(paths, task, submitted, receipt));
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

/// The two end paths of a dispatched attempt and what its task shares with
/// the claim loop: the outcome writer of the slots (the ends that one
/// attempt owns), the coordinator (the exit of a child, settled once for
/// its occupants), the dispatched attempts, and the notice of a freed
/// seat.
struct EndPaths {
    writer: OutcomeWriter,
    coordinator: Arc<WorkerCoordinator>,
    dispatched: Arc<Dispatched>,
    freed: Arc<Notify>,
}

/// Waits for the end of one submitted attempt and writes it: the exit of
/// its child through the one settlement of that exit, every other end
/// through the outcome writer. The placement (with its hand-over of the
/// held ends) is kept until the end is written.
async fn settle_attempt(
    paths: EndPaths,
    task: ClaimedTask,
    submitted: Submitted,
    receipt: PlacementReceipt,
) {
    let (placement, end) = tokio::join!(receipt.placement(), attempt_end(submitted));
    paths.freed.notify_one();
    let settlement = match end {
        AttemptEnd::LostWithChild(share) => {
            settle_exit_share(&paths.coordinator, &paths.dispatched, &share).await
        }
        AttemptEnd::NotBegun => panic!(
            "the begun attempt of task run {} ended not begun, which only a fresh-process \
             confirmation ends",
            task.task_id
        ),
        own @ (AttemptEnd::NotDispatched(_)
        | AttemptEnd::Result { .. }
        | AttemptEnd::TimedOut { .. }
        | AttemptEnd::EndUnknown { .. }
        | AttemptEnd::Cancelled(_)
        | AttemptEnd::ClaimLost(_)) => paths.writer.settle(&task, own).await,
    };
    drop(placement);
    paths.dispatched.attempts.forget(task.task_id);
    log_settlement(&task, settlement);
}

/// Logs a settlement that left the row to recovery or wrote nothing that
/// the attempt owed.
pub(super) fn log_settlement(task: &ClaimedTask, settlement: Settlement) {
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

/// What a wait of the claim loop took: the budgets whose task route
/// doorbells rang, and whether the listener reconnected.
struct TakenWakes {
    rung: RungBudgets,
    gap: ListenerGap,
}

/// What ended a wait of the claim loop.
enum WorkWake {
    /// A stop, a freed seat, a ready child or the safety poll.
    Other,
    /// A claim wake of the listener.
    Claim(ClaimWake),
}

/// Waits for a claim wake of `wakes`, a freed seat, a ready child,
/// [`CLAIM_POLL_INTERVAL`] or `stop`. After a doorbell or a reconnect it
/// takes at most [`DOORBELLS_TAKEN_PER_WAKE`] more pending wakes, which the
/// next claim turn answers too. A listener that stopped is logged once; the
/// loop then claims at the safety poll alone. Gives the budgets whose task
/// route doorbells rang, and whether a gap of a reconnect was taken.
async fn wait_for_work(
    serving: &Serving<'_>,
    wakes: &mut ClaimWakes,
    stop: &CancellationToken,
) -> TakenWakes {
    let woke = tokio::select! {
        () = stop.cancelled() => WorkWake::Other,
        () = serving.freed.notified() => WorkWake::Other,
        () = serving.children.board().child_ready() => WorkWake::Other,
        () = tokio::time::sleep(CLAIM_POLL_INTERVAL) => WorkWake::Other,
        wake = wakes.next() => WorkWake::Claim(wake),
    };
    let mut rung = RungBudgets::default();
    let mut gap = ListenerGap::NoGap;
    match woke {
        WorkWake::Other => {}
        WorkWake::Claim(wake @ (ClaimWake::Rang(_) | ClaimWake::Reconnected)) => {
            note_wake(&mut rung, wake);
            gap = ListenerGap::of(wake);
            let _taken: usize = wakes.take_pending(DOORBELLS_TAKEN_PER_WAKE, &mut rung, &mut gap);
        }
        WorkWake::Claim(ClaimWake::ListenerStopped) => {
            tracing::error!(
                "the listener of the claim wakes stopped; the worker claims at its safety poll \
                 of {CLAIM_POLL_INTERVAL:?} alone"
            );
            wakes.note_listener_stopped();
        }
    }
    TakenWakes { rung, gap }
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

/// Renews the leases of the claimed, not begun attempts that the worker
/// holds (the fresh-process confirmations that wait for their fresh
/// child), at the renewal interval of the coordinator, until `stop` is
/// cancelled. A failed renewal is logged; the next turn renews again.
async fn renew_claims_loop(coordinator: &WorkerCoordinator, stop: &CancellationToken) {
    let every = coordinator.claim_renewal_interval();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(every) => {}
        }
        match coordinator.renew_held_claims(Instant::now()).await {
            Ok(report) => {
                if report.renewed < report.asked {
                    tracing::info!(
                        asked = report.asked,
                        renewed = report.renewed,
                        "a held claim was not renewed: its claim ended"
                    );
                }
                if report.left_to_expire > 0 {
                    tracing::warn!(
                        left_to_expire = report.left_to_expire,
                        "held claims older than the renewal age bound are left to expire"
                    );
                }
            }
            Err(error) => tracing::warn!(
                %error,
                "the lease renewal of the held claims failed ({error}); the next turn renews again"
            ),
        }
    }
}

/// Stops a serving worker whose services ended as `services`: the pools
/// stop by their drain timeout (a running wake-up is cancelled; a wake-up
/// that no child took is released unhosted by its task), the stop notice
/// router stops, the subscriptions are dropped, the end path stops after
/// its ends in flight (and closes the relays), the tasks of the attempts
/// and the wake-ups end, then the beats, the spawner and the pools.
async fn stop_serving(
    booted: BootedWorker,
    attempts: TaskTracker,
    services: ServicesEnd,
    wake_ups: &WakeUpService,
) -> WorkerStopped {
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
        router,
        notices,
        ..
    } = serving;
    let children = children.stop(drain_timeout).await;
    let stop_routes = router.stop().await;
    drop(notices);
    let end_path = coordinator.shutdown().await;
    attempts.close();
    attempts.wait().await;
    let wake_ups = wake_ups.unhosted();
    beats.stop();
    let spawner = spawner.stop(SPAWNER_STOP_BOUND);
    drop(coordinator);
    let pools = connection.close().await;
    WorkerStopped {
        wake_ups,
        app_outbox_relays: services.app_outbox_relays,
        held_command_relay: services.held_command_relay,
        linger_wakes: services.linger_wakes,
        stop_routes,
        children,
        end_path,
        spawner,
        pools,
    }
}

/// Stops a worker whose first generation of children did not finish
/// booting: no wake-up was begun, no attempt was dispatched, no relay ran.
pub(super) async fn stop_worker(booted: BootedWorker) -> WorkerStopped {
    let services = ServicesEnd {
        app_outbox_relays: AppOutboxRelaysEnd::NotRun,
        held_command_relay: HeldCommandRelayEnd::NotRun,
        linger_wakes: LingerWakeEnd::NotRun,
    };
    stop_serving(
        booted,
        TaskTracker::new(),
        services,
        &WakeUpService::NotServed,
    )
    .await
}
