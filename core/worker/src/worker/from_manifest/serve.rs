//! The serve loops of a booted worker and its graceful stop.
//!
//! - The claim loop: before each claim turn it reads the claim gate (the
//!   liveness gate and the held ends) and the free capacity of the pools.
//!   It runs only the claim turns that a doorbell named or that left work
//!   ([`StepRest::choose`]), and at least every [`CLAIM_POLL_INTERVAL`] all.
//!   For each budget it claims and begins the due wake-ups of the routes
//!   that the budget serves, strictly into its free seats, and dispatches
//!   each begun wake-up to the pool of the budget at once
//!   ([`dispatch_wake_up`]); the pool counts it against its free seats.
//!   Then it claims tasks into the free
//!   seats that are left; each begun attempt goes to the pool of its
//!   class with a watched placement, and its end is written by the outcome
//!   writer of the slots on the coordinator's end batcher. With no work it
//!   waits for a claim wake (a doorbell of a served route, a queue pause
//!   notice, a reconnect of the listener), a freed seat, a ready child, the
//!   first later due time that its claims read ([`StepRest`]: a retry, a
//!   delayed send or a sleep, for which no notice comes when it is due) or
//!   [`CLAIM_POLL_INTERVAL`], the safety poll of a lost notice. After a claim
//!   wake it takes at most [`DOORBELLS_TAKEN_PER_WAKE`] more pending wakes,
//!   which the next claim turn answers too.
//! - The isolated child on demand, on a worker with shared children only: the
//!   claim step first looks at the isolated routes when a look is due
//!   ([`look_for_isolated_work`]).
//! - Linger preemption: after the claims, each budget whose pool holds
//!   attempts past its free seats, and each budget with no free seat whose
//!   doorbell rang, or whose attempt or wake-up became due, since the last
//!   claim step (an entry of the budget waits and its claim finds no
//!   seat), asks its wake-ups to
//!   suspend at once if they linger ([`LiveWakeUps::preempt_lingering_of`]):
//!   a lingering wake-up never holds the seat that its own step or its child
//!   run needs. A
//!   lost doorbell costs at most the linger time.
//! - The recovery turn, at the shortest of the check interval, the claim lease
//!   and the beat interval ([`crate::worker::liveness::recovery_turn_interval`]): the reaper pass of the
//!   coordinator, with its expiry, deadline, arrival, grow, idle key and
//!   change-waiter passes and the relay of the held commands of the Perennial
//!   database. A failed turn is logged; the next turn runs.
//! - The purge turn, at the start and then at each purge interval, in a loop
//!   of its own beside the recovery turns ([`purge_turns`]): the deletes of the
//!   ended runs of pinned ranges, with the index builds that they need. The
//!   serve stop cancels its running statement.
//! - The registry refresh, every `REGISTRY_REFRESH_INTERVAL`: the newest live
//!   worker writes its declaration again when the worker that wrote the
//!   registry last is gone ([`run_registry_refresh`]).
//! - Beside them: the relay of the held commands of the Perennial database at
//!   each relay notice, the relays of the separate app databases and, when
//!   the manifest asks for it, the scheduler, until the serve stop.
//! - The settle tasks ([`SettleTasks`]), one for each dispatched attempt and
//!   wake-up, each begun attempt that no child runs and each claim to release:
//!   the claim loop waits for no end write. A settle task that panics stops the
//!   worker, as a service loop that dies does.
//! - The stop: the claims that no child took are released, each on a task
//!   of its own, the pools stop by their drain timeout (a running wake-up is
//!   cancelled and ends; a wake-up that no child took is released
//!   unhosted), the stop notice router stops, the
//!   subscriptions are dropped, the end path waits for the ends in flight
//!   before the end batcher closes and the relays close, the attempt tasks
//!   end, the wake-ups that an error of the last claim pass left claimed are
//!   reconciled, the beats stop, the spawner stops, a worker whose stop was
//!   clean writes its own stop (one statement that matches only while it
//!   holds no claimed or begun entry), the pools close.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::time::Instant as TokioInstant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::attempt_confirmations::{dispatch_attempt_confirmation, ConfirmationServing};
use super::boot::{
    BootedWorker, HandlerParts, RecoverySchedule, ServingParts, StartedBeats, SPAWNER_STOP_BOUND,
};
use super::child_exits::{settle_exit_share, Dispatched, DispatchedAttempt};
use super::claimed::{child_run_of_cached, ChildRun, QueueNames};
use super::claimed_ahead::{ClaimedAhead, NotBegunAhead, TakenAhead, WaitsOfABegin};
use super::confirmations::{dispatch_confirmation, Confirmation};
use super::freed_seats::{FreedSeats, LeftEntry, LeftOfRun};
use super::notices::{
    relay_held_commands_at_notices, wake_waiting_runs_at_notices, HeldCommandRelayEnd,
    ServingNotices, WaitingRunNotices,
};
use super::on_demand::look_for_isolated_work;
use super::registry_refresh::run_registry_refresh;
use super::seat_filler::fill_seats;
use super::seat_places::{PlacesHeld, SeatPlaces, WakeUpsWait};
use super::services::{run_relays, AppOutboxRelaysEnd, RouterEnd, StopNoticeRouter};
use super::snapshots::SnapshotLoop;
use super::step_rest::{AfterStep, ChosenTurns, ClaimTurn, ClusterPermits, StepRest};
use super::stop_report::log_unfinished_parts;
use super::supervision::{
    on_own_task, LoopFault, ServiceDeaths, ServiceLoop, ServiceLoopCause, ServiceLoopDeath,
    SettleTasks, Supervision,
};
use super::wake_ups::{
    count_release, dispatch_wake_up, forget_settled, WakeUpDispatch, WakeUpService,
    WakeUpServiceParts,
};
use super::worker_telemetry::WorkerTelemetryParts;
use super::{WorkerRunEnd, WorkerStopped};
use crate::worker::cancel_router::{LiveWakeUps, WakeUpFenceKey};
use crate::worker::children::{attempt_end, WorkerChildren};
use crate::worker::claim_pass::{BeginRoom, ClaimPassEnd, UnbegunClaim};
use crate::worker::config::DOORBELLS_TAKEN_PER_WAKE;
use crate::worker::executor::handler_child::{WorkerDecidedEnd, WorkerEndedSpans};
use crate::worker::executor::slots::outcome::ReadEnd;
use crate::worker::executor::slots::{
    watched_placement, AttemptEnd, ChildOfRun, ChildPlacement, ChildrenServeFailed, ClaimRead,
    ClaimedTask, ExitDecision, FreeCapacity, NotRunCause, OutcomeWriter, PlacementReceipt,
    Settlement, Submitted, TimeoutSeen,
};
use crate::worker::held_ends::{ClaimGate, EndSubject, HeldEnds};
use crate::worker::linger_wakes::{route_linger_wakes, LingerWakeEnd, LingerWakeNotices};
use crate::worker::liveness::LivenessState;
use crate::worker::metrics_endpoint::WorkerEndpoint;
use crate::worker::own_stop::OwnStopWrite;
#[cfg(feature = "metrics-endpoint")]
use crate::worker::probes::ServingFacts;
use crate::worker::recovery::purge_turns::purge_turns;
use crate::worker::recovery::NextSettlement;
use crate::worker::telemetry::{QueueWaitFacts, WorkerTelemetry};
use crate::worker::worker::lost_ends::{LostEndRule, LostEndWatch};
use crate::worker::worker::{
    ClaimedModes, DispatchableAttempt, EndBeforeLaunch, NoLaunchCause, WorkerClaimTurn,
    WorkerCoordinator,
};
use perennial_core_db::db::WakeSubscription;
use perennial_core_model::catalog::{BuiltInCode, SeatEndCode};
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::task::retry::StoredOptionsCache;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_model::own_frame::in_own_frame;
use perennial_core_store::broker::claim_plan::ClaimPlan;
use perennial_core_store::broker::claims::{ClaimedWakeUp, LeftInRoutes, ReleaseDue};
use perennial_core_store::broker::doorbells::{
    note_wake, ClaimWake, ClaimWakes, ListenerGap, RungTurns,
};
use perennial_core_telemetry::telemetry::labels::{
    ClaimPassResult, ClaimReleaseReason, ListenerEvent,
};

/// What the serve loops share. A claim step clones it onto its own task; the
/// clones share the children, the held ends and the dispatched occupants.
#[derive(Clone)]
pub(super) struct Serving {
    pub coordinator: Arc<WorkerCoordinator>,
    writer: OutcomeWriter,
    pub children: WorkerChildren,
    pub held_ends: HeldEnds,
    queue_names: QueueNames,
    options_cache: Arc<StoredOptionsCache>,
    pub claim_plan: ClaimPlan,
    /// The attempts that the worker claims ahead of its free seats (the
    /// profile's claim-ahead option); they wait claimed, not begun, in
    /// `ahead`.
    claim_ahead: u32,
    /// The claim-ahead attempts that wait for a seat, claimed and not begun.
    pub(super) ahead: Arc<ClaimedAhead>,
    /// The free places that the claim loop and the seat filler begin into.
    pub places: Arc<SeatPlaces>,
    /// The dispatch of the begun wake-ups to the children.
    wake_ups: WakeUpService,
    /// The task of each dispatched attempt and wake-up, until its end was
    /// written, and of each claim to release.
    settle_tasks: SettleTasks,
    /// The dispatched attempts and wake-ups, until each end is written: the
    /// facts of the occupants of a child exit.
    dispatched: Arc<Dispatched>,
    /// Notified when the end of an attempt came back from its pool: a seat
    /// may be free.
    pub(super) freed: Arc<FreedSeats>,
    /// The wake-ups that the children hold, by the budget of their seat.
    live_wake_ups: LiveWakeUps,
    /// Where a loop that lost its listener reports its death.
    deaths: Arc<ServiceDeaths>,
    /// The telemetry of the worker: its points, the metrics endpoint whose
    /// probes the claim loop feeds, and where the facts of the spans of the
    /// attempts that the worker ended go.
    telemetry: WorkerTelemetryParts,
    /// `perennial_workers.booted_at` of the registration of this process: a reconcile
    /// releases the wake-ups of this registration only.
    booted_at: DateTime<Utc>,
}

/// How the services beside the claim loop ended.
struct ServicesEnd {
    app_outbox_relays: AppOutboxRelaysEnd,
    held_command_relay: HeldCommandRelayEnd,
    linger_wakes: LingerWakeEnd,
}

/// Whether the children could serve on when the serve stop was raised.
#[derive(Debug)]
enum ChildrenAtServeStop {
    /// Another cause raised the serve stop.
    Serving,
    /// The children could not serve on, and that raised the serve stop.
    Failed(ChildrenServeFailed),
}

/// Serves `booted` until `stop` is cancelled, an operator asks the drain
/// of the worker, a service loop dies ([`Supervision`]) or a settle task
/// panics ([`SettleTasks`]), the children cannot serve on, or a beat asks the
/// schema stop, then stops it ([`stop_serving`]). A worker with a death, also
/// one of a settle task during its stop, ends as
/// [`WorkerRunEnd::ServiceLoopDied`], with the first death. A
/// worker that stopped for its children ends as
/// [`WorkerRunEnd::ChildrenFailed`]; a loop that dies during that stop does
/// not change the end. A worker that stopped for a schema stop ends as
/// [`WorkerRunEnd::SchemaStopped`], and the schema stop wins over both:
/// the watchdog killed the held children before the loops ended.
pub(super) async fn serve_until_stopped(
    mut booted: BootedWorker,
    stop: &CancellationToken,
    fault: LoopFault,
) -> WorkerRunEnd {
    let dispatched = Arc::new(Dispatched::default());
    let freed = Arc::new(FreedSeats::default());
    let deaths = Arc::new(ServiceDeaths::default());
    let settle_tasks = SettleTasks::new(Arc::clone(&deaths), fault);
    let ahead = Arc::new(ClaimedAhead::default());
    let wake_ups = WakeUpService::of(
        booted.serving.children.wake_up_seats(),
        WakeUpServiceParts {
            coordinator: Arc::clone(&booted.serving.coordinator),
            dispatched: Arc::clone(&dispatched),
            freed: Arc::clone(&freed),
            tasks: settle_tasks.clone(),
            telemetry: booted.serving.telemetry.telemetry.clone(),
        },
    );
    let shared = ServeShared {
        settle_tasks: &settle_tasks,
        dispatched: &dispatched,
        freed: &freed,
        wake_ups: &wake_ups,
        ahead: &ahead,
        deaths: &deaths,
    };
    let snapshots = snapshot_loop_of(&booted, &shared);
    open_probes(&booted.serving, &booted.beats);
    let (children, services) = run_services(&mut booted, &shared, snapshots, stop, fault).await;
    let schema_stop = booted.beats.liveness.schema_stop();
    let death = deaths.first();
    let own_stop = match (&schema_stop, &children, &death) {
        (None, ChildrenAtServeStop::Failed(_), _) | (None, ChildrenAtServeStop::Serving, None) => {
            OwnStopPolicy::WriteWhenHoldingNothing
        }
        (Some(_), _, _) | (None, ChildrenAtServeStop::Serving, Some(_)) => {
            OwnStopPolicy::LeaveToTheReaper
        }
    };
    let stopped = in_own_frame(|| {
        stop_serving(
            booted,
            settle_tasks,
            services,
            &wake_ups,
            ahead.as_ref(),
            own_stop,
        )
    })
    .await;
    // A settle task can panic while the worker stops.
    let death = deaths.first();
    match (schema_stop, children, death) {
        (Some(stop), _, _) => WorkerRunEnd::SchemaStopped { stop },
        (None, ChildrenAtServeStop::Failed(failure), _) => {
            WorkerRunEnd::ChildrenFailed { failure, stopped }
        }
        (None, ChildrenAtServeStop::Serving, None) => WorkerRunEnd::Stopped(stopped),
        (None, ChildrenAtServeStop::Serving, Some(death)) => {
            WorkerRunEnd::ServiceLoopDied { death, stopped }
        }
    }
}

/// Whether a stopping worker writes its own stop
/// ([`crate::worker::own_stop::write_own_stop`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnStopPolicy {
    /// A stop that the token or a drain asked for, also one that came while
    /// the first children booted, or a stop of a worker whose children could
    /// not serve on: the worker writes its stop once its beats ended; the
    /// statement matches only while it holds no claimed or begun entry.
    WriteWhenHoldingNothing,
    /// A stop that a death of a service loop or a schema stop caused: the
    /// worker writes nothing, and the reaper path stays.
    LeaveToTheReaper,
}

/// What the serve loops of a worker share besides its parts.
struct ServeShared<'a> {
    settle_tasks: &'a SettleTasks,
    dispatched: &'a Arc<Dispatched>,
    freed: &'a Arc<FreedSeats>,
    wake_ups: &'a WakeUpService,
    ahead: &'a Arc<ClaimedAhead>,
    deaths: &'a Arc<ServiceDeaths>,
}

/// The serving state that the claim loop and the loops beside it share.
fn serving_of(
    parts: &ServingParts,
    shared: &ServeShared<'_>,
    live_wake_ups: &LiveWakeUps,
) -> Serving {
    Serving {
        coordinator: Arc::clone(&parts.coordinator),
        writer: parts.writer.clone(),
        children: parts.children.clone(),
        held_ends: parts.held_ends.clone(),
        queue_names: parts.queue_names.clone(),
        options_cache: Arc::new(StoredOptionsCache::default()),
        claim_plan: parts.claim_plan,
        claim_ahead: parts.claim_ahead,
        ahead: Arc::clone(shared.ahead),
        places: Arc::new(SeatPlaces::default()),
        wake_ups: shared.wake_ups.clone(),
        settle_tasks: shared.settle_tasks.clone(),
        dispatched: Arc::clone(shared.dispatched),
        freed: Arc::clone(shared.freed),
        live_wake_ups: live_wake_ups.clone(),
        deaths: Arc::clone(shared.deaths),
        telemetry: parts.telemetry.clone(),
        booted_at: parts.recovery.lost_ends.booted_at,
    }
}

/// Runs the service loops of `booted` beside each other, each under
/// [`Supervision`], until `stop`, the drain, the first death of a loop or a
/// failure of the children cancels the serve stop and every loop ends.
async fn run_services(
    booted: &mut BootedWorker,
    shared: &ServeShared<'_>,
    snapshots: SnapshotLoop,
    stop: &CancellationToken,
    fault: LoopFault,
) -> (ChildrenAtServeStop, ServicesEnd) {
    #[cfg(any(test, feature = "test-support"))]
    let _serve_task = super::loop_tasks::ServeTaskMark::here();
    let liveness = &booted.beats.liveness;
    let parts = &mut booted.serving;
    let serve_stop = stop.child_token();
    let supervision = Supervision {
        deaths: shared.deaths,
        serve_stop: &serve_stop,
        fault,
    };
    let serving = serving_of(parts, shared, &booted.beats.wake_ups);
    let (claim_wakes, notices) = notice_services_of(
        &parts.coordinator,
        &mut parts.notices,
        &mut parts.router,
        &booted.beats.wake_ups,
    );
    let registry_refresh = parts.registry_refresh.clone();
    let registry_refresh_stop = serve_stop.clone();
    let snapshots_loop = snapshots.run(serve_stop.clone());
    #[cfg(any(test, feature = "test-support"))]
    let snapshots_loop =
        super::loop_tasks::reporting(ServiceLoop::WorkerStateSnapshots, snapshots_loop);
    let joined = tokio::join!(
        Box::pin(raise_serve_stop(
            stop,
            liveness,
            shared.deaths,
            &serving.children,
            &serving.telemetry.endpoint,
            &serve_stop
        )),
        Box::pin(supervision.run(
            ServiceLoop::ClaimLoop,
            claim_and_fill(&serving, claim_wakes, &serve_stop)
        )),
        Box::pin(recovery_and_purge_loops(
            &parts.coordinator,
            parts.recovery,
            &supervision
        )),
        Box::pin(supervision.run(
            ServiceLoop::ClaimRenewal,
            renew_claims_loop(&parts.coordinator, &serve_stop)
        )),
        Box::pin(supervision.run(
            ServiceLoop::RegistryRefresh,
            on_own_task(async move {
                #[cfg(any(test, feature = "test-support"))]
                super::loop_tasks::unit_runs(ServiceLoop::RegistryRefresh);
                run_registry_refresh(&registry_refresh, &registry_refresh_stop).await;
            })
        )),
        Box::pin(supervision.run(
            ServiceLoop::Scheduler,
            parts.scheduler.run_until(&serve_stop)
        )),
        Box::pin(supervision.run(
            ServiceLoop::WorkerStateSnapshots,
            on_own_task(snapshots_loop)
        )),
        Box::pin(supervision.run(
            ServiceLoop::FeedSequencer,
            parts.feed_sequencer.run(&serve_stop)
        )),
        Box::pin(notices.run(&supervision)),
    );
    (joined.0, joined.8)
}

/// The claim wakes of the claim loop, and the services that read the other
/// notices, from the subscriptions `notices` of a worker.
fn notice_services_of<'a>(
    coordinator: &'a Arc<WorkerCoordinator>,
    notices: &'a mut ServingNotices,
    router: &'a mut StopNoticeRouter,
    live_wake_ups: &'a LiveWakeUps,
) -> (&'a mut ClaimWakes, NoticeServices<'a>) {
    let ServingNotices {
        claim_wakes,
        held_commands,
        waiting_runs,
        linger_wakes,
    } = notices;
    let services = NoticeServices {
        coordinator,
        held_commands,
        waiting_runs,
        linger_wakes,
        live_wake_ups,
        router,
    };
    (claim_wakes, services)
}

/// The snapshot loop of the worker of `parts`.
fn snapshot_loop_of(booted: &BootedWorker, shared: &ServeShared<'_>) -> SnapshotLoop {
    let parts = &booted.serving;
    SnapshotLoop {
        coordinator: Arc::clone(&parts.coordinator),
        children: parts.children.view(),
        dispatched: Arc::clone(shared.dispatched),
        ahead: Arc::clone(shared.ahead),
        telemetry: parts.telemetry.telemetry.clone(),
        endpoint: parts.telemetry.endpoint.clone(),
        handler_child: parts.handler.child.view(),
        facts: parts.snapshot_facts.clone(),
        every: parts.snapshot_every,
        pool: Arc::clone(&parts.feed_sequencer.pool),
        log: parts.feed_sequencer.log,
        pool_evictions: booted.connection.core().oversized_evictions_tally(),
        liveness: booted.beats.liveness.clone(),
    }
}

/// Tells the probes of the metrics endpoint that the claim loop runs, on
/// the board of the children and the claim gate of the worker. Nothing
/// without the `metrics-endpoint` feature.
#[cfg(feature = "metrics-endpoint")]
fn open_probes(parts: &ServingParts, beats: &StartedBeats) {
    parts.telemetry.endpoint.claiming(|| ServingFacts {
        board: Arc::clone(parts.children.board()),
        liveness: beats.liveness.gate(),
    });
}

#[cfg(not(feature = "metrics-endpoint"))]
fn open_probes(_parts: &ServingParts, _beats: &StartedBeats) {}

/// Cancels `serve_stop` when `stop` is cancelled, the operator asks the
/// `drain`, a beat asks the schema stop, a service loop of `deaths` died, or
/// `children` cannot serve on, and tells the probes of `endpoint` at once that
/// the worker stops: a loop can take long to end, and the claim loop turns no
/// more. Returns whether the children raised it: a cause that came with a
/// failure of the children wins over it.
async fn raise_serve_stop(
    stop: &CancellationToken,
    liveness: &LivenessState,
    deaths: &ServiceDeaths,
    children: &WorkerChildren,
    endpoint: &WorkerEndpoint,
    serve_stop: &CancellationToken,
) -> ChildrenAtServeStop {
    let drain = liveness.drain_token();
    let schema_stop = liveness.schema_stop_token();
    let at_stop = tokio::select! {
        biased;
        () = stop.cancelled() => ChildrenAtServeStop::Serving,
        () = drain.cancelled() => ChildrenAtServeStop::Serving,
        () = schema_stop.cancelled() => ChildrenAtServeStop::Serving,
        () = deaths.raised() => ChildrenAtServeStop::Serving,
        failure = children.failed_while_serving() => ChildrenAtServeStop::Failed(failure),
    };
    endpoint.stopping();
    serve_stop.cancel();
    at_stop
}

/// The service loops that read notices (and the pump that sends them): the
/// relays, the held command relay, the wakes of the waiting runs, the linger
/// wake router, the stop notice router and the notice pump.
struct NoticeServices<'a> {
    coordinator: &'a Arc<WorkerCoordinator>,
    held_commands: &'a WakeSubscription,
    waiting_runs: &'a WaitingRunNotices,
    linger_wakes: &'a Arc<LingerWakeNotices>,
    live_wake_ups: &'a LiveWakeUps,
    router: &'a mut StopNoticeRouter,
}

impl NoticeServices<'_> {
    /// Runs the six loops beside each other under `supervision`, until the
    /// serve stop or a death. Gives how the three that return an end ended.
    async fn run(self, supervision: &Supervision<'_>) -> ServicesEnd {
        let serve_stop = supervision.serve_stop;
        let linger_router = route_linger_wakes(
            Arc::clone(self.linger_wakes),
            self.live_wake_ups.clone(),
            serve_stop.clone(),
        );
        #[cfg(any(test, feature = "test-support"))]
        let linger_router = super::loop_tasks::reporting(ServiceLoop::LingerWakes, linger_router);
        let (relays, held, linger, _waiting_runs, _router, _pump) = tokio::join!(
            supervision.run(
                ServiceLoop::AppOutboxRelays,
                run_relays(self.coordinator, serve_stop)
            ),
            supervision.run(
                ServiceLoop::HeldCommandRelay,
                relay_held_commands_at_notices(self.coordinator, self.held_commands, serve_stop)
            ),
            supervision.run(ServiceLoop::LingerWakes, on_own_task(linger_router)),
            supervision.run(
                ServiceLoop::WaitingRunWakes,
                // Boxed: a debug build keeps stack slots for each loop future that the serve holds.
                Box::pin(wake_waiting_runs_at_notices(
                    self.coordinator,
                    self.waiting_runs,
                    serve_stop
                ))
            ),
            supervision.run(
                ServiceLoop::StopNoticeRouter,
                watch_router(self.router, supervision)
            ),
            supervision.run(
                ServiceLoop::NoticePump,
                watch_notice_pump(self.coordinator, supervision)
            ),
        );
        ServicesEnd {
            app_outbox_relays: relays.unwrap_or(AppOutboxRelaysEnd::Panicked),
            held_command_relay: held.unwrap_or(HeldCommandRelayEnd::Panicked),
            linger_wakes: linger.unwrap_or(LingerWakeEnd::Panicked),
        }
    }
}

/// Records the death of the stop notice router when its task ends before
/// the serve stop. Returns at the serve stop or at that death.
async fn watch_router(router: &mut StopNoticeRouter, supervision: &Supervision<'_>) {
    tokio::select! {
        () = supervision.serve_stop.cancelled() => {}
        end = router.ended() => {
            let cause = match end {
                RouterEnd::Returned(_) => ServiceLoopCause::ListenerStopped,
                RouterEnd::Panicked(text) => ServiceLoopCause::Panicked(text.clone()),
            };
            supervision.deaths.record(ServiceLoopDeath {
                service: ServiceLoop::StopNoticeRouter,
                cause,
            });
        }
    }
}

/// Records the death of the notice pump when one of its tasks panics.
/// Returns at the serve stop or at that death.
async fn watch_notice_pump(coordinator: &WorkerCoordinator, supervision: &Supervision<'_>) {
    tokio::select! {
        () = supervision.serve_stop.cancelled() => {}
        text = coordinator.notice_pump_died() => {
            supervision.deaths.record(ServiceLoopDeath {
                service: ServiceLoop::NoticePump,
                cause: ServiceLoopCause::Panicked(text),
            });
        }
    }
}

/// Runs the claim loop and the seat filler beside each other until `stop`: the
/// filler begins the attempts that the claim loop claimed ahead. A panic of either
/// is the death of the claim loop.
async fn claim_and_fill(serving: &Serving, wakes: &mut ClaimWakes, stop: &CancellationToken) {
    let ((), ()) = tokio::join!(
        Box::pin(claim_loop(serving, wakes, stop)),
        Box::pin(fill_seats(serving, stop)),
    );
}

/// Claims wake-ups and attempts until `stop` is cancelled. After a wait
/// that took a gap of a reconnect of the listener, it first reconciles the
/// wake-ups that the worker claimed
/// ([`reconcile_claimed_wake_ups_after_reconnect`]) and asks the recovery loop for
/// a look for lost ends ([`WorkerCoordinator::ask_lost_end_look`]); the start of
/// [`claim_wake_ups`] reconciles them after a wake-up claim, begin or end
/// error ([`reconcile_claimed_wake_ups_after_failed_claim`]). Each step starts
/// with the claimed wake-ups whose give-back failed
/// ([`WorkerCoordinator::give_back_kept_wake_up_claims`]), also with no free seat
/// and with a closed claim gate. Before each database step of a turn and before
/// each wait it sets the deadline of its next turn for the liveness probe
/// ([`WorkerEndpoint::turning_while`]). Once in each [`CLAIM_POLL_INTERVAL`] it
/// pokes the notice pump of the worker: a drain sends every committed owed notice
/// of any process, so a notice that no other drain sent (a caller's transaction
/// whose client closed) waits at most one claim poll. Every write of the worker
/// starts a drain of its own.
async fn claim_loop(serving: &Serving, wakes: &mut ClaimWakes, stop: &CancellationToken) {
    let mut rung = RungTurns::default();
    let mut rest = StepRest::before_the_first_step(TokioInstant::now());
    let longest_wait = serving.coordinator.longest_claim_statement();
    let mut safety_drain_at = TokioInstant::now();
    while !stop.is_cancelled() {
        if safety_drain_at <= TokioInstant::now() {
            serving.coordinator.poke_owed_notices();
            safety_drain_at = TokioInstant::now() + CLAIM_POLL_INTERVAL;
        }
        let rung_now = std::mem::take(&mut rung);
        let step_serving = serving.clone();
        let step_stop = stop.clone();
        let step = on_own_task(async move {
            #[cfg(any(test, feature = "test-support"))]
            super::loop_tasks::unit_runs(ServiceLoop::ClaimLoop);
            let endpoint = &step_serving.telemetry.endpoint;
            let claim = claim_once(&step_serving, rest, &rung_now, &step_stop);
            endpoint.turning_while(longest_wait, claim).await
        })
        .await;
        match step {
            AfterStep::ClaimAgain(left) => rest = left,
            AfterStep::WaitForWork(left) => {
                rest = left;
                serving
                    .telemetry
                    .endpoint
                    .claim_turn_within(CLAIM_POLL_INTERVAL);
                let taken = wait_for_work(serving, wakes, &rest, stop).await;
                match taken.gap {
                    ListenerGap::Reconnected => {
                        serving.coordinator.ask_lost_end_look();
                        let reconcile_serving = serving.clone();
                        on_own_task(async move {
                            #[cfg(any(test, feature = "test-support"))]
                            super::loop_tasks::unit_runs(ServiceLoop::ClaimLoop);
                            let endpoint = &reconcile_serving.telemetry.endpoint;
                            let reconcile =
                                reconcile_claimed_wake_ups_after_reconnect(&reconcile_serving);
                            endpoint.turning_while(longest_wait, reconcile).await;
                        })
                        .await;
                    }
                    ListenerGap::NoGap => {}
                }
                rung = taken.rung;
            }
        }
    }
}

/// Reconciles the wake-ups that this worker claimed under its current
/// claim generations and holds nowhere: no seat, no wait for a seat and no
/// keep for a fresh confirmation holds it (the dispatched wake-ups, by
/// run). The release puts each entry back to waiting, due at once; an
/// entry whose generation changed is skipped by the release fence.
async fn try_reconcile_claimed_wake_ups(
    serving: &Serving,
) -> Result<(usize, usize, usize), crate::worker::worker::WorkerCoordinatorError> {
    let held = serving.dispatched.wake_ups.held_runs();
    let reconciled = serving
        .coordinator
        .reconcile_claimed_wake_ups_while_serving(serving.booted_at, held)
        .await;
    // Also after an error: some of the releases can have committed.
    serving.coordinator.poke_owed_notices();
    let reconciled = reconciled?;
    Ok((
        reconciled.kept_hosted,
        reconciled.released_unhosted,
        reconciled.skipped,
    ))
}

/// Reconciles the claimed-but-unheld wake-ups after a reconnect of the
/// listener. A failed reconcile is logged; the next reconnect or claim pass
/// runs it again.
async fn reconcile_claimed_wake_ups_after_reconnect(serving: &Serving) {
    match try_reconcile_claimed_wake_ups(serving).await {
        Ok((kept, released, skipped)) => tracing::info!(
            kept,
            released,
            skipped,
            "the claimed wake-ups of the worker were reconciled after a reconnect"
        ),
        Err(error) => {
            serving.coordinator.note_wake_up_claim_reconcile_needed();
            tracing::warn!(
                %error,
                "the claimed wake-ups of the worker were not reconciled after a reconnect \
                 ({error}); the next reconnect or claim pass reconciles them"
            );
        }
    }
}

/// Reconciles the claimed-but-unheld wake-ups at the start of a claim pass
/// after an error that followed a committed wake-up claim, and once for each look for lost
/// ends ([`look_for_lost_ends`]). A failed
/// reconcile keeps the flag set so the next claim pass tries again, but for one that waited
/// for a lock: the claim pass waited with it, so the next look asks again.
async fn reconcile_claimed_wake_ups_after_failed_claim(serving: &Serving) {
    match try_reconcile_claimed_wake_ups(serving).await {
        Ok((_, 0, 0)) => {}
        Ok((kept, released, skipped)) => tracing::info!(
            kept,
            released,
            skipped,
            "the claimed wake-ups of the worker were reconciled at the start of a claim pass"
        ),
        Err(error) => {
            serving.coordinator.note_failed_reconcile(&error);
            tracing::warn!(
                %error,
                "the claimed wake-ups of the worker were not reconciled at the start of a claim \
                 pass ({error}); a later claim pass reconciles them"
            );
        }
    }
}

/// One step of the claim loop: the give-back of the kept wake-up claims that are
/// due, the claim gate, the free seats that no begin of the seat filler holds,
/// the wake-up claims of each budget, the begin of the claim-ahead attempts that
/// a free seat takes, then one task claim turn of at most the free seats that no
/// waiting wake-up holds and the claim-ahead room, the dispatch of each attempt,
/// and the linger preemption of the budgets that need a seat.
/// It runs only the claim turns that can find work ([`StepRest::choose`]):
/// `rung` holds what rang since the last step, `rest` what the turns left.
/// Gives what the claim loop does next ([`StepRest::after_claiming`]).
async fn claim_once(
    serving: &Serving,
    mut rest: StepRest,
    rung: &RungTurns,
    stop: &CancellationToken,
) -> AfterStep {
    // A release and not a claim: it needs no seat and no open gate. Once the stop
    // began it sends nothing, and the stop releases the kept claims.
    serving
        .coordinator
        .give_back_kept_wake_up_claims(stop)
        .await;
    match serving.coordinator.claim_gate() {
        ClaimGate::Open => {}
        ClaimGate::LivenessClosed
        | ClaimGate::HeldEndsFull { .. }
        | ClaimGate::HeldBytesFull { .. } => {
            return AfterStep::WaitForWork(rest.of_closed_gate(TokioInstant::now()))
        }
    }
    look_for_isolated_work(
        &serving.coordinator,
        &serving.children,
        &serving.queue_names,
        &mut rest,
    )
    .await;
    let budgets = serving.claim_plan.budgets();
    let chosen = rest.choose(&budgets, rung, TokioInstant::now());
    for &budget in budgets.iter().filter(|budget| rung.wake_up_rang(**budget)) {
        serving.places.note_wake_ups(budget, WakeUpsWait::MaybeDue);
    }
    let mut seats = serving.places.hold_all(|| serving.children.free_capacity());
    let free = seats.left();
    let (begun, cluster) = claim_wake_ups(serving, &mut seats, &chosen, &mut rest, stop).await;
    for &budget in &budgets {
        serving
            .places
            .note_wake_ups(budget, rest.wake_ups_wait(budget));
    }
    let begun_ahead = begin_claimed_ahead(serving, &mut seats, stop).await;
    let dispatched = claim_tasks(serving, &mut seats, &chosen, &mut rest, cluster, stop).await;
    drop(seats);
    serving.freed.ring_filler();
    if let (Some(on_demand), 1..) = (serving.children.on_demand(), free.isolated) {
        on_demand.seat().offered();
    }
    preempt_lingering_wake_ups(serving, free, rung).await;
    rest.after_claiming(begun.saturating_add(begun_ahead).saturating_add(dispatched))
}

/// The task claim of one step: one claim turn for each budget whose turn is in
/// `chosen`, of at most the free seats of that budget that no waiting attempt of the worker takes
/// ([`ClaimedAhead::waiting_of`]), over the routes of the modes that the
/// budget serves. The turn of the budget that serves every mode that is claimed ahead
/// ([`budget_of_one_claim`]) takes the attempts for the buffer too
/// ([`claim_for_seats_and_buffer`]). Else, when the claim-ahead room is not zero, one more turn
/// over those modes ([`ClaimPlan::claimed_ahead_classes`]) takes at most that room. Each claimed attempt that a free
/// seat of its mode takes is begun and dispatched; the others are kept claimed
/// ([`ClaimedAhead`]). Returns how many it dispatched or kept, and notes in
/// `rest` what its turns left. A turn after one that found the cluster without a free
/// permit (`cluster` is what the turns of the wake-ups saw) sends no claim. A failed turn is
/// logged; the next step claims again.
async fn claim_tasks(
    serving: &Serving,
    seats: &mut PlacesHeld,
    chosen: &ChosenTurns,
    rest: &mut StepRest,
    mut cluster: ClusterPermits,
    stop: &CancellationToken,
) -> usize {
    // The on-demand child takes the place of a shared seat, which its pool knows.
    seats.keep_at_most(serving.children.free_capacity());
    let mut free = seats.left();
    for budget in serving.claim_plan.budgets() {
        let waiting = serving.ahead.waiting_of(budget, serving.claim_plan);
        free = free.less(budget, usize::try_from(waiting).unwrap_or(usize::MAX));
    }
    let for_both = budget_of_one_claim(serving.claim_plan)
        .filter(|budget| chosen.has(ClaimTurn::AttemptsOf(*budget)));
    let mut dispatched = 0_usize;
    for budget in serving.claim_plan.budgets() {
        let this_turn = ClaimTurn::AttemptsOf(budget);
        if !chosen.has(this_turn) {
            continue;
        }
        if cluster == ClusterPermits::NoneFree {
            rest.note_full_cluster(this_turn);
            if for_both == Some(budget) {
                rest.note_full_cluster(ClaimTurn::AttemptsAhead);
            }
            continue;
        }
        if for_both == Some(budget) {
            let turn = claim_for_seats_and_buffer(serving, seats, free, budget, rest, stop).await;
            cluster = cluster.after(turn.left);
            free = free_after_turn(serving.claim_plan, free, budget, turn.seats_taken);
            dispatched = dispatched.saturating_add(turn.dispatched);
            continue;
        }
        let Some(room) = NonZeroUsize::new(open_seats(free, budget)) else {
            rest.note(this_turn, LeftInRoutes::NotRead);
            continue;
        };
        let modes = serving.claim_plan.served_by(budget);
        let begin_room = begin_room_of(free, serving.claim_plan);
        let turn = claim_turn(serving, stop, ClaimedModes::Only(&modes), room, begin_room).await;
        rest.note(this_turn, turn.left);
        cluster = cluster.after(turn.left);
        let taken = turn.seats_taken;
        free = free_after_turn(serving.claim_plan, free, budget, taken);
        let left = free_after_turn(serving.claim_plan, seats.left(), budget, taken);
        seats.keep_at_most(left);
        dispatched = dispatched.saturating_add(turn.dispatched);
    }
    if for_both.is_some() || !chosen.has(ClaimTurn::AttemptsAhead) {
        return dispatched;
    }
    if cluster == ClusterPermits::NoneFree {
        rest.note_full_cluster(ClaimTurn::AttemptsAhead);
        return dispatched;
    }
    let Some(room) = NonZeroUsize::new(ahead_room(serving)) else {
        rest.forget(ClaimTurn::AttemptsAhead);
        return dispatched;
    };
    let begin_room = begin_room_of(free, serving.claim_plan);
    let ahead = serving.claim_plan.claimed_ahead_classes();
    let modes = ClaimedModes::Only(&ahead);
    let turn = claim_turn(serving, stop, modes, room, begin_room).await;
    rest.note_ahead(turn.left, &budgets_read_by(serving.claim_plan, &ahead));
    dispatched.saturating_add(turn.dispatched)
}

/// The budgets of `plan` whose modes are all in `modes`: a claim over `modes` reads every
/// route of theirs. Pure.
fn budgets_read_by(plan: ClaimPlan, modes: &[ExecutionMode]) -> Vec<ExecutionMode> {
    plan.budgets()
        .into_iter()
        .filter(|budget| {
            plan.served_by(*budget)
                .iter()
                .all(|mode| modes.contains(mode))
        })
        .collect()
}

/// The budget of `plan` that serves the modes that are claimed ahead of the free seats, and no
/// other mode: one claim takes the attempts for its seats and for the buffer. An isolated child
/// that starts on demand has a budget beside it, for which nothing is claimed ahead. Pure.
fn budget_of_one_claim(plan: ClaimPlan) -> Option<ExecutionMode> {
    let ahead = plan.claimed_ahead_classes();
    plan.budgets().into_iter().find(|budget| {
        let served = plan.served_by(*budget);
        served.len() == ahead.len() && served.iter().all(|mode| ahead.contains(mode))
    })
}

/// One claim turn of `budget` for its free seats `free` and for the claim-ahead room. The
/// attempts that a seat takes are begun, the others wait in the buffer ([`ClaimedAhead`]).
/// Notes in `rest` what it left for both turns.
async fn claim_for_seats_and_buffer(
    serving: &Serving,
    seats: &mut PlacesHeld,
    free: FreeCapacity,
    budget: ExecutionMode,
    rest: &mut StepRest,
    stop: &CancellationToken,
) -> TaskTurnEnd {
    let room = open_seats(free, budget).saturating_add(ahead_room(serving));
    let Some(room) = NonZeroUsize::new(room) else {
        rest.note(ClaimTurn::AttemptsOf(budget), LeftInRoutes::NotRead);
        rest.forget(ClaimTurn::AttemptsAhead);
        return TaskTurnEnd {
            seats_taken: 0,
            dispatched: 0,
            left: LeftInRoutes::NotRead,
        };
    };
    let modes = serving.claim_plan.served_by(budget);
    let begin_room = begin_room_of(free, serving.claim_plan);
    let turn = claim_turn(serving, stop, ClaimedModes::Only(&modes), room, begin_room).await;
    rest.note(ClaimTurn::AttemptsOf(budget), turn.left);
    rest.note(ClaimTurn::AttemptsAhead, turn.left);
    seats.keep_at_most(free_after_turn(
        serving.claim_plan,
        seats.left(),
        budget,
        turn.seats_taken,
    ));
    turn
}

/// The free places `free` after a turn of `budget` took `taken` of them. The
/// one place of an isolated child that starts on demand is a shared seat too.
/// Pure.
fn free_after_turn(
    plan: ClaimPlan,
    free: FreeCapacity,
    budget: ExecutionMode,
    taken: usize,
) -> FreeCapacity {
    let left = free.less(budget, taken);
    match (plan.starts_isolated_on_demand(), budget, taken) {
        (true, ExecutionMode::Isolated, 1..) => left.less_one_shared_seat(),
        (true, ExecutionMode::Isolated, 0)
        | (true, ExecutionMode::SharedAsync | ExecutionMode::SharedThread, _)
        | (false, _, _) => left,
    }
}

/// What one task claim turn did.
struct TaskTurnEnd {
    /// The attempts and confirmations that were begun into a seat, and the
    /// attempts whose begin is sent again for the seat that waits for them.
    seats_taken: usize,
    /// The attempts that it dispatched, submitted, kept, ended or settled
    /// ([`dispatch_turn`]).
    dispatched: usize,
    /// What its claim left in its routes.
    left: LeftInRoutes,
}

/// One task claim turn of at most `room` attempts over the routes that
/// `modes` names, begun into `begin_room`. A failed turn is logged and ends
/// with nothing taken.
async fn claim_turn(
    serving: &Serving,
    stop: &CancellationToken,
    modes: ClaimedModes<'_>,
    room: NonZeroUsize,
    begin_room: BeginRoom,
) -> TaskTurnEnd {
    #[cfg(test)]
    super::claim_count_tests::claim_sent(modes);
    match serving
        .coordinator
        .run_claim_turn_of(stop, modes, room, begin_room)
        .await
    {
        Ok(turn) => {
            drain_after_settled_claims(serving, turn.settled_without_dispatch);
            let seats_taken = turn
                .ready_to_dispatch
                .len()
                .saturating_add(turn.confirmations.len())
                .saturating_add(turn.begin_unanswered.len());
            let failed = matches!(turn.end, ClaimPassEnd::Failed(_));
            let left = turn.left;
            let dispatched = dispatch_turn(serving, turn);
            serving
                .telemetry
                .telemetry
                .claim_pass(match (failed, dispatched) {
                    (true, _) => ClaimPassResult::Failed,
                    (false, 0) => ClaimPassResult::Empty,
                    (false, _) => ClaimPassResult::Claimed,
                });
            TaskTurnEnd {
                seats_taken,
                dispatched,
                left,
            }
        }
        Err(error) => {
            serving
                .telemetry
                .telemetry
                .claim_pass(ClaimPassResult::Failed);
            tracing::warn!(%error, "a claim turn of the worker failed ({error}); it claims again");
            TaskTurnEnd {
                seats_taken: 0,
                dispatched: 0,
                left: LeftInRoutes::NotRead,
            }
        }
    }
}

/// The places that the free seats `free` give a claim pass under `plan`. Pure.
fn begin_room_of(free: FreeCapacity, plan: ClaimPlan) -> BeginRoom {
    let places = |seats: u32| usize::try_from(seats).unwrap_or(usize::MAX);
    BeginRoom::for_plan(
        places(free.isolated),
        places(free.shared_async),
        places(free.shared_thread),
        plan,
    )
}

/// Begins the waiting attempts that the seats of `seats` take ([`begin_taken`])
/// in the claim step itself: the seat filler leaves the seats of a mode to the
/// claim loop while a wake-up can wait for one. Returns how many left the buffer.
async fn begin_claimed_ahead(
    serving: &Serving,
    seats: &mut PlacesHeld,
    stop: &CancellationToken,
) -> usize {
    let taken = serving.ahead.take_for(
        seats.left(),
        serving.claim_plan,
        Instant::now(),
        serving.coordinator.max_claim_renew_age(),
    );
    if taken.is_empty() {
        return 0;
    }
    let places = seats.split_off(taken.places(serving.claim_plan));
    begin_taken(serving, taken, places, stop).await.left_buffer
}

/// What the begin of buffered attempts did.
pub(super) struct BegunAhead {
    /// The attempts that left the buffer: begun, ended or released.
    pub(super) left_buffer: usize,
    /// The attempts whose begin got no reply. They wait in the buffer again.
    pub(super) unanswered: usize,
}

/// Begins the attempts `taken` of the buffer into the places `places`, and
/// dispatches each begun attempt; the places are held until then. An attempt whose
/// begin gets no reply waits again, with its first hold time: a later begin sends
/// it again. An attempt of an unserved mode or held past `max_claim_renew_age` is
/// released instead of held forever.
pub(super) async fn begin_taken(
    serving: &Serving,
    taken: TakenAhead,
    places: PlacesHeld,
    stop: &CancellationToken,
) -> BegunAhead {
    let released = taken.to_release.len();
    for NotBegunAhead { attempt, reason } in taken.to_release {
        let log = attempt.read.log();
        tracing::warn!(
            task_run_id = %attempt.read.claimed.task_run_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            execution_mode = %attempt.read.claimed.execution_mode,
            "a claimed attempt could not begin within the hold bound; the worker releases its claim"
        );
        release_on_a_task(serving, UnbegunClaim::of_waiting(attempt, reason));
    }
    if taken.to_begin.is_empty() {
        return BegunAhead {
            left_buffer: released,
            unanswered: 0,
        };
    }
    let sent = taken.to_begin.len();
    let (attempts, waits) = WaitsOfABegin::of(taken.to_begin);
    let mut turn = serving
        .coordinator
        .begin_claimed_ahead(attempts, stop)
        .await;
    let wait_again = waits.waiting_again(std::mem::take(&mut turn.begin_unanswered));
    let unanswered = wait_again.len();
    serving.ahead.put_back(wait_again);
    let _dispatched: usize = dispatch_turn(serving, turn);
    drop(places);
    BegunAhead {
        left_buffer: released.saturating_add(sent - unanswered),
        unanswered,
    }
}

/// Asks the wake-ups of each budget that needs a seat to suspend at once if
/// they linger: a lingering wake-up must not keep a seat that an attempt of
/// its budget needs. A budget needs a seat when its pool holds attempts
/// past its free seats, or when it had no free seat (`free`, read before
/// the claims of this step), a doorbell of one of its task routes rang
/// (`rung`), and a due attempt of the budget is still unclaimed after the
/// claim turn.
async fn preempt_lingering_wake_ups(serving: &Serving, free: FreeCapacity, rung: &RungTurns) {
    for budget in serving.claim_plan.budgets() {
        let holders = seat_holders(serving.claim_plan, budget);
        let waiting_past_free = serving
            .children
            .waiting_past_free_of(budget)
            .saturating_add(serving.ahead.waiting_of(budget, serving.claim_plan))
            .saturating_add(waiting_for_the_place_of_a_seat(&serving.children, budget));
        let open_seats = open_seats(free, budget);
        let doorbell = match rung.attempt_rang(budget) || rung.wake_up_rang(budget) {
            true => Doorbell::Rang,
            false => Doorbell::Quiet,
        };
        let unclaimed_due = match (waiting_past_free, open_seats, doorbell) {
            (0, 0, Doorbell::Rang)
                if holders
                    .iter()
                    .any(|holder| serving.live_wake_ups.has_of(*holder)) =>
            {
                unclaimed_due_of(serving, budget, rung).await
            }
            (0, 0, Doorbell::Rang) | (0, 0, Doorbell::Quiet) | (0, 1.., _) | (1.., _, _) => {
                UnclaimedDue::None
            }
        };
        let demand = SeatDemand {
            waiting_past_free,
            open_seats,
            doorbell,
            unclaimed_due,
        };
        match demand.needs_a_seat() {
            NeedsASeat::Yes => {
                for holder in holders {
                    let _signalled: usize = serving.live_wake_ups.preempt_lingering_of(holder);
                }
            }
            NeedsASeat::No => {}
        }
    }
}

/// The budgets whose lingering wake-ups can hold a seat that `budget` needs:
/// itself, and with an isolated child that starts on demand each other one too,
/// because that child takes the place of a shared seat. Pure.
fn seat_holders(plan: ClaimPlan, budget: ExecutionMode) -> Vec<ExecutionMode> {
    match (plan.starts_isolated_on_demand(), budget) {
        (false, _) => vec![budget],
        (true, ExecutionMode::Isolated) => plan.budgets(),
        (true, ExecutionMode::SharedAsync | ExecutionMode::SharedThread) => {
            vec![budget, ExecutionMode::Isolated]
        }
    }
}

/// The isolated work of `budget` that waits for a shared seat to get free, on a
/// worker whose isolated child starts on demand.
fn waiting_for_the_place_of_a_seat(children: &WorkerChildren, budget: ExecutionMode) -> u32 {
    match (budget, children.on_demand()) {
        (ExecutionMode::Isolated, Some(on_demand)) if on_demand.seat().waits_for_seat() => 1,
        (ExecutionMode::Isolated | ExecutionMode::SharedAsync | ExecutionMode::SharedThread, _) => {
            0
        }
    }
}

/// Whether a doorbell of a task route of a budget rang before a claim step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Doorbell {
    Rang,
    Quiet,
}

/// Whether a due attempt of a budget is still unclaimed after the claim turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnclaimedDue {
    Some,
    None,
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
    pub doorbell: Doorbell,
    /// Whether a due attempt of the budget is still unclaimed after the claim
    /// turn.
    pub(super) unclaimed_due: UnclaimedDue,
}

impl SeatDemand {
    /// The budget needs a seat when attempts wait in its pool past its
    /// free seats, or when it had no free seat, a doorbell of one of its
    /// task routes rang, and a due attempt of the budget is still unclaimed
    /// after the claim turn. Pure.
    pub(super) const fn needs_a_seat(self) -> NeedsASeat {
        match (
            self.waiting_past_free,
            self.open_seats,
            self.doorbell,
            self.unclaimed_due,
        ) {
            (1.., _, _, _) | (0, 0, Doorbell::Rang, UnclaimedDue::Some) => NeedsASeat::Yes,
            (0, 1.., _, _)
            | (0, 0, Doorbell::Quiet, _)
            | (0, 0, Doorbell::Rang, UnclaimedDue::None) => NeedsASeat::No,
        }
    }
}

/// The free seats of `budget`: the pools count the wake-ups and the tasks
/// that wait for a seat against them.
fn open_seats(free: FreeCapacity, budget: ExecutionMode) -> usize {
    usize::try_from(free.of(budget)).unwrap_or(usize::MAX)
}

/// The claim-ahead room of the task claim: the claim-ahead option less the
/// tasks that already wait in the pools past their free seats and the
/// attempts held in `ahead`.
fn ahead_room(serving: &Serving) -> usize {
    let waiting = serving
        .children
        .tasks_claimed_ahead()
        .saturating_add(u32::try_from(serving.ahead.len()).unwrap_or(u32::MAX));
    claim_ahead_room(serving.claim_ahead, waiting)
}

/// The attempts that the claim may take ahead of the free seats: the
/// claim-ahead option `claim_ahead` less the tasks `waiting` that already
/// wait in the pools past their free seats. Pure.
pub(super) fn claim_ahead_room(claim_ahead: u32, waiting: u32) -> usize {
    usize::try_from(claim_ahead.saturating_sub(waiting)).unwrap_or(usize::MAX)
}

/// Whether an attempt or a wake-up of `budget` is due and unclaimed, for each kind
/// whose doorbell `rung` names.
///
/// Errors: a check failed; nothing was written.
async fn has_unclaimed_due(
    serving: &Serving,
    budget: ExecutionMode,
    rung: &RungTurns,
) -> Result<bool, crate::worker::worker::WorkerCoordinatorError> {
    let modes = serving.claim_plan.served_by(budget);
    let coordinator = &serving.coordinator;
    if rung.attempt_rang(budget)
        && coordinator
            .has_due_unclaimed_attempt(ClaimedModes::Only(&modes))
            .await?
    {
        return Ok(true);
    }
    if !rung.wake_up_rang(budget) {
        return Ok(false);
    }
    let held_runs = serving.dispatched.wake_ups.held_runs();
    let held: Vec<Uuid> = held_runs.into_iter().collect();
    coordinator.has_due_unclaimed_wake_up(&modes, &held).await
}

/// Whether an attempt or a wake-up of `budget`, of the kinds whose doorbells
/// `rung` names, is due and unclaimed. A failed check is logged and finds none: the
/// linger time is the bound.
async fn unclaimed_due_of(
    serving: &Serving,
    budget: ExecutionMode,
    rung: &RungTurns,
) -> UnclaimedDue {
    match has_unclaimed_due(serving, budget, rung).await {
        Ok(true) => UnclaimedDue::Some,
        Ok(false) => UnclaimedDue::None,
        Err(error) => {
            tracing::warn!(
                %error,
                ?budget,
                "could not check for unclaimed due work after a doorbell ({error}); leaving \
                 lingering wake-ups alone"
            );
            UnclaimedDue::None
        }
    }
}

/// Claims and begins, for each budget whose turn is in `chosen` (every budget
/// after a reconcile, which can release entries), the due wake-ups
/// of the routes that the budget serves, strictly into its open seats (zero
/// prefetch), and dispatches each to the pool of the budget; a claimed
/// fresh-process confirmation goes to the isolated pool not begun. A turn after
/// one that found the cluster without a free permit sends no claim. Returns how
/// many it claimed for a seat, and what its turns saw of the permits of the cluster.
async fn claim_wake_ups(
    serving: &Serving,
    seats: &mut PlacesHeld,
    chosen: &ChosenTurns,
    rest: &mut StepRest,
    stop: &CancellationToken,
) -> (usize, ClusterPermits) {
    let mut cluster = ClusterPermits::default();
    let dispatch = match &serving.wake_ups {
        WakeUpService::Dispatching(dispatch) => dispatch,
        WakeUpService::NotServed => return (0, cluster),
    };
    let reconciles = serving.coordinator.take_wake_up_claim_reconcile_needed();
    if reconciles {
        reconcile_claimed_wake_ups_after_failed_claim(serving).await;
    }
    let mut begun = 0_usize;
    for budget in serving.claim_plan.budgets() {
        let this_turn = ClaimTurn::WakeUpsOf(budget);
        if !reconciles && !chosen.has(this_turn) {
            continue;
        }
        if cluster == ClusterPermits::NoneFree {
            rest.note_full_cluster(this_turn);
            continue;
        }
        let turn = claim_wake_ups_of(serving, dispatch, budget, seats.left(), stop).await;
        rest.note(this_turn, turn.left);
        cluster = cluster.after(turn.left);
        let left = free_after_turn(serving.claim_plan, seats.left(), budget, turn.begun);
        seats.keep_at_most(left);
        begun = begun.saturating_add(turn.begun);
    }
    (begun, cluster)
}

/// What one claim turn of the wake-ups of one budget did.
struct WakeUpTurnEnd {
    /// The wake-ups that it began, the confirmations that it submitted, and
    /// the claims that its begins settled.
    begun: usize,
    /// What its claim left in its routes.
    left: LeftInRoutes,
}

impl WakeUpTurnEnd {
    /// The turn claimed nothing and read no route.
    const NOT_RUN: Self = Self {
        begun: 0,
        left: LeftInRoutes::NotRead,
    };
}

/// Claims and begins the due wake-ups of the routes that `budget` serves,
/// strictly into its open seats, and dispatches each to the pool of the
/// budget. A failed turn is logged; the next step claims again.
///
/// The claim skips the runs whose earlier wake-up the worker still holds
/// (read before the claim): the end of a held wake-up reaches the database
/// (the child's commit, the release at a child exit) before its task
/// settles it and forgets the run, and the claim loop runs meanwhile. Only
/// the claim loop adds a run to the held wake-ups, so a run that was not
/// held at the read is not held when its claim is dispatched, and
/// [`DispatchedWakeUps::keep`](super::child_exits::DispatchedWakeUps::keep)
/// never meets a second wake-up of one run.
async fn claim_wake_ups_of(
    serving: &Serving,
    dispatch: &WakeUpDispatch,
    budget: ExecutionMode,
    free: FreeCapacity,
    stop: &CancellationToken,
) -> WakeUpTurnEnd {
    let open = open_seats(free, budget);
    if open == 0 {
        return WakeUpTurnEnd::NOT_RUN;
    }
    let modes = serving.claim_plan.served_by(budget);
    let held = dispatch
        .dispatched
        .wake_ups
        .held_runs()
        .into_iter()
        .collect();
    let turn = match serving
        .coordinator
        .run_wake_up_claim_turn(&modes, open, held, stop)
        .await
    {
        Ok(turn) => turn,
        Err(error) => {
            serving.coordinator.note_wake_up_claim_reconcile_needed();
            tracing::warn!(
                %error,
                "a wake-up claim turn of the worker failed ({error}); it claims again and the \
                 next claim pass reconciles the wake-ups claimed after its claim"
            );
            return WakeUpTurnEnd::NOT_RUN;
        }
    };
    // a begin that gave its entry back owes notices too: its route, and its permit
    drain_after_settled_claims(serving, turn.reconciled_without_dispatch);
    let left = turn.left;
    let begun = turn
        .ready_to_dispatch
        .len()
        .saturating_add(turn.confirmations.len())
        .saturating_add(turn.settled_without_dispatch);
    for wake_up in turn.ready_to_dispatch {
        dispatch_wake_up(dispatch, budget, wake_up);
    }
    for claimed in turn.confirmations {
        dispatch_confirmation(dispatch, Confirmation::Claimed(claimed));
    }
    for claimed in &turn.unbegun {
        release_unbegun_wake_up(dispatch, claimed);
    }
    WakeUpTurnEnd { begun, left }
}

/// Starts a drain when a claim turn settled `settled` claims with no dispatch:
/// such a settle ends, parks or releases an entry, which can owe a notice.
fn drain_after_settled_claims(serving: &Serving, settled: usize) {
    if settled > 0 {
        serving.coordinator.poke_owed_notices();
    }
}

/// Releases the claimed wake-up `claimed`, which the claim pass did not begin
/// because the worker stops, on a task of its own: back to waiting, due at
/// once for any worker. The run is held until the release ended, and the
/// release counts as a wake-up that no child took.
fn release_unbegun_wake_up(dispatch: &WakeUpDispatch, claimed: &ClaimedWakeUp) {
    let (run, class, generation) = (
        claimed.workflow_run_id,
        claimed.retention_class_id,
        claimed.claim_generation,
    );
    dispatch.dispatched.wake_ups.hold_unbegun(run);
    let release = dispatch.clone();
    dispatch.tasks.spawn(EndSubject::WakeUp(run), async move {
        let released = release
            .coordinator
            .release_unbegun_claim(run, class, generation)
            .await;
        let key = WakeUpFenceKey::new(run, generation);
        count_release(&release, key, NotRunCause::PoolStopping, released);
        forget_settled(&release, run, LeftOfRun::MaybeADueWakeUp);
    });
}

/// Dispatches each attempt of `turn`, submits each claimed task
/// confirmation to the isolated pool not begun, and keeps each attempt that
/// waits for a seat, or for the reply of its begin, with its lease renewed;
/// writes the end of each attempt that no child runs and releases each claim
/// that the turn did not begin, each on a task of its own. Returns how many
/// attempts it dispatched, submitted, kept for a seat or ended, or moved to the
/// `ISOLATED` route of their queue (the next claim step can take those), with
/// those that the begins of the turn settled: a turn that only parked its
/// claims is no empty turn, and due work can wait behind them.
fn dispatch_turn(serving: &Serving, turn: WorkerClaimTurn) -> usize {
    let taken = turn
        .ready_to_dispatch
        .len()
        .saturating_add(turn.confirmations.len())
        .saturating_add(turn.claimed_ahead.len())
        .saturating_add(turn.ends_before_launch.len())
        .saturating_add(turn.moved_to_isolated_route)
        .saturating_add(turn.settled_without_dispatch);
    if turn.moved_to_isolated_route > 0 {
        if let Some(on_demand) = serving.children.on_demand() {
            on_demand.seat().look_at_the_next_step();
        }
    }
    let now = Instant::now();
    for attempt in turn.claimed_ahead.iter().chain(&turn.begin_unanswered) {
        attempt.read.hold.renew_lease_from(now);
    }
    serving.ahead.keep(turn.begin_unanswered, now);
    serving.ahead.keep(turn.claimed_ahead, now);
    serving.freed.ring_filler();
    for unbegun in turn.unbegun {
        release_on_a_task(serving, unbegun);
    }
    for dispatchable in turn.ready_to_dispatch {
        dispatch(serving, dispatchable);
    }
    for owed in turn.ends_before_launch {
        settle_before_launch(serving, owed);
    }
    for confirmation in turn.confirmations {
        let parts = ConfirmationServing {
            coordinator: &serving.coordinator,
            writer: &serving.writer,
            children: &serving.children,
            held_ends: &serving.held_ends,
            queue_names: &serving.queue_names,
            options_cache: &serving.options_cache,
            settle_tasks: &serving.settle_tasks,
            dispatched: &serving.dispatched,
            freed: &serving.freed,
            ended_spans: &serving.telemetry.ended_spans,
        };
        dispatch_attempt_confirmation(&parts, confirmation);
    }
    taken
}

/// Releases the claim `unbegun` on a task of its own ([`release_unbegun`]), and
/// drains the notices that the release owes.
/// The claim loop skipped its run while the worker held it, so an attempt that
/// is due at once wakes the loop after its claim is forgotten.
fn release_on_a_task(serving: &Serving, unbegun: UnbegunClaim) {
    let writer = serving.writer.clone();
    let freed = Arc::clone(&serving.freed);
    let coordinator = Arc::clone(&serving.coordinator);
    let subject = EndSubject::TaskRun(unbegun.claimed.task_run_id);
    serving.settle_tasks.spawn(subject, async move {
        let due = unbegun.due;
        release_unbegun(writer, unbegun).await;
        coordinator.poke_owed_notices();
        match due {
            ReleaseDue::AtOnce => freed.give_back(LeftOfRun::MaybeADueAttempt),
            // The release rang the route, and the claims read the due time.
            ReleaseDue::After(_) => {}
        }
    });
}

/// Releases the claim `unbegun`, which no child took, held and sent by the
/// resend rule of the end path ([`OutcomeWriter::release_unreached`], which
/// logs what came of it). The worker holds the claim until the release ended.
async fn release_unbegun(writer: OutcomeWriter, unbegun: UnbegunClaim) {
    let UnbegunClaim {
        claimed,
        hold,
        due,
        reason,
    } = unbegun;
    hold.stop_renewing();
    let settlement = writer.release_unreached(&claimed, due, reason).await;
    hold.settled_as(settlement);
}

/// Writes the end of `owed`, a begun attempt that no child runs, on a task of
/// its own: the write can wait as long as `T_self`, and the claim loop and the
/// attempts that were claimed with it do not wait for it. An end that is not
/// written is logged with the attempt.
///
/// The end is in transit from here on: the claim gate counts it and the stop
/// of the worker waits for it. The claim loop wakes when it is written.
fn settle_before_launch(serving: &Serving, owed: EndBeforeLaunch) {
    let coordinator = Arc::clone(&serving.coordinator);
    let freed = Arc::clone(&serving.freed);
    let subject = EndSubject::TaskRun(owed.attempt.task_run_id);
    let (hand_over, no_slot_holds_it) = serving.held_ends.hand_over(subject);
    drop(no_slot_holds_it);
    serving.settle_tasks.spawn(subject, async move {
        if let Err(error) = coordinator.settle_before_launch(&owed).await {
            let log = owed.attempt.log();
            tracing::error!(
                task_run_id = %owed.attempt.task_run_id,
                attempt = log.attempt.get(),
                workflow_run_id = log.step.run_field(),
                step_seq = log.step.seq_field(),
                trace_id = log.trace_id.log_field(),
                cause = ?owed.cause,
                %error,
                "the end of an attempt that no child runs was not written: {error}"
            );
        }
        drop(hand_over);
        coordinator.poke_owed_notices();
        freed.give_back(LeftOfRun::MaybeADueAttempt);
    });
}

/// Sends one begun attempt to the pool of its class, and starts the task
/// that writes its end. An attempt whose input is not text is ended at once
/// as `STORED_INPUT_UNREADABLE`.
fn dispatch(serving: &Serving, dispatchable: DispatchableAttempt) {
    let DispatchableAttempt {
        attempt,
        input,
        requires_fresh_isolated_process,
    } = dispatchable;
    match child_run_of_cached(
        &attempt,
        input,
        &serving.queue_names,
        &serving.options_cache,
    ) {
        ChildRun::Ready(claimed) => {
            let task = claimed.task.clone();
            serving.telemetry.telemetry.claimed(&QueueWaitFacts {
                queue_name: &task.queue_name,
                execution: task.execution,
                due_at: attempt.due_at,
                claimed_at: attempt.claimed_at,
            });
            serving.dispatched.attempts.keep(DispatchedAttempt {
                attempt,
                task: task.clone(),
            });
            let claim_read = ClaimRead::now();
            let subject = EndSubject::TaskRun(task.task_id);
            let (watch, receipt) = watched_placement(&serving.held_ends, subject);
            let child = match requires_fresh_isolated_process {
                true => ChildOfRun::FreshChild,
                false => ChildOfRun::AnyChild,
            };
            let submitted = serving.children.submit_watched(*claimed, child, watch);
            let paths = EndPaths {
                writer: serving.writer.clone(),
                coordinator: Arc::clone(&serving.coordinator),
                dispatched: Arc::clone(&serving.dispatched),
                freed: Arc::clone(&serving.freed),
                telemetry: serving.telemetry.telemetry.clone(),
                ended_spans: serving.telemetry.ended_spans.clone(),
                claim_read,
            };
            serving
                .settle_tasks
                .spawn(subject, settle_attempt(paths, task, submitted, receipt));
        }
        ChildRun::InputNotText => settle_before_launch(
            serving,
            EndBeforeLaunch {
                attempt,
                cause: NoLaunchCause::InputNotText,
            },
        ),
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
    freed: Arc<FreedSeats>,
    /// The telemetry of the worker.
    telemetry: WorkerTelemetry,
    /// Where the facts of the span of an attempt that the worker ended go.
    ended_spans: WorkerEndedSpans,
    /// When the worker read the claim result of the attempt.
    claim_read: ClaimRead,
}

/// Forgets the dispatched attempt before the freed seat wakes the claim loop:
/// a claim that wakes on the seat sees no attempt of the worker.
pub(super) fn forget_attempt_then_notify(forget: impl FnOnce(), notify: impl FnOnce()) {
    forget();
    notify();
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
    #[cfg(any(test, feature = "test-support"))]
    super::seat_notify_probe::before_end_write(
        super::seat_notify_probe::SettlePath::Attempt,
        &task.task_name,
        task.task_id,
        &paths.dispatched,
    )
    .await;
    let settlement = match end {
        AttemptEnd::LostWithChild(share) => {
            let (settlement, decision) =
                settle_exit_share(&paths.coordinator, &paths.dispatched, &share).await;
            offer_lost_span(&paths.ended_spans, &task, &placement.placement(), decision);
            settlement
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
        | AttemptEnd::ReleasedAtDrain { .. }
        | AttemptEnd::Cancelled(_)
        | AttemptEnd::ClaimLost(_)) => {
            let placed = placement.placement();
            paths
                .telemetry
                .attempt_placed(&task, paths.claim_read, &placed);
            let killed_at_deadline = matches!(
                own,
                AttemptEnd::TimedOut {
                    seen: TimeoutSeen::AtKill | TimeoutSeen::AtKillExitNotSeen,
                    ..
                }
            );
            let read = paths.writer.read_end(&task, own);
            if killed_at_deadline {
                offer_killed_span(&paths.ended_spans, &task, &placed, &read);
            }
            paths
                .telemetry
                .around_end_write(&task, &placed, read, |read| {
                    paths.writer.write_end(&task, read)
                })
                .await
        }
    };
    drop(placement);
    #[cfg(any(test, feature = "test-support"))]
    super::seat_notify_probe::before_forget(
        super::seat_notify_probe::SettlePath::Attempt,
        &task.task_name,
        task.task_id,
        &paths.dispatched,
    )
    .await;
    forget_attempt_then_notify(
        || paths.dispatched.attempts.forget(task.task_id, settlement),
        || paths.freed.give_back(LeftOfRun::of_attempt(settlement)),
    );
    log_settlement(&task, settlement);
}

/// The attempt of `task` ended at the kill of its child at the deadline
/// (`read`): offer the facts of its span to the handler child, which makes
/// the span that the killed child never ended.
pub(super) fn offer_killed_span(
    ended_spans: &WorkerEndedSpans,
    task: &ClaimedTask,
    placed: &ChildPlacement,
    read: &ReadEnd,
) {
    let ReadEnd::Failed {
        seat_end,
        error_code,
        ..
    } = read
    else {
        return;
    };
    let Some(error_code) = BuiltInCode::from_str_code(error_code) else {
        let log = task.log();
        tracing::error!(
            task_run_id = %task.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            "the code {error_code} of an attempt that the worker ended is no built-in code; its \
             span is not sent"
        );
        return;
    };
    offer_decided_span(ended_spans, task, placed, *seat_end, error_code);
}

/// The attempt of `task` was lost with its child, and the coordinator
/// decided its end (`decision`): offer the facts of its span to the handler
/// child, which makes the span that the lost child never ended.
pub(super) fn offer_lost_span(
    ended_spans: &WorkerEndedSpans,
    task: &ClaimedTask,
    placed: &ChildPlacement,
    decision: ExitDecision,
) {
    offer_decided_span(
        ended_spans,
        task,
        placed,
        decision.seat_end,
        decision.error_code,
    );
}

/// Offer the span facts of an attempt that the worker ended with `seat_end`
/// and `error_code`, when the attempt was placed in a child.
fn offer_decided_span(
    ended_spans: &WorkerEndedSpans,
    task: &ClaimedTask,
    placed: &ChildPlacement,
    seat_end: SeatEndCode,
    error_code: BuiltInCode,
) {
    let ChildPlacement::Placed(placed) = placed else {
        return;
    };
    let _sent = ended_spans.attempt_ended(
        task,
        WorkerDecidedEnd {
            seat_end,
            error_code,
            child_execution: placed.child_execution,
            started_at: placed.wall,
            ended_at: chrono::Utc::now(),
        },
    );
}

/// Logs a settlement that left the row to recovery or wrote nothing that
/// the attempt owed.
pub fn log_settlement(task: &ClaimedTask, settlement: Settlement) {
    let log = task.log();
    match settlement {
        Settlement::Written(_) | Settlement::NotHeld | Settlement::RecordedByCancel => {}
        Settlement::LeftToRecovery
        | Settlement::EndWriteSpanEnded(_)
        | Settlement::EndBatcherClosed(_)
        | Settlement::HeldEndsAtBound
        | Settlement::WriteFailed => tracing::warn!(
            task_run_id = %task.task_id,
            attempt = log.attempt.get(),
            workflow_run_id = log.step.run_field(),
            step_seq = log.step.seq_field(),
            trace_id = log.trace_id.log_field(),
            settlement = ?settlement,
            "the end of the attempt was not written; its row waits for recovery"
        ),
    }
}

/// What a wait of the claim loop took: the claim turns that can find work, and
/// whether the listener reconnected.
struct TakenWakes {
    rung: RungTurns,
    gap: ListenerGap,
}

/// What ended a wait of the claim loop.
#[derive(Debug, PartialEq, Eq)]
enum WorkWake {
    /// The stop token cancelled.
    Stopped,
    /// The end of a run was written, and its seat was freed before.
    CapacityReleased,
    /// A place of a child is open, or the buffer has room again.
    RoomOpened,
    /// A child became ready.
    ChildReady,
    /// The wait took as long as it may: a later due time came, or the safety
    /// poll interval elapsed.
    WaitEnded,
    /// A claim wake of the listener.
    Claim(ClaimWake),
}

/// Waits for `stop`, `freed`, `board.child_ready()`, `wait_end`, or `wakes.next()`.
async fn select_work_wake(
    stop: &CancellationToken,
    freed: &FreedSeats,
    board: &crate::worker::executor::slots::board::PoolBoard,
    wakes: &ClaimWakes,
    wait_end: TokioInstant,
) -> WorkWake {
    tokio::select! {
        () = stop.cancelled() => WorkWake::Stopped,
        () = freed.next() => WorkWake::CapacityReleased,
        () = freed.room() => WorkWake::RoomOpened,
        () = board.child_ready() => WorkWake::ChildReady,
        () = tokio::time::sleep_until(wait_end) => WorkWake::WaitEnded,
        wake = wakes.next() => WorkWake::Claim(wake),
    }
}

/// Whether a claim can find work for a freed seat.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FreedSeatWork {
    Some,
    /// The seat stays free until the next wake.
    None,
}

/// Whether a claim can find work for a seat that was freed after the step that
/// left `rest`: due entries that the last turns left, an attempt claimed ahead, or
/// an entry of a run that the worker forgot. The turns passed over such an entry
/// and no notice comes for it, so the turns of its kind are noted in `rung`.
fn freed_seat_work(serving: &Serving, rest: &StepRest, rung: &mut RungTurns) -> FreedSeatWork {
    let left = serving.freed.take_left();
    for budget in serving.claim_plan.budgets() {
        match left.attempts {
            LeftEntry::MaybeDue => rung.note_attempt_of(budget),
            LeftEntry::None => {}
        }
        match left.wake_ups {
            LeftEntry::MaybeDue => rung.note_wake_up_of(budget),
            LeftEntry::None => {}
        }
    }
    match (left.attempts, left.wake_ups) {
        (LeftEntry::MaybeDue, _) | (_, LeftEntry::MaybeDue) => FreedSeatWork::Some,
        (LeftEntry::None, LeftEntry::None) if rest.needs_a_seat() || serving.ahead.len() > 0 => {
            FreedSeatWork::Some
        }
        (LeftEntry::None, LeftEntry::None) => FreedSeatWork::None,
    }
}

/// Waits for a claim wake of `wakes`, a freed seat with work
/// ([`freed_seat_work`]), a ready child, the end of the wait of `rest`
/// ([`StepRest::wait_end`]) or `stop`. After a
/// doorbell or a reconnect it takes at most [`DOORBELLS_TAKEN_PER_WAKE`] more
/// pending wakes, which the next claim turn answers too. A listener that
/// stopped is the death of the claim wake listener
/// ([`ServiceLoop::ClaimWakeListener`]). Gives the claim turns that can find
/// work, and whether a gap of a reconnect was taken.
async fn wait_for_work(
    serving: &Serving,
    wakes: &mut ClaimWakes,
    rest: &StepRest,
    stop: &CancellationToken,
) -> TakenWakes {
    let wait_end = rest.wait_end();
    let board = serving.children.board();
    let mut rung = RungTurns::default();
    let woke = loop {
        let woke = select_work_wake(stop, &serving.freed, board, wakes, wait_end).await;
        match woke {
            WorkWake::CapacityReleased => {}
            // The next step has work only when the last one left some that a place can take.
            WorkWake::RoomOpened
                if !rest.needs_a_place_alone()
                    && (serving.claim_ahead == 0 || !rest.can_claim_ahead()) =>
            {
                continue
            }
            WorkWake::RoomOpened
            | WorkWake::Stopped
            | WorkWake::ChildReady
            | WorkWake::WaitEnded
            | WorkWake::Claim(_) => break woke,
        }
        #[cfg(any(test, feature = "test-support"))]
        super::seat_notify_probe::claim_loop_woke_on_a_freed_seat(&serving.dispatched);
        match freed_seat_work(serving, rest, &mut rung) {
            FreedSeatWork::Some => break woke,
            FreedSeatWork::None => {}
        }
    };
    #[cfg(test)]
    super::claim_count_tests::step_begins(&woke);
    rest.ring_those_due_by(TokioInstant::now(), &mut rung);
    let mut gap = ListenerGap::NoGap;
    match woke {
        WorkWake::CapacityReleased
        | WorkWake::RoomOpened
        | WorkWake::Stopped
        | WorkWake::ChildReady
        | WorkWake::WaitEnded => {}
        WorkWake::Claim(wake @ (ClaimWake::Rang(_) | ClaimWake::Reconnected)) => {
            if wake == ClaimWake::Reconnected {
                serving
                    .telemetry
                    .telemetry
                    .listener_event(ListenerEvent::Reconnected);
            }
            note_wake(&mut rung, wake);
            gap = ListenerGap::of(wake);
            let _taken: usize = wakes.take_pending(DOORBELLS_TAKEN_PER_WAKE, &mut rung, &mut gap);
        }
        WorkWake::Claim(ClaimWake::ListenerStopped) => {
            serving
                .telemetry
                .telemetry
                .listener_event(ListenerEvent::Stopped);
            wakes.note_listener_stopped();
            serving
                .deaths
                .record_listener_stopped(ServiceLoop::ClaimWakeListener);
        }
    }
    match gap {
        ListenerGap::Reconnected => rung.note_every_turn(),
        ListenerGap::NoGap => {}
    }
    TakenWakes { rung, gap }
}

/// Runs the recovery turns and the purge turns beside each other, each under
/// `supervision`, until the serve stop. A purge turn can take long: the
/// recovery turns keep their interval beside it, and the stop does not wait
/// for its end.
///
/// Each loop is boxed: a debug build keeps a stack slot for each loop future
/// that the serve holds.
async fn recovery_and_purge_loops(
    coordinator: &Arc<WorkerCoordinator>,
    schedule: RecoverySchedule,
    supervision: &Supervision<'_>,
) {
    let stop = supervision.serve_stop;
    let (_recovery, _purge) = tokio::join!(
        supervision.run(
            ServiceLoop::RecoveryTurns,
            Box::pin(recovery_loop(coordinator, schedule, stop)),
        ),
        supervision.run(
            ServiceLoop::PurgeTurns,
            Box::pin(on_own_task(purge_turns(
                Arc::clone(coordinator),
                stop.clone(),
            ))),
        ),
    );
}

/// What the recovery loop does next.
enum RecoveryWake {
    Turn,
    LostEndLook,
}

/// Runs a recovery turn every `turn_every` of `schedule` until `stop` is cancelled, and one at
/// the end of the settle span of a dead worker: its begun work does not wait for
/// the next regular turn too. A turn
/// also ends the begun attempts that this worker lost sight of
/// ([`end_unsettled_attempts`]). Between the turns it looks for the lost ends of
/// this worker, when `schedule` says and when a look is asked for
/// ([`look_for_lost_ends`]). Each turn runs on a task of its own
/// ([`on_own_task`]): its relay step applies held commands, the deepest work
/// of a worker.
async fn recovery_loop(
    coordinator: &Arc<WorkerCoordinator>,
    schedule: RecoverySchedule,
    stop: &CancellationToken,
) {
    let RecoverySchedule {
        turn_every,
        lost_ends,
    } = schedule;
    let mut watch = LostEndWatch::start(lost_ends, Instant::now());
    let mut last_turn = Instant::now();
    loop {
        let now = Instant::now();
        let regular = (last_turn + turn_every).saturating_duration_since(now);
        let turn_in = match coordinator.next_settlement_after(now) {
            NextSettlement::NoneOpen => regular,
            NextSettlement::At(ends_at) => regular.min(ends_at.saturating_duration_since(now)),
        };
        let look_in = watch.next_look_at().saturating_duration_since(now);
        let wake = tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(turn_in) => RecoveryWake::Turn,
            () = tokio::time::sleep(look_in) => RecoveryWake::LostEndLook,
            () = coordinator.lost_end_look_asked() => RecoveryWake::LostEndLook,
        };
        match wake {
            RecoveryWake::LostEndLook => watch = look_for_lost_ends(coordinator, watch).await,
            RecoveryWake::Turn => {
                let turn_coordinator = Arc::clone(coordinator);
                let turn_stop = stop.clone();
                let _report = on_own_task(async move {
                    #[cfg(any(test, feature = "test-support"))]
                    super::loop_tasks::unit_runs(ServiceLoop::RecoveryTurns);
                    end_unsettled_attempts(&turn_coordinator).await;
                    Box::pin(turn_coordinator.run_recovery_turn(Instant::now(), &turn_stop)).await
                })
                .await;
                last_turn = Instant::now();
            }
        }
    }
}

/// One look for the lost ends of the worker
/// ([`WorkerCoordinator::look_for_lost_ends`]), on a task of its own; gives
/// `watch` back. A failed look is logged; the next one tries again. It also asks the next
/// claim pass for a reconcile of the claimed wake-ups: a claim pass sends no claim beside
/// it, so one reading is enough there. Without this look a wake-up that the database
/// shows claimed by this worker, and that the worker never held, would stay until the
/// worker stops: its beats keep the claim of it alive.
async fn look_for_lost_ends(
    coordinator: &Arc<WorkerCoordinator>,
    mut watch: LostEndWatch,
) -> LostEndWatch {
    let coordinator = Arc::clone(coordinator);
    coordinator.note_wake_up_claim_reconcile_needed();
    on_own_task(async move {
        match coordinator
            .look_for_lost_ends(&mut watch, Instant::now())
            .await
        {
            Ok(0) => {}
            Ok(ended) => tracing::warn!(
                worker_id = coordinator.worker_id(),
                ended,
                "the worker ended {ended} begun attempt(s) that it did not hold any more"
            ),
            Err(error) => tracing::warn!(
                worker_id = coordinator.worker_id(),
                %error,
                "the look for lost ends of the worker failed ({error}); the next look tries again"
            ),
        }
        watch
    })
    .await
}

/// Ends the begun attempts that this worker lost sight of
/// ([`WorkerCoordinator::end_unsettled_attempts`]). A failed turn is logged;
/// the next recovery turn ends them.
async fn end_unsettled_attempts(coordinator: &WorkerCoordinator) {
    match coordinator.end_unsettled_attempts(Instant::now()).await {
        Ok(0) => {}
        Ok(ended) => tracing::warn!(
            worker_id = coordinator.worker_id(),
            ended,
            "the worker ended {ended} begun attempt(s) that it had lost sight of"
        ),
        Err(error) => tracing::warn!(
            worker_id = coordinator.worker_id(),
            %error,
            "the begun attempts that the worker lost sight of were not ended ({error}); the next \
             recovery turn ends them"
        ),
    }
}

/// Renews the leases of the claimed, not begun attempts that the worker
/// holds (the attempts that wait for a seat, for the reply of their begin,
/// or for the fresh child of a confirmation), at the renewal interval of the
/// coordinator, until `stop` is cancelled. A failed renewal is logged; the
/// next turn renews again.
async fn renew_claims_loop(coordinator: &Arc<WorkerCoordinator>, stop: &CancellationToken) {
    let every = coordinator.claim_renewal_interval();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(every) => {}
        }
        let turn_coordinator = Arc::clone(coordinator);
        match on_own_task(async move {
            #[cfg(any(test, feature = "test-support"))]
            super::loop_tasks::unit_runs(ServiceLoop::ClaimRenewal);
            turn_coordinator.renew_held_claims(Instant::now()).await
        })
        .await
        {
            Ok(report) => {
                if report.renewed < report.asked {
                    tracing::info!(
                        asked = report.asked,
                        renewed = report.renewed,
                        "a held claim was not renewed: it ended, or its begin committed"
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

/// Stops a serving worker whose services ended as `services`: the claims
/// that wait for a seat are released, each on a task of its own, the pools
/// stop by their drain timeout (a running wake-up is cancelled; a wake-up
/// that no child took is released unhosted by its task), the stop notice
/// router stops, the subscriptions are dropped, the end path stops after
/// its ends in flight (and closes the relays), the tasks of the attempts,
/// the wake-ups and the releases end, the wake-ups that an error of the last
/// claim pass left claimed are reconciled, with the claims whose give-back
/// failed, then the beats, the spawner and the pools.
async fn stop_serving(
    booted: BootedWorker,
    settle_tasks: SettleTasks,
    services: ServicesEnd,
    wake_ups: &WakeUpService,
    ahead: &ClaimedAhead,
    own_stop: OwnStopPolicy,
) -> WorkerStopped {
    for attempt in ahead.take_all() {
        let unbegun = UnbegunClaim::of_waiting(attempt, ClaimReleaseReason::PoolStopping);
        settle_tasks.spawn(
            EndSubject::TaskRun(unbegun.claimed.task_run_id),
            release_unbegun(booted.serving.writer.clone(), unbegun),
        );
    }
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
        beat_at_death_notice,
        notices,
        handler,
        recovery,
        ..
    } = serving;
    let children = children.stop(drain_timeout).await;
    let stop_routes = router.stop().await;
    drop(notices);
    drop(beat_at_death_notice);
    let end_path = coordinator.shutdown().await;
    let HandlerParts {
        notices: notice_pipeline,
        child: handler_child,
    } = handler;
    notice_pipeline.stop().await;
    let handler_child = handler_child.stop().await;
    settle_tasks.finish().await;
    let releases =
        reconcile_claimed_wake_ups_at_the_stop(&coordinator, recovery.lost_ends.booted_at).await;
    let wake_ups = wake_ups.unhosted();
    beats.stop();
    let spawner = spawner.stop(SPAWNER_STOP_BOUND);
    let own_stop = match own_stop {
        OwnStopPolicy::WriteWhenHoldingNothing => {
            write_own_stop_past_lost_ends(&coordinator, recovery.lost_ends, releases).await
        }
        OwnStopPolicy::LeaveToTheReaper => OwnStopWrite::NotAttempted,
    };
    drop(coordinator);
    let pools = connection.close().await;
    let stopped = WorkerStopped {
        wake_ups,
        app_outbox_relays: services.app_outbox_relays,
        held_command_relay: services.held_command_relay,
        linger_wakes: services.linger_wakes,
        stop_routes,
        children,
        end_path,
        handler_child,
        spawner,
        pools,
        own_stop,
    };
    log_unfinished_parts(&stopped);
    perennial_core_telemetry::telemetry::hierarchy::flush();
    stopped
}

/// Writes the stop of the worker. When an entry of the worker keeps the stop
/// from its row, ends the lost ends of the worker, releases its lost wake-ups, and
/// writes the stop once more: a begun attempt or a wake-up whose end a failover lost is
/// then over here, and not a death span later. A failed end or release is logged; the
/// reaper does that work.
pub(in crate::worker) async fn write_own_stop_past_lost_ends(
    coordinator: &WorkerCoordinator,
    lost_ends: LostEndRule,
    releases: ReleasesAtTheStop,
) -> OwnStopWrite {
    let booted_at = lost_ends.booted_at;
    let first = coordinator.write_own_stop(booted_at).await;
    match first {
        OwnStopWrite::NotMatched => {}
        OwnStopWrite::NotAttempted | OwnStopWrite::Written { .. } | OwnStopWrite::Failed(_) => {
            return first;
        }
    }
    let ended = coordinator
        .end_lost_ends_at_the_stop(booted_at)
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(
                worker_id = coordinator.worker_id(),
                %error,
                "the lost ends of the worker were not ended at its stop ({error}); the reaper \
                 ends the attempts once the worker is declared dead"
            );
            0
        });
    let released = match releases {
        ReleasesAtTheStop::MayTry => coordinator
            .reconcile_claimed_wake_ups(booted_at, &HashSet::new())
            .await
            .map(|reconciled| reconciled.released_unhosted)
            .unwrap_or_else(|error| {
                tracing::warn!(
                    worker_id = coordinator.worker_id(),
                    %error,
                    "the lost wake-ups of the worker were not released at its stop ({error}); \
                     the reaper releases them once the worker is declared dead"
                );
                0
            }),
        ReleasesAtTheStop::WaitedForALock => 0,
    };
    match (ended, released) {
        (0, 0) => first,
        _ => coordinator.write_own_stop(booted_at).await,
    }
}

/// Whether the stop of a worker may still release claimed wake-ups. A release waits for
/// the session that holds its run, up to its deadline, and a stop waits for such a lock
/// once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::worker) enum ReleasesAtTheStop {
    /// No release of this stop waited in the server until its end.
    MayTry,
    /// One did. The reaper releases what is left, once the worker is declared dead.
    WaitedForALock,
}

/// Reconciles the wake-ups that an error of a claim pass, a begin or an end
/// write left claimed, when no later claim pass did, and the claims whose
/// give-back failed: the worker holds no wake-up any more, so each claimed one
/// is released, due at once for any worker. A failed reconcile is logged; the
/// reaper releases them once the worker is declared dead.
pub(in crate::worker) async fn reconcile_claimed_wake_ups_at_the_stop(
    coordinator: &WorkerCoordinator,
    booted_at: DateTime<Utc>,
) -> ReleasesAtTheStop {
    let reconcile_needed = coordinator.take_wake_up_claim_reconcile_needed();
    if !(reconcile_needed || coordinator.keeps_a_wake_up_claim()) {
        return ReleasesAtTheStop::MayTry;
    }
    match coordinator
        .reconcile_claimed_wake_ups(booted_at, &HashSet::new())
        .await
    {
        Ok(reconciled) => {
            tracing::info!(
                released = reconciled.released_unhosted,
                skipped = reconciled.skipped,
                "the claimed wake-ups of the worker were reconciled at its stop"
            );
            ReleasesAtTheStop::MayTry
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "the claimed wake-ups of the worker were not reconciled at its stop ({error}); \
                 the reaper releases them once the worker is declared dead"
            );
            match error.waited_in_the_server() {
                true => ReleasesAtTheStop::WaitedForALock,
                false => ReleasesAtTheStop::MayTry,
            }
        }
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
    let (wake_ups, ahead) = (WakeUpService::NotServed, ClaimedAhead::default());
    in_own_frame(|| {
        stop_serving(
            booted,
            SettleTasks::new(Arc::new(ServiceDeaths::default()), LoopFault::default()),
            services,
            &wake_ups,
            &ahead,
            OwnStopPolicy::WriteWhenHoldingNothing,
        )
    })
    .await
}

#[cfg(test)]
mod forget_order_tests {
    use super::*;

    /// The forgotten attempt leaves the worker before the freed seat wakes its claim loop.
    #[test]
    fn an_attempt_is_forgotten_before_its_freed_seat_is_notified() {
        let order = std::cell::RefCell::new(Vec::new());
        forget_attempt_then_notify(
            || order.borrow_mut().push("forget"),
            || order.borrow_mut().push("notify"),
        );
        assert_eq!(*order.borrow(), ["forget", "notify"]);
    }
}

#[cfg(test)]
mod settlement_log_tests {
    use chrono::Utc;
    use uuid::Uuid;

    use super::log_settlement;
    use crate::worker::executor::protocol::RunWorkflow;
    use crate::worker::executor::slots::{
        ClaimedTask, RetryFacts, Settlement, TerminalState, WrittenEnd,
    };
    use perennial_core_model::core::task::retry::read_stored_options;
    use perennial_core_model::core::task::ExecutionMode;
    use perennial_core_model::core::trace_carrier::StoredTraceId;
    use perennial_core_model::events::{RunTrace, SpanEndState};
    use perennial_core_store::test_support::LogCapture;

    #[test]
    fn log_settlement_names_the_task_on_unwritten_ends_and_leaks_no_result() {
        let now = Utc::now();
        let task_id = Uuid::new_v4();
        let task = ClaimedTask {
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            task_id,
            tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(task_id),
            key: perennial_core_store::broker::terminalization::RunKey::NotRead,
            operation_chain_root: task_id,
            task_name: "sensitive_task".to_owned(),
            queue_name: "default".to_owned(),
            claimed_at: now,
            claim_generation: 1,
            begun_at: now,
            retention_class_id: 1,
            origin: 1,
            execution: ExecutionMode::Isolated,
            workflow: RunWorkflow::NotInWorkflow,
            retry: RetryFacts {
                retry_count: 0,
                max_retries: 0,
            },
            options: read_stored_options(None),
            trace: RunTrace::NoCarrier,
            trace_id: StoredTraceId::NoTraceId,
        };
        let capture = LogCapture::new();
        let _default = capture.set_default();

        for silent in [
            Settlement::Written(WrittenEnd::Terminal(TerminalState::Completed)),
            Settlement::NotHeld,
            Settlement::RecordedByCancel,
        ] {
            log_settlement(&task, silent);
        }
        assert!(capture.events().is_empty(), "{:?}", capture.events());

        let unwritten = [
            Settlement::LeftToRecovery,
            Settlement::EndWriteSpanEnded(SpanEndState::RowUnchanged),
            Settlement::EndBatcherClosed(SpanEndState::CommitUnknown),
            Settlement::HeldEndsAtBound,
            Settlement::WriteFailed,
        ];
        for settlement in unwritten {
            log_settlement(&task, settlement);
        }
        let logged = capture.lines_starting(
            tracing::Level::WARN,
            "the end of the attempt was not written",
        );
        assert_eq!(logged.len(), 5, "{logged:?}");
        let id_text = task_id.to_string();
        for event in &logged {
            assert_eq!(event.field("task_run_id"), Some(id_text.as_str()));
        }
    }
}

#[cfg(test)]
mod one_claim_tests {
    use super::*;

    const ISOLATED: ExecutionMode = ExecutionMode::Isolated;
    const ASYNC: ExecutionMode = ExecutionMode::SharedAsync;
    const THREAD: ExecutionMode = ExecutionMode::SharedThread;

    /// Only a claim that read every mode of a budget tells that none of its entries is due.
    #[test]
    fn the_end_that_the_claim_ahead_saw_counts_for_the_budgets_whose_modes_it_read() {
        let both = ClaimPlan::for_children(1, 1, 0);
        assert_eq!(
            budgets_read_by(both, &both.claimed_ahead_classes()),
            both.budgets()
        );
        // with no thread child, the isolated budget serves the tasks of threads too
        assert_eq!(budgets_read_by(both, &[ISOLATED, THREAD]), [ISOLATED]);
        assert!(budgets_read_by(both, &[ISOLATED]).is_empty());
        let on_demand = ClaimPlan::for_children(0, 1, 0).with_isolated_on_demand();
        let read = budgets_read_by(on_demand, &on_demand.claimed_ahead_classes());
        assert_eq!(read, [ASYNC], "the isolated budget keeps its note");
    }

    #[test]
    fn the_budget_of_every_mode_that_is_claimed_ahead_claims_for_seats_and_buffer_at_once() {
        let on_demand = |plan: ClaimPlan| plan.with_isolated_on_demand();
        for (plan, budget) in [
            (ClaimPlan::for_children(2, 0, 0), Some(ISOLATED)),
            (ClaimPlan::for_children(0, 1, 0), Some(ASYNC)),
            (on_demand(ClaimPlan::for_children(0, 1, 0)), Some(ASYNC)),
            (on_demand(ClaimPlan::for_children(0, 0, 1)), Some(THREAD)),
            // the claim ahead reads the modes of two budgets
            (ClaimPlan::for_children(1, 1, 0), None),
            (on_demand(ClaimPlan::for_children(0, 1, 1)), None),
        ] {
            assert_eq!(budget_of_one_claim(plan), budget, "{plan:?}");
        }
    }
}

#[cfg(test)]
mod wait_tests {
    use futures::FutureExt;

    use super::*;
    use crate::worker::executor::slots::board::{ChildLayout, PoolBoard};

    fn quiet_board() -> PoolBoard {
        PoolBoard::new(ChildLayout {
            isolated: 0,
            shared_async: 0,
            shared_thread: 0,
        })
    }

    /// The end of a wait that something else is to end first.
    fn in_a_minute() -> TokioInstant {
        TokioInstant::now() + Duration::from_secs(60)
    }

    #[tokio::test]
    async fn released_capacity_wakes_claim_wait_before_poll_deadline() {
        let released = FreedSeats::default();
        let cancel = CancellationToken::new();
        let board = quiet_board();
        let wakes = ClaimWakes::ListenerStopped;
        let wait = select_work_wake(&cancel, &released, &board, &wakes, in_a_minute());
        tokio::pin!(wait);
        assert!(wait.as_mut().now_or_never().is_none());

        released.give_back(LeftOfRun::Nothing);
        let wake = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("local capacity wakes the claim loop before polling");
        assert_eq!(wake, WorkWake::CapacityReleased);
    }

    #[tokio::test]
    async fn released_capacity_is_retained_before_claim_wait_starts() {
        let released = FreedSeats::default();
        released.give_back(LeftOfRun::Nothing);
        let cancel = CancellationToken::new();
        let board = quiet_board();
        let wakes = ClaimWakes::ListenerStopped;

        let wake = tokio::time::timeout(
            Duration::from_secs(1),
            select_work_wake(&cancel, &released, &board, &wakes, in_a_minute()),
        )
        .await
        .expect("release before waiting must not lose the wake");
        assert_eq!(wake, WorkWake::CapacityReleased);
        assert!(
            select_work_wake(&cancel, &released, &board, &wakes, in_a_minute())
                .now_or_never()
                .is_none(),
            "an idle worker must not keep waking"
        );
    }

    #[tokio::test]
    async fn a_child_ready_after_a_boot_wakes_the_claim_wait_once() {
        let released = FreedSeats::default();
        let cancel = CancellationToken::new();
        let board = quiet_board();
        let wakes = ClaimWakes::ListenerStopped;
        let wait = select_work_wake(&cancel, &released, &board, &wakes, in_a_minute());
        tokio::pin!(wait);
        assert!(wait.as_mut().now_or_never().is_none());

        board.note_child_ready();
        let wake = tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("a ready child wakes the claim loop before polling");
        assert_eq!(wake, WorkWake::ChildReady);

        board.note_child_ready();
        board.note_child_ready();
        let wake = tokio::time::timeout(
            Duration::from_secs(1),
            select_work_wake(&cancel, &released, &board, &wakes, in_a_minute()),
        )
        .await
        .expect("a ready child noted before the wait must not lose the wake");
        assert_eq!(wake, WorkWake::ChildReady);
        assert!(
            select_work_wake(&cancel, &released, &board, &wakes, in_a_minute())
                .now_or_never()
                .is_none(),
            "two ready children noted during one pass wake one wait"
        );
    }

    #[tokio::test]
    async fn the_claim_wait_ends_when_its_time_comes() {
        let released = FreedSeats::default();
        let cancel = CancellationToken::new();
        let board = quiet_board();
        let wakes = ClaimWakes::ListenerStopped;
        let started = Instant::now();

        let wake = select_work_wake(
            &cancel,
            &released,
            &board,
            &wakes,
            TokioInstant::now() + Duration::from_millis(50),
        )
        .await;

        assert_eq!(wake, WorkWake::WaitEnded);
        assert!(started.elapsed() >= Duration::from_millis(50));
    }
}
