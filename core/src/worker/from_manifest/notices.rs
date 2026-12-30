//! The LISTEN subscriptions of a worker, all on the one process listener of
//! its session URL, opened at the boot after the database start and dropped
//! at the stop before the connection closes:
//!
//! - the claim wakes ([`ClaimWakes`]): the doorbell of each claim route that
//!   the worker serves, task routes (each with the budget that claims it)
//!   and wake-up routes, and the queue pause notice; the claim loop owns
//!   them;
//! - the stop notices (`perennial_task_cancel`): the stop notice router reads
//!   them and polls the stop states of the held attempts at a reconnect and
//!   after each beat;
//! - the relay notice of the Perennial database (`perennial_relay`, payload
//!   `command`): each held call of a caller's transaction owes it, and the
//!   relay loop of the held commands passes once when it starts, at each
//!   notice, at each reconnect of the listener, and
//!   [`RELAY_LISTEN_SAFETY_PASS_EVERY`] after its last pass. The pass at the
//!   start relays the commands whose notice went out before the LISTEN of
//!   this worker (a caller that committed while no worker listened, or while
//!   this worker booted). The safety pass relays the commands whose notice
//!   was lost otherwise, and the rest of a caller's transaction whose relay
//!   stopped before its end (a worker that crashed);
//! - the notices of the waiting runs ([`WaitingRunNotices`],
//!   `perennial_waiting_runs`): the writer of a change that a durable function
//!   run waits for owes the payload `change`, and the writer of a limited run
//!   that arrives later (a run of a caller's transaction, a delayed run) owes
//!   the payload `arrival`. The loop of the waiting runs delivers the change,
//!   or arrives the run at its limit when it is due;
//! - the linger wakes ([`LingerWakeNotices`]): the payloads of each served
//!   wake-up route, whose run ids the linger wake router routes to the
//!   seats that hold the wake-ups.
//! - the death notice of this worker ([`subscribe_death_notice`]): a reaper that
//!   declared it dead owes it, and the worker sends a beat at once.
//!
//! A reconnect of the listener reads as a gap on every subscription, so each
//! of them reads its state again: one claim turn, one stop poll, one relay
//! pass, one round of the waiting runs, one beat.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::boot::ClaimSetup;
use super::supervision::on_own_task;
use crate::worker::death_notice::subscribe_death_notice;
use crate::worker::linger_wakes::LingerWakeNotices;
use crate::worker::relay::{RelayWalk, RELAY_LISTEN_SAFETY_PASS_EVERY};
use crate::worker::waiting_runs::{NextArrival, RoundEnd, WaitingRuns};
use crate::worker::worker::WorkerCoordinator;
use perennial_core_db::db::{PayloadFilter, PayloadSubscription, WakeEvent, WakeSubscription};
use perennial_core_model::core::defaults::{
    RELAY_NOTICE_CHANNEL, RELAY_NOTICE_PAYLOAD, RUN_CHANGED_NOTICE_PAYLOAD,
    RUN_TO_ARRIVE_NOTICE_PAYLOAD, WAITING_RUNS_NOTICE_CHANNEL,
};
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_store::broker::claim_plan::ClaimRoute;
use perennial_core_store::broker::claims::NextDue;
use perennial_core_store::broker::doorbells::{ClaimWakes, PermitOwner, RingDemand};
use perennial_core_store::broker::process_listener::CANCEL_CHANNEL;
use perennial_core_store::broker::process_listener::{
    default_payload_capacity, fixed_channel, ChannelSubscriptionRefused, ProcessListener,
};

/// The subscriptions that the serve loops of a worker own.
pub(crate) struct ServingNotices {
    /// The claim wakes of the claim loop.
    pub(super) claim_wakes: ClaimWakes,
    /// The relay notice of the Perennial database.
    pub(super) held_commands: WakeSubscription,
    /// The notices of the runs that wait for a pass of a worker.
    pub(super) waiting_runs: WaitingRunNotices,
    /// The notices of the served wake-up routes, for the linger wakes.
    pub(super) linger_wakes: Arc<LingerWakeNotices>,
}

/// The two notices of the channel `perennial_waiting_runs`, each with its own
/// passes: a notice of one kind never runs the passes of the other.
pub(super) struct WaitingRunNotices {
    changes: WakeSubscription,
    arrivals: WakeSubscription,
}

/// Every subscription of a worker: the stop notices go to the stop notice
/// router, the death notice to the task that asks for a beat, the others to the
/// serve loops.
pub(super) struct WorkerNotices {
    pub(super) serving: ServingNotices,
    pub(super) stop_notices: PayloadSubscription,
    /// The notice that a reaper declared this worker dead.
    pub(super) death_notice: WakeSubscription,
}

/// The claim routes of `setup` whose doorbells the worker hears, with what
/// the ring of each tells: each task route and each wake-up route, with the
/// budget that claims it. Pure.
pub(super) fn served_route_demands(setup: &ClaimSetup) -> BTreeMap<i32, RingDemand> {
    let task_routes =
        setup
            .routes
            .iter()
            .filter_map(|route| match setup.plan.route(route.execution_mode) {
                ClaimRoute::ServedBy(budget) => {
                    Some((route.route_id, RingDemand::AttemptOf(budget)))
                }
                ClaimRoute::NotServed => None,
            });
    let wake_up_routes = setup.wake_up.routes.iter().filter_map(|route| {
        match setup.plan.route(route.execution_mode) {
            ClaimRoute::ServedBy(budget) => Some((route.route_id, RingDemand::WakeUpOf(budget))),
            ClaimRoute::NotServed => None,
        }
    });
    task_routes.chain(wake_up_routes).collect()
}

/// The owners of the permits that the claims of `setup` use, each with the turns that a free
/// permit can serve: each queue of a served route, and the cluster for every turn. Pure.
pub(super) fn served_permit_demands(setup: &ClaimSetup) -> Vec<(PermitOwner, RingDemand)> {
    let demands = served_route_demands(setup);
    let task_routes = setup
        .routes
        .iter()
        .map(|route| (route.route_id, route.queue_id));
    let wake_up_routes = setup
        .wake_up
        .routes
        .iter()
        .map(|route| (route.route_id, route.queue_id));
    let mut permits = Vec::new();
    for (route_id, queue_id) in task_routes.chain(wake_up_routes) {
        let Some(&demand) = demands.get(&route_id) else {
            continue;
        };
        for owner in [PermitOwner::Queue { queue_id }, PermitOwner::Cluster] {
            if !permits.contains(&(owner, demand)) {
                permits.push((owner, demand));
            }
        }
    }
    permits
}

/// The wake-up routes of `setup` that the children serve: the routes of
/// the wake-ups that this worker claims, whose linger wakes it routes.
/// Pure.
pub(super) fn served_wake_up_route_ids(setup: &ClaimSetup) -> BTreeSet<i32> {
    setup
        .wake_up
        .routes
        .iter()
        .map(|route| route.route_id)
        .collect()
}

/// Subscribes, on `listener`, to the claim wakes of the routes `routes`
/// (with what the ring of each tells), the notices of free permits `permits`, the linger wakes of the wake-up
/// routes `wake_up_route_ids`, the stop notices, the relay notice of the
/// Perennial database, the notices of the waiting runs and the death notice of the
/// worker `worker_id`.
///
/// Errors: [`ChannelSubscriptionRefused`] of the first channel that the
/// listener refuses; every subscription made before it is dropped.
pub(super) async fn subscribe_worker_notices(
    listener: &ProcessListener,
    worker_id: i32,
    routes: &BTreeMap<i32, RingDemand>,
    permits: &[(PermitOwner, RingDemand)],
    wake_up_route_ids: &BTreeSet<i32>,
) -> Result<WorkerNotices, ChannelSubscriptionRefused> {
    let claim_wakes = ClaimWakes::subscribe(listener, routes, permits).await?;
    let linger_wakes = Arc::new(LingerWakeNotices::subscribe(listener, wake_up_route_ids).await?);
    let stop_channel = fixed_channel(CANCEL_CHANNEL);
    let stop_notices = listener
        .subscribe_payloads(stop_channel.clone(), default_payload_capacity())
        .await
        .map_err(|cause| ChannelSubscriptionRefused {
            channel: stop_channel,
            cause,
        })?;
    let held_commands =
        subscribe_payload_wake(listener, RELAY_NOTICE_CHANNEL, RELAY_NOTICE_PAYLOAD).await?;
    let waiting_runs = WaitingRunNotices {
        changes: subscribe_payload_wake(
            listener,
            WAITING_RUNS_NOTICE_CHANNEL,
            RUN_CHANGED_NOTICE_PAYLOAD,
        )
        .await?,
        arrivals: subscribe_payload_wake(
            listener,
            WAITING_RUNS_NOTICE_CHANNEL,
            RUN_TO_ARRIVE_NOTICE_PAYLOAD,
        )
        .await?,
    };
    let death_notice = subscribe_death_notice(listener, worker_id).await?;
    Ok(WorkerNotices {
        serving: ServingNotices {
            claim_wakes,
            held_commands,
            waiting_runs,
            linger_wakes,
        },
        stop_notices,
        death_notice,
    })
}

/// Subscribes, on `listener`, to the notices of `channel` with the payload
/// `payload`.
///
/// Errors: [`ChannelSubscriptionRefused`] of the channel.
async fn subscribe_payload_wake(
    listener: &ProcessListener,
    channel: &'static str,
    payload: &'static str,
) -> Result<WakeSubscription, ChannelSubscriptionRefused> {
    let channel = fixed_channel(channel);
    listener
        .subscribe_wake(channel.clone(), PayloadFilter::Payload(payload.to_owned()))
        .await
        .map_err(|cause| ChannelSubscriptionRefused { channel, cause })
}

/// How the relay loop of the held commands of the Perennial database ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldCommandRelayEnd {
    /// The stop came before the worker served: the loop did not run.
    NotRun,
    /// The loop ran until the serve stop.
    RanUntilTheStop,
    /// The listener stopped while the loop ran (it was closed): the loop
    /// ended, which its supervision reports as a death, so the worker stops and
    /// the other workers relay the held commands.
    ListenerStopped,
    /// The loop panicked: its death is reported by the run end.
    Panicked,
}

/// Relays the held commands of the Perennial database once at the start, then
/// at each relay notice of `notices`, at each reconnect of the listener, and
/// [`RELAY_LISTEN_SAFETY_PASS_EVERY`] after the last pass with no notice,
/// until `stop`. `notices` is LISTENed before the loop starts, so the pass at
/// the start relays every command committed before that LISTEN (whose
/// notice no listener of this worker heard), and each command committed
/// after it rings `notices`. The loop keeps its walk over the queue between its
/// passes, so a pass goes on behind the commands of the pass before it. A pass
/// that asks for another ([`RelayPassReport::asks_for_another_pass`]) runs the
/// next pass at once; any other pass waits for the next wake, so commands that
/// stay queued at every walk never keep the loop busy. A failed pass is logged.
/// Each pass runs on a task of its own ([`on_own_task`]), as the relay of each
/// separate app database does, and reads `stop` before each command.
///
/// [`RelayPassReport::asks_for_another_pass`]: crate::worker::relay::RelayPassReport::asks_for_another_pass
pub(super) async fn relay_held_commands_at_notices(
    coordinator: &Arc<WorkerCoordinator>,
    notices: &WakeSubscription,
    stop: &CancellationToken,
) -> HeldCommandRelayEnd {
    let mut walk = RelayWalk::default();
    loop {
        walk = relay_until_answered(coordinator, walk, stop).await;
        let event = tokio::select! {
            biased;
            () = stop.cancelled() => return HeldCommandRelayEnd::RanUntilTheStop,
            event = notices.recv() => event,
            () = tokio::time::sleep(RELAY_LISTEN_SAFETY_PASS_EVERY) => {
                walk.note_wake();
                continue;
            }
        };
        match event {
            WakeEvent::Notified | WakeEvent::Gap => walk.note_wake(),
            WakeEvent::Stopped => {
                tracing::error!(
                    "the listener of the relay notice stopped; this worker relays the held \
                     commands of the Perennial database no longer, and stops"
                );
                return HeldCommandRelayEnd::ListenerStopped;
            }
        }
    }
}

/// Runs relay passes of the held commands, which go on with `walk`, until a
/// pass asks for no other pass, fails, or `stop` is cancelled. Gives the walk
/// that the next pass goes on with.
async fn relay_until_answered(
    coordinator: &Arc<WorkerCoordinator>,
    mut walk: RelayWalk,
    stop: &CancellationToken,
) -> RelayWalk {
    while !stop.is_cancelled() {
        let (pass_coordinator, pass_stop) = (Arc::clone(coordinator), stop.clone());
        let mut pass_walk = walk;
        let pass = on_own_task(async move {
            #[cfg(any(test, feature = "test-support"))]
            super::loop_tasks::unit_runs(super::supervision::ServiceLoop::HeldCommandRelay);
            let relayed = pass_coordinator.relay_held_commands(&pass_stop, &mut pass_walk);
            let relayed = Box::pin(relayed).await;
            (relayed, pass_walk)
        });
        let (relayed, walked) = pass.await;
        walk = walked;
        match relayed {
            Ok(report) if report.asks_for_another_pass() => {}
            Ok(_report) => return walk,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "a relay pass of the held commands of the Perennial database failed ({error}); \
                     the next pass relays them"
                );
                return walk;
            }
        }
    }
    walk
}

/// What the loop of the waiting runs does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextRound {
    /// A round for these runs is due.
    Run(WaitingRuns),
    /// The worker stops.
    Stop,
    /// The listener stopped (it was closed): no notice comes again.
    ListenerStopped,
}

impl WaitingRunNotices {
    /// Waits for the next notice, a reconnect of the listener, or a time of
    /// `times`. When more than one is there, one of them is taken at random, so
    /// a stream of notices of one kind holds back neither the other kind nor a
    /// time.
    async fn next(&self, stop: &CancellationToken, times: RoundTimes) -> NextRound {
        let round_of = |event: WakeEvent, runs: WaitingRuns| match event {
            WakeEvent::Notified => NextRound::Run(runs),
            WakeEvent::Gap => NextRound::Run(WaitingRuns::All),
            WakeEvent::Stopped => NextRound::ListenerStopped,
        };
        tokio::select! {
            () = stop.cancelled() => NextRound::Stop,
            event = self.changes.recv() => round_of(event, WaitingRuns::ForAChange),
            event = self.arrivals.recv() => round_of(event, WaitingRuns::ToArrive),
            () = times.arrival() => NextRound::Run(WaitingRuns::ToArrive),
            () = tokio::time::sleep_until(times.poll_at) => NextRound::Run(WaitingRuns::All),
        }
    }
}

/// When the loop of the waiting runs runs a round with no notice.
#[derive(Debug, Clone, Copy)]
struct RoundTimes {
    /// The time of the next round of every pass.
    poll_at: Instant,
    /// When the first delayed limited run is due, as the last round read it.
    next_arrival: NextDue,
}

impl RoundTimes {
    /// Waits until the first delayed limited run is due; with none it never
    /// returns.
    async fn arrival(self) {
        match self.next_arrival {
            NextDue::At(due_at) => tokio::time::sleep_until(due_at).await,
            NextDue::NoneWaits => std::future::pending().await,
        }
    }
}

/// Wakes the runs that wait for a pass of a worker, until `stop`: one round
/// of every pass at the start (the notices before the LISTEN of this worker),
/// then a round at each notice for the runs that it names, a round for the
/// limited runs when the first delayed one is due (a run that becomes due sends
/// no notice), and a round of every pass at each reconnect of the listener and
/// [`CLAIM_POLL_INTERVAL`] after the last such round. A round that ended at the
/// bound of a pass runs the next round at once. Each round runs on a task of
/// its own ([`on_own_task`]).
///
/// The loop also ends when its listener stops while the worker serves, which
/// its supervision reports as a death; the recovery turn of another worker
/// runs one pass of each kind.
pub(super) async fn wake_waiting_runs_at_notices(
    coordinator: &Arc<WorkerCoordinator>,
    notices: &WaitingRunNotices,
    stop: &CancellationToken,
) {
    let mut waiting = WaitingRuns::All;
    let mut times = RoundTimes {
        poll_at: Instant::now(),
        next_arrival: NextDue::NoneWaits,
    };
    while !stop.is_cancelled() {
        match waiting {
            WaitingRuns::All => times.poll_at = Instant::now() + CLAIM_POLL_INTERVAL,
            WaitingRuns::ForAChange | WaitingRuns::ToArrive => {}
        }
        let round_coordinator = Arc::clone(coordinator);
        let round = on_own_task(async move {
            #[cfg(any(test, feature = "test-support"))]
            super::loop_tasks::unit_runs(super::supervision::ServiceLoop::WaitingRunWakes);
            Box::pin(round_coordinator.wake_waiting_runs(waiting)).await
        });
        match round.await {
            RoundEnd::MoreCanWait => {
                waiting = WaitingRuns::All;
                continue;
            }
            RoundEnd::NoMoreFound(NextArrival::Read(next)) => times.next_arrival = next,
            RoundEnd::NoMoreFound(NextArrival::ReadFailed) => {
                times.next_arrival = NextDue::NoneWaits;
            }
            RoundEnd::NoMoreFound(NextArrival::NotLookedFor) => {}
        }
        waiting = match notices.next(stop, times).await {
            NextRound::Run(runs) => runs,
            NextRound::Stop => return,
            NextRound::ListenerStopped => {
                tracing::error!(
                    "the listener of the notices of the waiting runs stopped; the recovery \
                     turn alone wakes the waiters of a changed run and arrives the due runs \
                     of a run limit"
                );
                return;
            }
        };
    }
}
