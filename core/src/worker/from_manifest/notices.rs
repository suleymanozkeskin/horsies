//! The LISTEN subscriptions of a worker, all on the one process listener of
//! its session URL, opened at the boot after the database start and dropped
//! at the stop before the connection closes:
//!
//! - the claim wakes ([`ClaimWakes`]): the doorbell of each claim route that
//!   the worker serves, task routes (each with the budget that claims it)
//!   and wake-up routes, and the queue pause notice; the claim loop owns
//!   them;
//! - the stop notices (`horsies_task_cancel`): the stop notice router reads
//!   them and polls the stop states of the held attempts at a reconnect and
//!   after each beat;
//! - the relay notice of the horsies database (`horsies_relay`, payload
//!   `command`): each held call of a caller's transaction owes it, and the
//!   relay loop of the held commands passes once when it starts, at each
//!   notice and at each reconnect of the listener. The pass at the start
//!   relays the commands whose notice went out before the LISTEN of this
//!   worker (a caller that committed while no worker listened, or while this
//!   worker booted). The recovery turn relays the same commands at its
//!   interval, which catches a notice lost otherwise;
//! - the linger wakes ([`LingerWakeNotices`]): the payloads of each served
//!   wake-up route, whose run ids the linger wake router routes to the
//!   seats that hold the wake-ups.
//!
//! A reconnect of the listener reads as a gap on every subscription, so each
//! of them reads its state again: one claim turn, one stop poll, one relay
//! pass.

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

use tokio_util::sync::CancellationToken;

use super::boot::ClaimSetup;
use super::supervision::on_own_task;
use crate::broker::process_listener::{
    default_payload_capacity, fixed_channel, ChannelSubscriptionRefused, ProcessListener,
};
use crate::core::defaults::{RELAY_BATCH, RELAY_NOTICE_CHANNEL, RELAY_NOTICE_PAYLOAD};
use crate::db::{PayloadFilter, PayloadSubscription, WakeEvent, WakeSubscription};
use crate::worker::cancel_router::CANCEL_CHANNEL;
use crate::worker::doorbells::{ClaimWakes, RingDemand};
use crate::worker::executor::slots::route::ClaimRoute;
use crate::worker::linger_wakes::LingerWakeNotices;
use crate::worker::worker::WorkerCoordinator;

/// The subscriptions that the serve loops of a worker own.
pub(crate) struct ServingNotices {
    /// The claim wakes of the claim loop.
    pub(super) claim_wakes: ClaimWakes,
    /// The relay notice of the horsies database.
    pub(super) held_commands: WakeSubscription,
    /// The notices of the served wake-up routes, for the linger wakes.
    pub(super) linger_wakes: Arc<LingerWakeNotices>,
}

/// Every subscription of a worker: the stop notices go to the stop notice
/// router, the others to the serve loops.
pub(super) struct WorkerNotices {
    pub(super) serving: ServingNotices,
    pub(super) stop_notices: PayloadSubscription,
}

/// The claim routes of `setup` whose doorbells the worker hears, with what
/// the ring of each tells: each task route, with the budget that claims
/// it, and each wake-up route that its children serve. Pure.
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
    let wake_up_routes = served_wake_up_route_ids(setup)
        .into_iter()
        .map(|route_id| (route_id, RingDemand::NoAttempt));
    task_routes.chain(wake_up_routes).collect()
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
/// (with what the ring of each tells), the linger wakes of the wake-up
/// routes `wake_up_route_ids`, the stop notices and the relay notice of the
/// horsies database.
///
/// Errors: [`ChannelSubscriptionRefused`] of the first channel that the
/// listener refuses; every subscription made before it is dropped.
pub(super) async fn subscribe_worker_notices(
    listener: &ProcessListener,
    routes: &BTreeMap<i32, RingDemand>,
    wake_up_route_ids: &BTreeSet<i32>,
) -> Result<WorkerNotices, ChannelSubscriptionRefused> {
    let claim_wakes = ClaimWakes::subscribe(listener, routes).await?;
    let linger_wakes = Arc::new(LingerWakeNotices::subscribe(listener, wake_up_route_ids).await?);
    let stop_channel = fixed_channel(CANCEL_CHANNEL);
    let stop_notices = listener
        .subscribe_payloads(stop_channel.clone(), default_payload_capacity())
        .await
        .map_err(|cause| ChannelSubscriptionRefused {
            channel: stop_channel,
            cause,
        })?;
    let relay_channel = fixed_channel(RELAY_NOTICE_CHANNEL);
    let held_commands = listener
        .subscribe_wake(
            relay_channel.clone(),
            PayloadFilter::Payload(RELAY_NOTICE_PAYLOAD.to_owned()),
        )
        .await
        .map_err(|cause| ChannelSubscriptionRefused {
            channel: relay_channel,
            cause,
        })?;
    Ok(WorkerNotices {
        serving: ServingNotices {
            claim_wakes,
            held_commands,
            linger_wakes,
        },
        stop_notices,
    })
}

/// How the relay loop of the held commands of the horsies database ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldCommandRelayEnd {
    /// The stop came before the worker served: the loop did not run.
    NotRun,
    /// The loop ran until the serve stop.
    RanUntilTheStop,
    /// The listener stopped while the loop ran (it was closed): the loop
    /// ended, and the recovery turn relayed the held commands alone at its
    /// interval.
    ListenerStopped,
    /// The loop panicked: its death is reported by the run end.
    Panicked,
}

/// Relays the held commands of the horsies database once at the start, then
/// at each relay notice of `notices` and at each reconnect of the listener,
/// until `stop`. `notices` is LISTENed before the loop starts, so the pass at
/// the start relays every command committed before that LISTEN (whose
/// notice no listener of this worker heard), and each command committed
/// after it rings `notices`. A pass that ended at its bound of
/// [`RELAY_BATCH`] answers runs the next pass at once; any other pass waits
/// for the next notice, so commands that fail at every pass never keep the
/// loop busy. A failed pass is logged. Each pass runs on a task of its own
/// ([`on_own_task`]), as the relay of each separate app database does, and
/// each separate app database relay starts with one pass too.
pub(super) async fn relay_held_commands_at_notices(
    coordinator: &Arc<WorkerCoordinator>,
    notices: &WakeSubscription,
    stop: &CancellationToken,
) -> HeldCommandRelayEnd {
    relay_until_answered(coordinator, stop).await;
    loop {
        let event = tokio::select! {
            biased;
            () = stop.cancelled() => return HeldCommandRelayEnd::RanUntilTheStop,
            event = notices.recv() => event,
        };
        match event {
            WakeEvent::Notified | WakeEvent::Gap => relay_until_answered(coordinator, stop).await,
            WakeEvent::Stopped => {
                tracing::error!(
                    "the listener of the relay notice stopped; the held commands of the horsies \
                     database are relayed by the recovery turn alone"
                );
                return HeldCommandRelayEnd::ListenerStopped;
            }
        }
    }
}

/// Runs relay passes of the held commands until a pass answers fewer than
/// [`RELAY_BATCH`] commands, fails, or `stop` is cancelled.
async fn relay_until_answered(coordinator: &Arc<WorkerCoordinator>, stop: &CancellationToken) {
    while !stop.is_cancelled() {
        let pass_coordinator = Arc::clone(coordinator);
        let pass = on_own_task(async move {
            #[cfg(test)]
            super::loop_tasks::unit_runs(super::supervision::ServiceLoop::HeldCommandRelay);
            Box::pin(pass_coordinator.relay_held_commands()).await
        });
        match pass.await {
            Ok(report) if report.total_processed() >= RELAY_BATCH => {}
            Ok(_report) => return,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "a relay pass of the held commands of the horsies database failed ({error}); \
                     the next notice or recovery turn relays them"
                );
                return;
            }
        }
    }
}
